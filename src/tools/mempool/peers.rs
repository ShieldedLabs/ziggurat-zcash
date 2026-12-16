//! Peer choice from the newest census, and per-peer reconnect state.

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use flate2::read::GzDecoder;
use rand::seq::SliceRandom;
use serde::Deserialize;
use ziggurat_zcash::protocol::message::constants::NU8_PROTOCOL_VERSION;

/// The census fields the listener needs.
#[derive(Debug, Deserialize)]
struct CensusRecord {
    ip: std::net::IpAddr,
    port: u16,
    protocol_version: u32,
    user_agent: String,
    chain: String,
}

/// Returns the newest `census-*.ndjson.gz` in `dir`. The names sort by time.
pub fn newest_census(dir: &Path) -> io::Result<PathBuf> {
    let mut names: Vec<PathBuf> = fs::read_dir(dir)?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| {
            path.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("census-") && n.ends_with(".ndjson.gz"))
        })
        .collect();
    names.sort();
    names.pop().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no census-*.ndjson.gz in {}", dir.display()),
        )
    })
}

/// Reads Zcash Zebra and Zakura nodes at the NU8 protocol version (170210) or higher from a
/// census file. Nodes that advertised a lower version are left out, so the list can be empty
/// for a census taken before NU8 nodes were common.
///
/// Zebra and Zakura nodes alternate, each list shuffled, so any prefix spreads across both.
pub fn census_candidates(path: &Path) -> io::Result<Vec<SocketAddr>> {
    let reader = BufReader::new(GzDecoder::new(File::open(path)?));
    let mut zebra = Vec::new();
    let mut zakura = Vec::new();
    for line in reader.lines() {
        let Ok(record) = serde_json::from_str::<CensusRecord>(&line?) else {
            continue;
        };
        // A node below the NU8 version is off the chain once NU8 is active.
        if record.chain != "zcash" || record.protocol_version < NU8_PROTOCOL_VERSION {
            continue;
        }
        let addr = SocketAddr::new(record.ip, record.port);
        if record.user_agent.starts_with("/Zebra:") {
            zebra.push(addr);
        } else if record.user_agent.starts_with("/Zakura:") {
            zakura.push(addr);
        }
    }

    let mut rng = rand::thread_rng();
    zebra.shuffle(&mut rng);
    zakura.shuffle(&mut rng);
    Ok(interleave(zebra, zakura))
}

/// Whether the listener has a peer to dial: a census candidate or a fixed peer.
pub fn any_to_dial(candidates: &[SocketAddr], fixed: &[SocketAddr]) -> bool {
    !candidates.is_empty() || !fixed.is_empty()
}

fn interleave(a: Vec<SocketAddr>, b: Vec<SocketAddr>) -> Vec<SocketAddr> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut a, mut b) = (a.into_iter(), b.into_iter());
    loop {
        match (a.next(), b.next()) {
            (None, None) => return out,
            (x, y) => out.extend(x.into_iter().chain(y)),
        }
    }
}

#[derive(Debug, Default)]
struct PeerState {
    failures: u32,
    /// Dialed, and still waiting to hear the end of that dial or connection.
    open: bool,
    last_end: Option<Instant>,
}

/// The target peer slots plus spares to replace failing peers.
pub struct PeerSet {
    targets: Vec<SocketAddr>,
    /// Dialed on top of the targets, and never replaced.
    fixed: Vec<SocketAddr>,
    spares: Vec<SocketAddr>,
    state: HashMap<SocketAddr, PeerState>,
    reconnect: Duration,
    max_failures: u32,
}

impl PeerSet {
    pub fn new(
        mut candidates: Vec<SocketAddr>,
        target: usize,
        reconnect: Duration,
        max_failures: u32,
    ) -> Self {
        let spares = candidates.split_off(target.min(candidates.len()));
        Self {
            targets: candidates,
            fixed: Vec::new(),
            spares: spares.into_iter().rev().collect(),
            state: HashMap::new(),
            reconnect,
            max_failures,
        }
    }

    /// Adds peers that stay whatever their failures. They leave the targets and spares, so
    /// each is dialed once, and spares fill the targets they left.
    pub fn with_fixed(mut self, fixed: &[SocketAddr]) -> Self {
        let want = self.targets.len();
        self.targets.retain(|a| !fixed.contains(a));
        self.spares.retain(|a| !fixed.contains(a));
        while self.targets.len() < want {
            let Some(spare) = self.spares.pop() else {
                break;
            };
            self.targets.push(spare);
        }
        self.fixed = fixed.to_vec();
        self
    }

    pub fn targets(&self) -> &[SocketAddr] {
        &self.targets
    }

    pub fn is_fixed(&self, addr: SocketAddr) -> bool {
        self.fixed.contains(&addr)
    }

    /// Returns the peers to dial now. `is_up` says if a peer is connected or connecting.
    pub fn due(&mut self, now: Instant, is_up: impl Fn(SocketAddr) -> bool) -> Vec<SocketAddr> {
        self.replace_failing();
        let mut due = Vec::new();
        for addr in self.targets.iter().chain(&self.fixed) {
            let state = self.state.entry(*addr).or_default();
            // pea2pea lists a connection as gone before the core hears of it.
            if is_up(*addr) || state.open {
                continue;
            }
            if state
                .last_end
                .is_none_or(|end| now.duration_since(end) >= self.reconnect)
            {
                state.open = true;
                due.push(*addr);
            }
        }
        due
    }

    /// Whether we know the peer and hold no open dial or connection to it. A message from
    /// such a peer belongs to a session that has already ended.
    pub fn closed(&self, addr: SocketAddr) -> bool {
        self.state.get(&addr).is_some_and(|s| !s.open)
    }

    pub fn connected(&mut self, addr: SocketAddr) {
        self.state.entry(addr).or_default().failures = 0;
    }

    pub fn failed(&mut self, addr: SocketAddr) {
        self.state.entry(addr).or_default().failures += 1;
    }

    /// The peer's dial failed or its connection ended. The next dial waits from here.
    /// Returns whether the peer was open.
    pub fn ended(&mut self, addr: SocketAddr, now: Instant) -> bool {
        let state = self.state.entry(addr).or_default();
        state.last_end = Some(now);
        std::mem::take(&mut state.open)
    }

    fn replace_failing(&mut self) {
        for slot in 0..self.targets.len() {
            let addr = self.targets[slot];
            let failing = self
                .state
                .get(&addr)
                .is_some_and(|s| s.failures >= self.max_failures);
            if failing {
                if let Some(spare) = self.spares.pop() {
                    self.targets[slot] = spare;
                    // Its last end stays, so it still waits before the next dial.
                    self.state.entry(addr).or_default().failures = 0;
                    // Retry the failed peer once the spares run out.
                    self.spares.insert(0, addr);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::{write::GzEncoder, Compression};

    use super::*;

    fn addr(i: u8) -> SocketAddr {
        ([10, 0, 0, i], 8233).into()
    }

    #[test]
    fn candidates_filter_and_interleave() {
        let dir = std::env::temp_dir().join(format!("mempool-peers-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let lines = [
            r#"{"ip":"10.0.0.1","port":8233,"protocol_version":170210,"user_agent":"/Zebra:8.0.0/","chain":"zcash"}"#,
            r#"{"ip":"10.0.0.2","port":8233,"protocol_version":170210,"user_agent":"/Zebra:8.0.0/","chain":"zcash"}"#,
            r#"{"ip":"10.0.0.3","port":8233,"protocol_version":170210,"user_agent":"/Zakura:1.8.0/","chain":"zcash"}"#,
            r#"{"ip":"10.0.0.4","port":8233,"protocol_version":170190,"user_agent":"/Zebra:7.2.0/","chain":"zcash"}"#,
            r#"{"ip":"10.0.0.5","port":8233,"protocol_version":170210,"user_agent":"/MagicBean:6.3.0/","chain":"zcash"}"#,
            r#"{"ip":"10.0.0.6","port":16125,"protocol_version":170210,"user_agent":"/Zebra:8.0.0/","chain":"flux"}"#,
        ];
        for name in [
            "census-20261101T000000Z.ndjson.gz",
            "census-20261108T000000Z.ndjson.gz",
        ] {
            let mut gz = GzEncoder::new(File::create(dir.join(name)).unwrap(), Compression::fast());
            writeln!(gz, "{}", lines.join("\n")).unwrap();
            gz.finish().unwrap();
        }

        let newest = newest_census(&dir).unwrap();
        assert!(newest.ends_with("census-20261108T000000Z.ndjson.gz"));
        let candidates = census_candidates(&newest).unwrap();
        assert_eq!(candidates.len(), 3);
        // Zebra, Zakura, Zebra.
        assert_eq!(candidates[1], addr(3));
        fs::remove_dir_all(dir).unwrap();
    }

    /// A census with no node at the NU8 version leaves the fixed peers to start with.
    #[test]
    fn fixed_peers_start_the_listener_without_candidates() {
        assert!(!any_to_dial(&[], &[]));
        assert!(any_to_dial(&[addr(1)], &[]));
        assert!(any_to_dial(&[], &[addr(9)]));

        let mut set =
            PeerSet::new(Vec::new(), 8, Duration::from_secs(120), 2).with_fixed(&[addr(9)]);
        assert!(set.targets().is_empty());
        assert_eq!(set.due(Instant::now(), |_| false), vec![addr(9)]);
    }

    #[test]
    fn reconnect_waits_and_spares_replace_failures() {
        let reconnect = Duration::from_secs(120);
        let mut set = PeerSet::new(vec![addr(1), addr(2), addr(3)], 2, reconnect, 2);
        let t0 = Instant::now();
        assert_eq!(set.due(t0, |_| false), vec![addr(1), addr(2)]);
        // Too soon for a second attempt.
        assert!(set.due(t0 + Duration::from_secs(60), |_| false).is_empty());

        set.failed(addr(1));
        set.failed(addr(1));
        let due = set.due(t0 + reconnect, |a| a == addr(2));
        assert_eq!(due, vec![addr(3)]);
        assert_eq!(set.targets(), &[addr(3), addr(2)]);

        set.ended(addr(2), t0 + reconnect);
        assert!(set.due(t0 + reconnect, |a| a == addr(3)).is_empty());
        assert_eq!(set.due(t0 + 2 * reconnect, |a| a == addr(3)), vec![addr(2)]);
    }

    /// Every peer turns us away, as full nodes do, so the spares run out at once.
    #[test]
    fn a_failed_peer_waits_after_the_spares_run_out() {
        let reconnect = Duration::from_secs(300);
        let mut set = PeerSet::new((1..=150).map(addr).collect(), 50, reconnect, 1);
        let t0 = Instant::now();
        let mut dials: HashMap<SocketAddr, Vec<u64>> = HashMap::new();
        for secs in (0..1200).step_by(5) {
            let now = t0 + Duration::from_secs(secs);
            for addr in set.due(now, |_| false) {
                dials.entry(addr).or_default().push(secs);
                set.failed(addr);
                set.ended(addr, now);
            }
        }
        assert_eq!(dials.len(), 150);
        for times in dials.values() {
            assert!(times.windows(2).all(|t| t[1] - t[0] >= 300), "{times:?}");
            // Each peer is also dialed at least 3 times.
            assert!(times.len() >= 3, "{times:?}");
        }
    }

    #[test]
    fn a_replaced_peer_waits_from_its_end_and_starts_clean() {
        let mut set = PeerSet::new(vec![addr(1), addr(2)], 1, Duration::from_secs(300), 2);
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        assert_eq!(set.due(at(0), |_| false), vec![addr(1)]);
        for (peer, secs, next) in [(1, 1000, vec![addr(2)]), (2, 1001, vec![])] {
            set.failed(addr(peer));
            set.failed(addr(peer));
            set.ended(addr(peer), at(secs));
            assert_eq!(set.due(at(secs), |_| false), next);
        }
        // 300 s from its end at 1000. Its dial was at 0.
        assert!(set.due(at(1299), |_| false).is_empty());
        assert_eq!(set.due(at(1300), |_| false), vec![addr(1)]);
        // Its failure count starts again at 0, so it keeps its slot after one more.
        set.failed(addr(1));
        set.due(at(1301), |_| false);
        assert_eq!(set.targets(), &[addr(1)]);
    }

    #[test]
    fn a_dial_is_open_until_its_end_is_heard() {
        let mut set = PeerSet::new(vec![addr(1)], 1, Duration::from_secs(300), 1);
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        assert_eq!(set.due(at(0), |_| false), vec![addr(1)]);
        // Gone from pea2pea, and the event still waits for the core.
        assert!(set.due(at(400), |_| false).is_empty());
        set.ended(addr(1), at(405));
        assert!(set.due(at(704), |_| false).is_empty());
        assert_eq!(set.due(at(705), |_| false), vec![addr(1)]);
        // A dial that ends late counts from its end.
        set.ended(addr(1), at(780));
        assert!(set.due(at(1079), |_| false).is_empty());
        assert!(set.due(at(1080), |a| a == addr(1)).is_empty());
        assert_eq!(set.due(at(1080), |_| false), vec![addr(1)]);
    }

    #[test]
    fn a_fixed_peer_is_dialed_once_and_never_replaced() {
        let mut set = PeerSet::new(
            vec![addr(1), addr(9), addr(2)],
            2,
            Duration::from_secs(300),
            1,
        )
        .with_fixed(&[addr(9)]);
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        assert_eq!(set.due(at(0), |_| false), vec![addr(1), addr(2), addr(9)]);
        assert_eq!(set.targets(), &[addr(1), addr(2)]);
        for secs in [10, 400, 800] {
            set.failed(addr(9));
            set.ended(addr(9), at(secs));
            set.due(at(secs + 300), |_| false);
        }
        // Many failures, and it is still dialed after each wait.
        set.ended(addr(9), at(1200));
        assert_eq!(set.due(at(1500), |_| false), vec![addr(9)]);
        assert_eq!(set.targets(), &[addr(1), addr(2)]);
        assert!(set.is_fixed(addr(9)) && !set.is_fixed(addr(1)));
    }
}
