//! Per-node census export (NDJSON.gz) and the NU8 readiness summary.

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    fs::{self, File},
    io::{self, BufWriter, Write},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

use chrono::{DateTime, SecondsFormat, Utc};
use flate2::{write::GzEncoder, Compression};
use serde::Serialize;

use ziggurat_zcash::protocol::message::constants::NU8_PROTOCOL_VERSION;

use crate::network::{Gossip, KnownNode};

/// Flux's P2P port. Flux forked zcashd and answers on the Zcash mainnet magic.
pub const FLUX_P2P_PORT: u16 = 16125;
/// A start height further than this from the Zcash tip marks a Flux node.
/// About 87 days of Zcash blocks, so a lagging Zcash node still counts as Zcash.
pub const TIP_TOLERANCE_BLOCKS: u32 = 100_000;
/// The number of failure reasons the summary lists.
const MAX_FAILURE_REASONS: usize = 8;

/// The chain a node belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Chain {
    Zcash,
    Flux,
}

/// Classifies a node as Flux or Zcash.
///
/// A node is Flux if it listens on Flux's port, names Flux in its user agent, or reports a
/// start height far from the Zcash tip. The height rule is off when the tip is unknown.
/// The height rule skips Zebra and Zakura: Flux forked zcashd, and a Zebra or Zakura node
/// is far from the tip only while it syncs or after its end-of-support halt.
pub fn classify_chain(
    port: u16,
    user_agent: &str,
    start_height: i32,
    zcash_tip: Option<i32>,
) -> Chain {
    let zebra_or_zakura = matches!(
        implementation(user_agent).0,
        Implementation::Zebra | Implementation::Zakura
    );
    let far_from_tip = !zebra_or_zakura
        && zcash_tip.is_some_and(|tip| start_height.abs_diff(tip) > TIP_TOLERANCE_BLOCKS);

    if port == FLUX_P2P_PORT || user_agent.to_lowercase().contains("flux") || far_from_tip {
        Chain::Flux
    } else {
        Chain::Zcash
    }
}

/// A node implementation, in summary order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Implementation {
    Zebra,
    Zakura,
    Zcashd,
    Other,
}

impl fmt::Display for Implementation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Zebra => "Zebra",
            Self::Zakura => "Zakura",
            Self::Zcashd => "zcashd (MagicBean)",
            Self::Other => "other",
        };
        f.write_str(name)
    }
}

/// A peer's text made safe to print: on one line, and short. It can say anything.
fn printable(text: &str) -> String {
    text.chars().take(80).flat_map(char::escape_debug).collect()
}

/// Splits a user agent such as "/Zebra:4.1.0/" into its implementation and version.
/// An unknown implementation keeps the full user agent as its version.
fn implementation(user_agent: &str) -> (Implementation, &str) {
    let first = user_agent
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or("");
    let (name, version) = first.split_once(':').unwrap_or((first, ""));

    match name {
        "Zebra" => (Implementation::Zebra, version),
        "Zakura" => (Implementation::Zakura, version),
        "MagicBean" => (Implementation::Zcashd, version),
        _ => (Implementation::Other, user_agent),
    }
}

/// Median start height of the Zebra and Zakura nodes.
fn median_zebra_zakura_height(nodes: &HashMap<SocketAddr, KnownNode>) -> Option<i32> {
    let mut heights: Vec<i32> = nodes
        .values()
        .filter_map(|node| {
            let (implementation, _) = implementation(&node.user_agent.as_ref()?.0);
            matches!(
                implementation,
                Implementation::Zebra | Implementation::Zakura
            )
            .then_some(node.start_height?)
        })
        .collect();
    heights.sort_unstable();

    heights.get(heights.len() / 2).copied()
}

fn rfc3339(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// One NDJSON line of the census export: a node that sent its Version message.
#[derive(Debug, Serialize)]
pub struct CensusRecord<'a> {
    ip: IpAddr,
    port: u16,
    protocol_version: u32,
    user_agent: &'a str,
    services: u64,
    start_height: i32,
    relay: bool,
    first_seen: String,
    last_seen: String,
    handshake_ms: Option<u64>,
    chain: Chain,
    clock_offset_s: Option<i64>,
    attempts: u32,
    versions: u32,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    readings: Vec<ReadingLine>,
}

/// One Version message of the node, inside a census line.
#[derive(Debug, Serialize)]
struct ReadingLine {
    at: String,
    height: i32,
    clock_offset_s: i64,
}

impl<'a> CensusRecord<'a> {
    /// Returns `None` for a node that never sent its Version message.
    fn new(addr: SocketAddr, node: &'a KnownNode, zcash_tip: Option<i32>) -> Option<Self> {
        let user_agent = node.user_agent.as_ref()?.0.as_str();
        let start_height = node.start_height?;

        Some(Self {
            ip: addr.ip(),
            port: addr.port(),
            protocol_version: node.protocol_version?.0,
            user_agent,
            services: node.services?,
            start_height,
            relay: node.relay?,
            first_seen: rfc3339(node.first_seen?),
            last_seen: rfc3339(node.last_seen?),
            handshake_ms: node.handshake_time.map(|time| time.as_millis() as u64),
            chain: classify_chain(addr.port(), user_agent, start_height, zcash_tip),
            clock_offset_s: node.clock_offset_s,
            attempts: node.connection_attempts,
            // A node can send Version twice on one connection.
            versions: node.versions.min(node.connection_attempts),
            readings: node
                .readings
                .iter()
                .map(|r| ReadingLine {
                    at: rfc3339(r.at),
                    height: r.height,
                    clock_offset_s: r.clock_offset_s,
                })
                .collect(),
        })
    }
}

/// One NDJSON line of the unanswered export: an attempted address that sent no Version.
#[derive(Debug, Serialize)]
struct Unanswered<'a> {
    ip: IpAddr,
    port: u16,
    attempts: u32,
    /// TCP connected, and our Version message sent.
    tcp_connected: bool,
    reason: &'a str,
}

impl<'a> Unanswered<'a> {
    fn new(addr: SocketAddr, node: &'a KnownNode) -> Option<Self> {
        (node.connection_attempts > 0 && node.protocol_version.is_none()).then(|| Self {
            ip: addr.ip(),
            port: addr.port(),
            attempts: node.connection_attempts,
            tcp_connected: node.last_connected.is_some(),
            reason: no_version_reason(node),
        })
    }
}

/// Why an attempted node sent no Version message.
fn no_version_reason(node: &KnownNode) -> &str {
    match (&node.last_failure, node.last_connected) {
        (Some(failure), _) => failure,
        (None, Some(_)) => "connected, no Version yet",
        (None, None) => "connect in progress",
    }
}

/// One NDJSON line of the gossip export: `from` told us about `addr`.
#[derive(Serialize)]
struct GossipRecord {
    from: SocketAddr,
    addr: SocketAddr,
    services: u64,
    last_seen: i64,
}

/// Writes `gossip-<run start>.ndjson.gz` into `dir` and returns its path.
pub fn write_gossip(gossip: &Gossip, dir: &Path, run_start: DateTime<Utc>) -> io::Result<PathBuf> {
    let mut records: Vec<GossipRecord> = gossip
        .iter()
        .flat_map(|(from, addrs)| {
            addrs.iter().map(|(addr, said)| GossipRecord {
                from: *from,
                addr: *addr,
                services: said.services,
                last_seen: said.last_seen,
            })
        })
        .collect();
    records.sort_by_key(|record| (record.from, record.addr));
    write_lines(dir, "gossip", run_start, &records)
}

/// Writes `<name>-<run start>.ndjson.gz` into `dir` and returns its path.
///
/// Each call replaces the file of the same run. The write goes to a temporary file
/// first, so a reader sees a whole file or the old one.
fn write_lines<T: Serialize>(
    dir: &Path,
    name: &str,
    run_start: DateTime<Utc>,
    records: &[T],
) -> io::Result<PathBuf> {
    fs::create_dir_all(dir)?;
    let path = dir.join(format!(
        "{name}-{}.ndjson.gz",
        run_start.format("%Y%m%dT%H%M%SZ")
    ));
    let tmp_path = path.with_extension("gz.tmp");

    let file = BufWriter::new(File::create(&tmp_path)?);
    let mut gz = GzEncoder::new(file, Compression::default());
    for record in records {
        serde_json::to_writer(&mut gz, record)?;
        gz.write_all(b"\n")?;
    }
    gz.finish()?.flush()?;
    fs::rename(&tmp_path, &path)?;

    Ok(path)
}

/// How far the crawl got with the known addresses.
#[derive(Debug, Default, PartialEq)]
struct Funnel<'a> {
    known: usize,
    attempted: usize,
    /// TCP connected, and our Version message sent.
    connected: usize,
    /// Sent their Version message.
    answered: usize,
    /// Why attempted nodes sent no Version message, most common first.
    failures: Vec<(&'a str, usize)>,
}

impl<'a> Funnel<'a> {
    fn new(nodes: &'a HashMap<SocketAddr, KnownNode>) -> Self {
        let mut funnel = Funnel {
            known: nodes.len(),
            ..Default::default()
        };
        let mut failures: HashMap<&str, usize> = HashMap::new();

        for node in nodes.values().filter(|node| node.connection_attempts > 0) {
            funnel.attempted += 1;
            funnel.connected += node.last_connected.is_some() as usize;
            funnel.answered += node.protocol_version.is_some() as usize;

            if node.protocol_version.is_none() {
                *failures.entry(no_version_reason(node)).or_default() += 1;
            }
        }

        funnel.failures = failures.into_iter().collect();
        funnel
            .failures
            .sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        funnel
    }
}

/// The census of all nodes that sent their Version message.
pub struct Census<'a> {
    /// The tip used for the height rule: the given tip, else the Zebra and Zakura median.
    zcash_tip: Option<i32>,
    records: Vec<CensusRecord<'a>>,
    unanswered: Vec<Unanswered<'a>>,
    funnel: Funnel<'a>,
    /// Addresses that connected, and that sent a Version, since the crawl started. A snapshot's
    /// funnel covers its window, so the caller sets these from the whole crawl.
    since_start: (usize, usize),
    /// Whether gossip was turned away at the total cap. The caller sets it from the network.
    pub gossip_full: bool,
    /// True for a snapshot: the crawler that wrote it is still dialing these nodes.
    pub still_running: bool,
}

impl<'a> Census<'a> {
    pub fn new(nodes: &'a HashMap<SocketAddr, KnownNode>, zcash_tip: Option<i32>) -> Self {
        let zcash_tip = zcash_tip.or_else(|| median_zebra_zakura_height(nodes));

        let mut records: Vec<_> = nodes
            .iter()
            .filter_map(|(addr, node)| CensusRecord::new(*addr, node, zcash_tip))
            .collect();
        records.sort_by_key(|record| (record.ip, record.port));

        let mut unanswered: Vec<_> = nodes
            .iter()
            .filter_map(|(addr, node)| Unanswered::new(*addr, node))
            .collect();
        unanswered.sort_by_key(|record| (record.ip, record.port));

        let funnel = Funnel::new(nodes);
        Self {
            zcash_tip,
            records,
            unanswered,
            since_start: (funnel.connected, funnel.answered),
            funnel,
            gossip_full: false,
            still_running: false,
        }
    }

    /// Writes `unanswered-<run start>.ndjson.gz` and `census-<run start>.ndjson.gz` into
    /// `dir` and returns the census path.
    pub fn write_ndjson_gz(&self, dir: &Path, run_start: DateTime<Utc>) -> io::Result<PathBuf> {
        write_lines(dir, "unanswered", run_start, &self.unanswered)?;
        write_lines(dir, "census", run_start, &self.records)
    }
}

/// One line per census describing the run itself, so a reader can tell a finished crawl
/// from one that was killed, or whose network dropped, before trusting its counts.
#[derive(Serialize)]
struct RunRecord<'a> {
    run_start: String,
    written_at: String,
    /// True only when a bounded run reached its duration and its census was written. A run
    /// stopped by hand, or killed, keeps false.
    complete: bool,
    /// True when gossiped addresses were turned away at the total cap, so the gossip file is cut.
    gossip_full: bool,
    known: usize,
    attempted: usize,
    connected: usize,
    sent_version: usize,
    /// The two counts above since the crawl started. In a snapshot those cover its window.
    connected_since_start: usize,
    sent_version_since_start: usize,
    /// The latest `last_seen` of any node. Far behind `written_at` means the crawl went deaf.
    newest_version: Option<&'a str>,
    tip: Option<i32>,
    /// Written, as true, only in a snapshot: the crawler is still dialing these nodes every
    /// five minutes, so nothing else may contact them on the strength of this record.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    still_running: bool,
}

impl Census<'_> {
    /// Writes `run-<run start>.ndjson.gz`, replacing the earlier write of the same run.
    pub fn write_run(
        &self,
        dir: &Path,
        run_start: DateTime<Utc>,
        written_at: DateTime<Utc>,
        complete: bool,
    ) -> io::Result<PathBuf> {
        let record = RunRecord {
            run_start: rfc3339(run_start),
            written_at: rfc3339(written_at),
            complete,
            gossip_full: self.gossip_full,
            known: self.funnel.known,
            attempted: self.funnel.attempted,
            connected: self.funnel.connected,
            sent_version: self.records.len(),
            connected_since_start: self.since_start.0,
            sent_version_since_start: self.since_start.1,
            newest_version: self.records.iter().map(|r| r.last_seen.as_str()).max(),
            tip: self.zcash_tip,
            still_running: self.still_running,
        };
        write_lines(dir, "run", run_start, &[record])
    }

    /// Writes the census files, then the run record. The run is complete only when `finished`
    /// (the run reached its duration) and the census was written, so a run stopped early, or
    /// one whose census write failed, stays partial. Returns the census path, or the first error.
    pub fn export(
        &self,
        dir: &Path,
        run_start: DateTime<Utc>,
        written_at: DateTime<Utc>,
        finished: bool,
    ) -> io::Result<PathBuf> {
        let census = self.write_ndjson_gz(dir, run_start);
        self.write_run(dir, run_start, written_at, finished && census.is_ok())?;
        census
    }
}

/// Every address as the last `window`, from `since` on, shows it. A node whose last Version is
/// older counts as unanswered, and a connect older than the window is left out.
pub fn in_window(
    nodes: &HashMap<SocketAddr, KnownNode>,
    since: DateTime<Utc>,
    window: std::time::Duration,
) -> HashMap<SocketAddr, KnownNode> {
    let now = std::time::Instant::now();
    nodes
        .iter()
        .map(|(addr, node)| {
            let mut node = node.clone();
            node.readings.retain(|reading| reading.at >= since);
            if node.last_seen.is_some_and(|at| at < since) {
                node.protocol_version = None;
                node.start_height = None; // so it has no say in the tip
            }
            node.last_connected = node
                .last_connected
                .filter(|at| now.saturating_duration_since(*at) <= window);
            (*addr, node)
        })
        .collect()
}

/// Whether a crawl that keeps running should write a snapshot now: `every` has passed since the
/// last one, and the crawl has heard steadily for a whole `window`. One that has heard for
/// less holds only part of the network, and a census of that part would pass for the whole.
pub fn snapshot_due(
    run_age: chrono::Duration,
    window: chrono::Duration,
    since_last: std::time::Duration,
    every: std::time::Duration,
) -> bool {
    since_last >= every && run_age >= window
}

/// When the crawl last began to hear Versions without a break. `last` and `newest` are the
/// newest Version time at the loop before and at this one, and before the first Version `last`
/// is empty. A silence longer than `gap` between them means the machine slept or the network
/// dropped, so the count starts again at `newest`, and the next snapshot waits a whole window
/// from there.
pub fn heard_steadily_since(
    steady: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    newest: Option<DateTime<Utc>>,
    gap: chrono::Duration,
) -> DateTime<Utc> {
    match newest {
        // Before the first Version the silence runs from `steady`, the crawl's start.
        Some(newest) if newest - last.unwrap_or(steady) > gap => newest,
        _ => steady,
    }
}

/// Writes one snapshot of a crawl that keeps running: the census of the nodes heard since
/// `since`, with its unanswered, gossip and run files, in `dir/<UTC of now>/`. The folder
/// appears whole or stays absent, so a reader can take any folder it finds. The run record is
/// complete and starts at `since`, since the snapshot is a census of that window.
pub fn write_snapshot(
    nodes: &HashMap<SocketAddr, KnownNode>,
    gossip: &Gossip,
    gossip_full: bool,
    zcash_tip: Option<i32>,
    dir: &Path,
    since: DateTime<Utc>,
    now: DateTime<Utc>,
) -> io::Result<PathBuf> {
    let stamp = now.format("%Y%m%dT%H%M%SZ").to_string();
    let (folder, tmp) = (dir.join(&stamp), dir.join(format!(".{stamp}.tmp")));
    let whole = Funnel::new(nodes);
    let nodes = in_window(nodes, since, (now - since).to_std().unwrap_or_default());
    let mut census = Census::new(&nodes, zcash_tip);
    census.since_start = (whole.connected, whole.answered);
    census.gossip_full = gossip_full;
    census.still_running = true;
    write_gossip(gossip, &tmp, since)?;
    census.export(&tmp, since, now, true)?;
    fs::rename(&tmp, &folder)?;
    Ok(folder)
}

/// The census summary. It excludes Flux nodes.
impl fmt::Display for Census<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn percent(part: usize, total: usize) -> f64 {
            if total == 0 {
                0.0
            } else {
                100.0 * part as f64 / total as f64
            }
        }

        // Implementation -> (version -> node count, NU8 node count).
        let mut implementations: BTreeMap<Implementation, (HashMap<&str, usize>, usize)> =
            BTreeMap::new();
        let mut num_zcash = 0;
        let mut num_nu8 = 0;
        let mut behind: BTreeMap<(&str, u32), usize> = BTreeMap::new();
        for record in self.records.iter().filter(|r| r.chain == Chain::Zcash) {
            let (implementation, version) = implementation(record.user_agent);
            let nu8 = record.protocol_version >= NU8_PROTOCOL_VERSION;
            let (versions, impl_nu8) = implementations.entry(implementation).or_default();
            *versions.entry(version).or_default() += 1;
            *impl_nu8 += nu8 as usize;
            num_zcash += 1;
            num_nu8 += nu8 as usize;
            if !nu8 {
                *behind
                    .entry((record.user_agent, record.protocol_version))
                    .or_default() += 1;
            }
        }

        writeln!(
            f,
            "Known addresses: {}, attempted: {}, TCP connected: {}, sent Version: {}",
            self.funnel.known,
            self.funnel.attempted,
            self.funnel.connected,
            self.records.len()
        )?;
        writeln!(f, "Top reasons for no Version:")?;
        for (reason, count) in self.funnel.failures.iter().take(MAX_FAILURE_REASONS) {
            writeln!(f, "  {reason}: {count}")?;
        }

        writeln!(f, "Zcash census (Flux excluded)")?;
        match self.zcash_tip {
            Some(tip) => writeln!(f, "Zcash tip for the height rule: {tip}")?,
            None => writeln!(f, "Zcash tip for the height rule: unknown, rule off")?,
        }
        writeln!(
            f,
            "Nodes with a Version message: {} ({num_zcash} Zcash, {} Flux)",
            self.records.len(),
            self.records.len() - num_zcash
        )?;
        writeln!(
            f,
            "Ready for NU8 (protocol {NU8_PROTOCOL_VERSION} or higher): {num_nu8} of {num_zcash} ({:.1}%)",
            percent(num_nu8, num_zcash)
        )?;
        writeln!(f, "Behind NU8: {}", num_zcash - num_nu8)?;
        for ((user_agent, protocol), count) in &behind {
            writeln!(
                f,
                "  {} at protocol {protocol}: {count}",
                printable(user_agent)
            )?;
        }

        for (implementation, (versions, impl_nu8)) in &implementations {
            let total: usize = versions.values().sum();
            writeln!(
                f,
                "{implementation}: {total} ({impl_nu8} at {NU8_PROTOCOL_VERSION}+)"
            )?;

            let mut versions: Vec<_> = versions.iter().collect();
            versions.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
            for (version, count) in versions {
                writeln!(f, "  {}: {count}", printable(version))?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use chrono::TimeZone;
    use ziggurat_zcash::protocol::payload::{ProtocolVersion, VarStr};

    use super::*;

    #[test]
    fn a_gap_in_what_the_crawl_hears_restarts_its_warm_up() {
        let at = |h, m| Utc.with_ymd_and_hms(2026, 12, 2, h, m, 0).unwrap();
        let gap = chrono::Duration::minutes(10);
        // Versions keep arriving: the crawl has heard steadily since its start
        assert_eq!(
            heard_steadily_since(at(0, 0), Some(at(1, 0)), Some(at(1, 9)), gap),
            at(0, 0)
        );
        // The machine slept, or the link dropped: the first Version after the silence starts the count again
        assert_eq!(
            heard_steadily_since(at(0, 0), Some(at(1, 0)), Some(at(1, 11)), gap),
            at(1, 11)
        );
        // A first Version that comes late is a silence too, measured from the start
        assert_eq!(
            heard_steadily_since(at(0, 0), None, Some(at(0, 30)), gap),
            at(0, 30)
        );
        assert_eq!(
            heard_steadily_since(at(0, 0), None, Some(at(0, 9)), gap),
            at(0, 0)
        );
        assert_eq!(heard_steadily_since(at(0, 0), None, None, gap), at(0, 0));
        assert_eq!(
            heard_steadily_since(at(0, 0), Some(at(1, 0)), None, gap),
            at(0, 0)
        );
    }

    #[test]
    fn a_snapshot_waits_for_its_interval_and_for_a_crawl_as_old_as_its_window() {
        let (every, window) = (Duration::from_secs(1800), chrono::Duration::seconds(9000));
        let age = chrono::Duration::seconds;
        assert!(snapshot_due(
            age(9000),
            window,
            Duration::from_secs(1800),
            every
        ));
        // A younger crawl has heard only part of the network, and its snapshot would pass for the whole.
        assert!(!snapshot_due(
            age(8999),
            window,
            Duration::from_secs(1800),
            every
        ));
        assert!(!snapshot_due(
            age(9000),
            window,
            Duration::from_secs(1799),
            every
        ));
    }

    #[test]
    fn a_user_agent_cannot_forge_a_line_of_the_summary() {
        let forged = KnownNode {
            protocol_version: Some(ProtocolVersion(170_190)),
            ..node("/x/\nReady for NU8: 999 of 999", 3_500_000)
        };
        let nodes = HashMap::from([("192.0.2.1:8233".parse().unwrap(), forged)]);
        let summary = Census::new(&nodes, TIP).to_string();
        let ready: Vec<_> = summary.lines().filter(|l| l.starts_with("Ready")).collect();
        assert_eq!(
            ready,
            ["Ready for NU8 (protocol 170210 or higher): 0 of 1 (0.0%)"]
        );
        assert_eq!(printable(&"a".repeat(500)).len(), 80);
    }

    use crate::network::{GossipedAddr, Reading};

    const TIP: Option<i32> = Some(3_500_000);

    fn node(user_agent: &str, start_height: i32) -> KnownNode {
        let seen = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        KnownNode {
            connection_attempts: 4,
            versions: 3,
            clock_offset_s: Some(-300),
            last_connected: Some(Instant::now()),
            handshake_time: Some(Duration::from_millis(42)),
            protocol_version: Some(ProtocolVersion(NU8_PROTOCOL_VERSION)),
            user_agent: Some(VarStr(user_agent.into())),
            start_height: Some(start_height),
            services: Some(1),
            relay: Some(true),
            first_seen: Some(seen),
            last_seen: Some(seen + chrono::Duration::minutes(5)),
            ..Default::default()
        }
    }

    #[test]
    fn classify_chain_test() {
        // Flux by port, by user agent (any case), and by height.
        assert_eq!(
            classify_chain(FLUX_P2P_PORT, "/Zebra:4.1.0/", 3_500_000, TIP),
            Chain::Flux
        );
        assert_eq!(
            classify_chain(8233, "/MagicBean:9.0.6(flux)/", 3_500_000, TIP),
            Chain::Flux
        );
        assert_eq!(
            classify_chain(8233, "/MagicBean:9.0.6(FLUX)/", 3_500_000, TIP),
            Chain::Flux
        );
        assert_eq!(
            classify_chain(8233, "/MagicBean:9.0.6/", 1_900_000, TIP),
            Chain::Flux
        );
        assert_eq!(
            classify_chain(8233, "/MagicBean:9.0.6/", i32::MIN, TIP),
            Chain::Flux
        );

        // Zcash: near the tip, a lagging node, and no tip at all.
        assert_eq!(
            classify_chain(8233, "/Zebra:4.1.0/", 3_500_010, TIP),
            Chain::Zcash
        );
        assert_eq!(
            classify_chain(8233, "/MagicBean:6.2.0/", 3_450_000, TIP),
            Chain::Zcash
        );
        assert_eq!(
            classify_chain(8233, "/MagicBean:9.0.6/", 1_900_000, None),
            Chain::Zcash
        );

        // Zebra and Zakura skip the height rule: syncing, or halted at end of support.
        assert_eq!(
            classify_chain(8233, "/Zakura:1.6.0/", 20_096, TIP),
            Chain::Zcash
        );
        assert_eq!(
            classify_chain(8233, "/Zebra:4.3.0/", 3_364_604, TIP),
            Chain::Zcash
        );
    }

    #[test]
    fn ndjson_line_test() {
        let node = node("/Zebra:4.1.0/", 3_500_000);
        let record = CensusRecord::new("192.0.2.1:8233".parse().unwrap(), &node, TIP).unwrap();

        assert_eq!(
            serde_json::to_string(&record).unwrap(),
            concat!(
                r#"{"ip":"192.0.2.1","port":8233,"protocol_version":170210,"#,
                r#""user_agent":"/Zebra:4.1.0/","services":1,"start_height":3500000,"#,
                r#""relay":true,"first_seen":"2026-10-12T14:00:00Z","#,
                r#""last_seen":"2026-10-12T14:05:00Z","handshake_ms":42,"chain":"zcash","#,
                r#""clock_offset_s":-300,"attempts":4,"versions":3}"#
            )
        );

        // A node without a Version message has no line.
        assert!(CensusRecord::new(
            "192.0.2.2:8233".parse().unwrap(),
            &KnownNode::default(),
            TIP
        )
        .is_none());
    }

    #[test]
    fn census_summary_test() {
        let nodes = HashMap::from([
            (
                "192.0.2.1:8233".parse().unwrap(),
                node("/Zebra:4.1.0/", 3_500_000),
            ),
            (
                "192.0.2.2:8233".parse().unwrap(),
                KnownNode {
                    protocol_version: Some(ProtocolVersion(170_190)),
                    ..node("/Zakura:1.9.0/", 3_500_002)
                },
            ),
            (
                "192.0.2.3:8233".parse().unwrap(),
                node("/Zebra:4.0.0/", 3_499_000),
            ),
            (
                "192.0.2.4:16125".parse().unwrap(),
                node("/MagicBean:9.0.6/", 1_900_000),
            ),
            (
                "192.0.2.5:8233".parse().unwrap(),
                KnownNode {
                    connection_attempts: 3,
                    last_connected: Some(Instant::now()),
                    last_failure: Some("closed before Version".into()),
                    ..Default::default()
                },
            ),
            ("192.0.2.6:8233".parse().unwrap(), KnownNode::default()),
        ]);

        let census = Census::new(&nodes, None);
        assert_eq!(census.zcash_tip, Some(3_500_000));
        assert_eq!(census.records.len(), 4);
        assert_eq!(census.records[3].chain, Chain::Flux);

        // The summary explains the funnel and excludes the Flux node.
        assert_eq!(
            census.to_string(),
            "Known addresses: 6, attempted: 5, TCP connected: 5, sent Version: 4\n\
             Top reasons for no Version:\n  \
             closed before Version: 1\n\
             Zcash census (Flux excluded)\n\
             Zcash tip for the height rule: 3500000\n\
             Nodes with a Version message: 4 (3 Zcash, 1 Flux)\n\
             Ready for NU8 (protocol 170210 or higher): 2 of 3 (66.7%)\n\
             Behind NU8: 1\n  \
             /Zakura:1.9.0/ at protocol 170190: 1\n\
             Zebra: 2 (2 at 170210+)\n  \
             4.0.0: 1\n  \
             4.1.0: 1\n\
             Zakura: 1 (0 at 170210+)\n  \
             1.9.0: 1\n"
        );

        // The flag overrides the estimate.
        assert_eq!(Census::new(&nodes, Some(42)).zcash_tip, Some(42));
    }

    #[test]
    fn write_ndjson_gz_test() {
        use std::io::Read;

        use flate2::read::GzDecoder;

        let nodes = HashMap::from([
            (
                "192.0.2.1:8233".parse().unwrap(),
                node("/Zebra:4.1.0/", 3_500_000),
            ),
            ("192.0.2.2:8233".parse().unwrap(), KnownNode::default()),
        ]);
        let dir = std::env::temp_dir().join(format!("census-test-{}", std::process::id()));
        let run_start = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();

        let path = Census::new(&nodes, TIP)
            .write_ndjson_gz(&dir, run_start)
            .unwrap();
        assert_eq!(path, dir.join("census-20261012T140000Z.ndjson.gz"));

        let mut ndjson = String::new();
        GzDecoder::new(File::open(&path).unwrap())
            .read_to_string(&mut ndjson)
            .unwrap();
        assert_eq!(ndjson.lines().count(), 1);
        assert!(ndjson.ends_with("\"versions\":3}\n"));

        fs::remove_dir_all(&dir).unwrap();
    }

    /// Every line of a written file.
    fn lines(path: &Path) -> Vec<String> {
        let mut text = String::new();
        io::Read::read_to_string(
            &mut flate2::read::GzDecoder::new(File::open(path).unwrap()),
            &mut text,
        )
        .unwrap();
        text.lines().map(str::to_owned).collect()
    }

    #[test]
    fn each_write_records_the_run_and_only_the_exit_write_calls_it_complete() {
        let nodes = HashMap::from([
            (
                "192.0.2.1:8233".parse().unwrap(),
                node("/Zebra:4.1.0/", 3_500_000),
            ),
            ("192.0.2.2:8233".parse().unwrap(), KnownNode::default()),
        ]);
        let dir = std::env::temp_dir().join(format!("run-test-{}", std::process::id()));
        let run_start = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        let census = Census::new(&nodes, TIP);
        let read = || -> serde_json::Value {
            serde_json::from_str(&lines(&dir.join("run-20261012T140000Z.ndjson.gz"))[0]).unwrap()
        };

        census
            .write_run(
                &dir,
                run_start,
                run_start + chrono::Duration::minutes(30),
                false,
            )
            .unwrap();
        let run = read();
        assert_eq!(run["complete"], false);
        assert!(run.get("still_running").is_none()); // only a snapshot carries it
        assert_eq!(run["written_at"], "2026-10-12T14:30:00Z");
        assert_eq!(run["sent_version"], 1);
        assert_eq!(run["attempted"], 1);
        assert_eq!(run["known"], 2);
        assert_eq!(run["newest_version"], census.records[0].last_seen.as_str());
        assert_eq!(run["tip"], TIP.unwrap());
        assert_eq!(run["gossip_full"], false);
        let mut capped = Census::new(&nodes, TIP);
        capped.gossip_full = true;
        capped.write_run(&dir, run_start, run_start, false).unwrap();
        assert_eq!(read()["gossip_full"], true);

        census
            .write_run(
                &dir,
                run_start,
                run_start + chrono::Duration::hours(1),
                true,
            )
            .unwrap();
        assert_eq!(read()["complete"], true);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn export_is_complete_only_when_finished_and_the_census_was_written() {
        let nodes = HashMap::from([(
            "192.0.2.1:8233".parse().unwrap(),
            node("/Zebra:4.1.0/", 3_500_000),
        )]);
        let dir = std::env::temp_dir().join(format!("export-test-{}", std::process::id()));
        let run_start = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        let census = Census::new(&nodes, TIP);
        let complete = || -> serde_json::Value {
            let line = &lines(&dir.join("run-20261012T140000Z.ndjson.gz"))[0];
            serde_json::from_str::<serde_json::Value>(line).unwrap()["complete"].clone()
        };

        census.export(&dir, run_start, run_start, false).unwrap();
        assert_eq!(complete(), false); // an interval write
        assert!(dir.join("census-20261012T140000Z.ndjson.gz").exists());
        census.export(&dir, run_start, run_start, true).unwrap();
        assert_eq!(complete(), true); // the run reached its duration

        // The census write fails: the run record still goes out, and says partial.
        fs::remove_file(dir.join("census-20261012T140000Z.ndjson.gz")).unwrap();
        fs::create_dir(dir.join("census-20261012T140000Z.ndjson.gz")).unwrap();
        assert!(census.export(&dir, run_start, run_start, true).is_err());
        assert_eq!(complete(), false);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn newest_version_is_the_latest_of_many_nodes() {
        let older = KnownNode {
            last_seen: Some(Utc.with_ymd_and_hms(2026, 10, 12, 13, 0, 0).unwrap()),
            ..node("/Zebra:4.1.0/", 3_500_000)
        };
        let newer = KnownNode {
            last_seen: Some(Utc.with_ymd_and_hms(2026, 10, 12, 13, 30, 0).unwrap()),
            ..node("/Zebra:4.1.0/", 3_500_000)
        };
        let nodes = HashMap::from([
            ("192.0.2.1:8233".parse().unwrap(), older),
            ("192.0.2.2:8233".parse().unwrap(), newer),
        ]);
        let dir = std::env::temp_dir().join(format!("newest-test-{}", std::process::id()));
        let run_start = Utc.with_ymd_and_hms(2026, 10, 12, 13, 0, 0).unwrap();
        Census::new(&nodes, TIP)
            .write_run(&dir, run_start, run_start, true)
            .unwrap();
        let line = &lines(&dir.join("run-20261012T130000Z.ndjson.gz"))[0];
        let run: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(run["newest_version"], "2026-10-12T13:30:00Z");
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn versions_never_exceed_attempts() {
        let node = KnownNode {
            versions: 9,
            ..node("/Zebra:4.1.0/", 3_500_000)
        };
        let record = CensusRecord::new("192.0.2.1:8233".parse().unwrap(), &node, TIP).unwrap();
        assert_eq!(record.versions, 4);
    }

    #[test]
    fn unanswered_lists_each_attempted_address_without_a_version() {
        let nodes = HashMap::from([
            (
                "192.0.2.1:8233".parse().unwrap(),
                node("/Zebra:4.1.0/", 3_500_000),
            ),
            ("192.0.2.2:8233".parse().unwrap(), KnownNode::default()),
            (
                "192.0.2.3:8233".parse().unwrap(),
                KnownNode {
                    connection_attempts: 3,
                    last_connected: Some(Instant::now()),
                    last_failure: Some("closed before Version".into()),
                    ..Default::default()
                },
            ),
            (
                "[2001:db8::1]:8233".parse().unwrap(),
                KnownNode {
                    connection_attempts: 2,
                    last_failure: Some("refused".into()),
                    ..Default::default()
                },
            ),
        ]);
        let dir = std::env::temp_dir().join(format!("unanswered-test-{}", std::process::id()));
        let run_start = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        Census::new(&nodes, TIP)
            .write_ndjson_gz(&dir, run_start)
            .unwrap();
        assert_eq!(
            lines(&dir.join("unanswered-20261012T140000Z.ndjson.gz")),
            [
                r#"{"ip":"192.0.2.3","port":8233,"attempts":3,"tcp_connected":true,"reason":"closed before Version"}"#,
                r#"{"ip":"2001:db8::1","port":8233,"attempts":2,"tcp_connected":false,"reason":"refused"}"#,
            ]
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn gossip_lists_who_told_us_about_whom() {
        let gossip = Gossip::from([(
            "192.0.2.1:8233".parse().unwrap(),
            HashMap::from([(
                "192.0.2.9:18233".parse().unwrap(),
                GossipedAddr {
                    services: 1,
                    last_seen: 1_795_600_000,
                    named_at: Instant::now(),
                },
            )]),
        )]);
        let dir = std::env::temp_dir().join(format!("gossip-test-{}", std::process::id()));
        let run_start = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        let path = write_gossip(&gossip, &dir, run_start).unwrap();
        assert_eq!(path, dir.join("gossip-20261012T140000Z.ndjson.gz"));
        assert_eq!(
            lines(&path),
            [
                r#"{"from":"192.0.2.1:8233","addr":"192.0.2.9:18233","services":1,"last_seen":1795600000}"#
            ]
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_rolling_snapshot_counts_its_window_and_the_whole_crawl() {
        let since = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        let window = Duration::from_secs(9_000);
        let heard = |minutes: i64| KnownNode {
            last_seen: Some(since + chrono::Duration::minutes(minutes)),
            ..node("/Zebra:7.1.0/", 3_500_000)
        };
        let at = |ip: &str| -> SocketAddr { format!("{ip}:8233").parse().unwrap() };
        let nodes = HashMap::from([
            (at("192.0.2.1"), heard(20)),
            (
                at("192.0.2.2"), // its last Version is from before the window, and it closes on us since
                KnownNode {
                    last_failure: Some("closed before Version".into()),
                    ..heard(-1)
                },
            ),
            (at("192.0.2.3"), heard(0)),
            (at("192.0.2.4"), KnownNode::default()), // never dialed
            (
                at("192.0.2.5"), // took a connection once, before the window
                KnownNode {
                    connection_attempts: 9,
                    last_connected: Instant::now().checked_sub(window * 2),
                    last_failure: Some("refused".into()),
                    ..Default::default()
                },
            ),
        ]);

        let kept = in_window(&nodes, since, window);
        let census = Census::new(&kept, TIP);
        let ips: Vec<_> = census.records.iter().map(|r| r.ip.to_string()).collect();
        assert_eq!(ips, ["192.0.2.1", "192.0.2.3"]);
        // Every attempted address is in one file or the other.
        assert_eq!(
            census.funnel,
            Funnel {
                known: 5,
                attempted: 4,
                connected: 3,
                answered: 2,
                failures: vec![("closed before Version", 1), ("refused", 1)],
            }
        );
        assert_eq!(census.unanswered.len(), 2);

        let dir = std::env::temp_dir().join(format!("window-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let now = since + chrono::Duration::seconds(9_000);
        let folder =
            write_snapshot(&nodes, &Gossip::default(), false, TIP, &dir, since, now).unwrap();
        let run: serde_json::Value =
            serde_json::from_str(&lines(&folder.join("run-20261012T140000Z.ndjson.gz"))[0])
                .unwrap();
        assert_eq!(run["connected"], 3);
        assert_eq!(run["sent_version"], 2);
        assert_eq!(run["connected_since_start"], 4);
        assert_eq!(run["sent_version_since_start"], 3);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_rolling_snapshot_is_one_folder_written_whole_with_a_complete_run_record() {
        let since = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        let now = since + chrono::Duration::minutes(150);
        let nodes = HashMap::from([
            (
                "192.0.2.1:8233".parse().unwrap(),
                node("/Zebra:7.1.0/", 3_500_000),
            ),
            (
                "192.0.2.2:8233".parse().unwrap(),
                KnownNode {
                    connection_attempts: 2,
                    ..Default::default()
                },
            ),
        ]);
        let dir = std::env::temp_dir().join(format!("snapshot-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let folder =
            write_snapshot(&nodes, &Gossip::default(), false, TIP, &dir, since, now).unwrap();

        assert_eq!(folder, dir.join("20261012T163000Z")); // named by when it was written
        let mut names: Vec<_> = fs::read_dir(&folder)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        // Inside, the files carry the window's start, which is the census's start
        assert_eq!(
            names,
            [
                "census-20261012T140000Z.ndjson.gz",
                "gossip-20261012T140000Z.ndjson.gz",
                "run-20261012T140000Z.ndjson.gz",
                "unanswered-20261012T140000Z.ndjson.gz"
            ]
        );
        let run: serde_json::Value =
            serde_json::from_str(&lines(&folder.join("run-20261012T140000Z.ndjson.gz"))[0])
                .unwrap();
        assert_eq!(run["complete"], true);
        // A snapshot says the crawler is still dialing, so a spot check keeps away from its nodes
        assert_eq!(run["still_running"], true);
        assert_eq!(run["run_start"], "2026-10-12T14:00:00Z");
        assert_eq!(run["written_at"], "2026-10-12T16:30:00Z");
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1); // and no half-written folder beside it
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_census_line_carries_the_readings_of_its_window() {
        let since = Utc.with_ymd_and_hms(2026, 10, 12, 14, 0, 0).unwrap();
        let reading = |minutes: i64, height| Reading {
            at: since + chrono::Duration::minutes(minutes),
            height,
            clock_offset_s: 2,
        };
        let addr: SocketAddr = "192.0.2.1:8233".parse().unwrap();
        let mut heard = node("/Zebra:7.1.0/", 3_500_010);
        heard.readings = vec![
            reading(-6, 3_499_990),
            reading(0, 3_500_000),
            reading(5, 3_500_010),
        ];
        let nodes = in_window(
            &HashMap::from([(addr, heard)]),
            since,
            Duration::from_secs(9_000),
        );

        let line =
            serde_json::to_string(&CensusRecord::new(addr, &nodes[&addr], TIP).unwrap()).unwrap();
        assert!(line.ends_with(concat!(
            r#""versions":3,"readings":[{"at":"2026-10-12T14:00:00Z","height":3500000,"clock_offset_s":2},"#,
            r#"{"at":"2026-10-12T14:05:00Z","height":3500010,"clock_offset_s":2}]}"#
        )));
    }
}
