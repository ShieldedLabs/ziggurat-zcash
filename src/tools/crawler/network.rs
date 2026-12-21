use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{atomic::AtomicBool, Arc},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use time::OffsetDateTime;
use ziggurat_core_crawler::connection::KnownConnection;
use ziggurat_zcash::protocol::payload::{addr::NetworkAddr, ProtocolVersion, VarStr};

use crate::{
    census::{self, classify_chain},
    chain::Locator,
    metrics::ZCASH_P2P_DEFAULT_MAINNET_PORT,
};

/// The elapsed time before a connection should be regarded as inactive.
pub const LAST_SEEN_CUTOFF: u64 = 10 * 60;
/// The wait before the crawler reconnects to a node that sent its Version.
/// Zebra and Zakura drop an inbound connection from an IP that connected in the last
/// 119 seconds (`MIN_PEER_RECONNECTION_DELAY`), so this must be longer.
pub const RECONNECT_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// The first wait before the crawler retries an address that failed at the TCP level.
/// The wait doubles with each failure, up to 32 minutes.
const RETRY_BACKOFF_BASE: Duration = Duration::from_secs(60);
const RETRY_BACKOFF_MAX_DOUBLINGS: u8 = 5;

/// The addresses kept from one node, which bounds what a peer that invents them can take.
const MAX_GOSSIP_PER_SOURCE: usize = 5_000;
/// Gossip entries kept in all. The per-source cap alone lets one host
/// with many ports fill memory, since every ip:port is its own source.
const MAX_GOSSIP_TOTAL: usize = 500_000;
/// Addresses known in all. A crawl of eleven hours knew 19,000 and held 185,000 gossip entries.
/// With both limits full and the copies the main loop makes, the crawler fits in 2 GB.
const MAX_KNOWN_NODES: usize = 100_000;
/// Addresses known on one operator's network. The most ports heard for one IP is 63.
const MAX_KNOWN_PER_OPERATOR: usize = 1_000;
/// How long a port that took a connection is held without a Version before votes can move it.
const PORT_TRIAL: Duration = Duration::from_secs(24 * 60 * 60);
/// The ports of one host dialed inside `PORT_TRIAL`. In a live run 290 of the 294 hosts that
/// took a connection did so on one of the first three.
const MAX_PORTS_PER_TRIAL: usize = 3;
/// Gossip entries kept from one operator's network: four full sources' worth.
const MAX_GOSSIP_PER_OPERATOR: usize = 4 * MAX_GOSSIP_PER_SOURCE;

#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum ConnectionState {
    /// The node is not connected.
    #[default]
    Disconnected,
    /// The node is connected.
    Connected,
}

/// How many readings a node keeps: at one contact per five minutes, about five hours, which
/// covers the snapshot window.
// shortcut: a crawl with a longer window loses the oldest readings, raise this with the window.
pub const READINGS_KEPT: usize = 64;

/// One Version message a node sent: when it arrived, and what it said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reading {
    pub at: DateTime<Utc>,
    pub height: i32,
    pub clock_offset_s: i64,
}

/// A node encountered in the network or obtained from one of the peers.
#[derive(Debug, Default, Clone)]
pub struct KnownNode {
    // The address is omitted, as it's a key in the owning HashMap.
    /// The last time the node was successfully connected to.
    pub last_connected: Option<Instant>,
    /// The last time a connection to the node ended, or a dial to it failed.
    pub last_disconnected: Option<Instant>,
    /// The time it took to complete a connection.
    pub handshake_time: Option<Duration>,
    /// The node's protocol version.
    pub protocol_version: Option<ProtocolVersion>,
    /// The node's user agent.
    pub user_agent: Option<VarStr>,
    /// The node's block height.
    pub start_height: Option<i32>,
    /// The number of services supported by the node.
    pub services: Option<u64>,
    /// The node's transaction relay flag.
    pub relay: Option<bool>,
    /// The first time the node's Version message arrived.
    pub first_seen: Option<DateTime<Utc>>,
    /// The latest time the node's Version message arrived.
    pub last_seen: Option<DateTime<Utc>>,
    /// The number of subsequent connection errors.
    pub connection_failures: u8,
    /// The number of connection attempts.
    pub connection_attempts: u32,
    /// How many Version messages the node sent us.
    pub versions: u32,
    /// The node's clock minus ours, in seconds, at its latest Version.
    pub clock_offset_s: Option<i64>,
    /// The node's Version messages, oldest first, up to the newest `READINGS_KEPT`.
    pub readings: Vec<Reading>,
    /// When the latest trial of this port began: the first connect, or the first after an older
    /// trial ran out.
    pub trial_start: Option<Instant>,
    /// The time of the latest connection attempt.
    pub last_attempt: Option<Instant>,
    /// When the node was last asked for addresses.
    pub asked_at: Option<Instant>,
    /// When the node was last asked for headers, with which blocks, in which generation.
    pub asked_height: Option<(Instant, Locator, u32)>,
    /// Whether that request has had its reply. Only one reply is read per request.
    pub height_answered: bool,
    /// Set while a headers request is open, so the reply may pass the small message limit once.
    pub big_reply: Arc<AtomicBool>,
    /// Whether `--hold` let the node stay at its latest Version. Cleared when it disconnects.
    pub held: bool,
    /// When a held node's height was last read.
    pub last_height: Option<Instant>,
    /// Whether the height below comes from the Version of this session, with no reply yet.
    pub height_is_fresh: bool,
    /// When the latest Version arrived.
    pub last_version: Option<Instant>,
    /// Why the node sent no Version message on the latest attempt.
    pub last_failure: Option<String>,
    /// The node's state.
    pub state: ConnectionState,
}

/// Why a node is due for a connection attempt. The crawler tries the classes in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Retry {
    /// The node sent its Version before. It goes first, so a node we can read is read again
    /// as soon as its host has rested, and its readings keep coming.
    Answered,
    /// The node accepted TCP but closed before its Version message, because its inbound
    /// slots were full. A slot can free up at any time, so it is due as soon as its host has
    /// rested.
    SlotsFull,
    /// The crawler never tried the address.
    New,
    /// The address failed at the TCP level, whether or not it answered before.
    Later,
}

impl KnownNode {
    /// A dial is about to start. It clears the reason of an older failure, so the exported
    /// reason is this attempt's. Cleared here, ahead of the connect: a peer that accepts
    /// and closes at once can have its close recorded before the connect call returns.
    pub fn dial_started(&mut self, at: Instant) {
        self.last_failure = None;
        // Stamped at the start, so a dial still in flight already holds its host's five minutes.
        self.last_attempt = Some(at);
    }

    /// Whether the port is held at `now`: a trial began, or a Version or a held node's height
    /// came, inside `PORT_TRIAL`.
    fn on_trial(&self, now: Instant) -> bool {
        self.trial_start
            .max(self.last_version)
            .max(self.last_height)
            .is_some_and(|at| now.saturating_duration_since(at) < PORT_TRIAL)
    }

    /// Whether `--hold` keeps the node: it was let stay at its Version, and no dial has come since.
    pub fn is_held(&self) -> bool {
        self.held && self.answered_dial()
    }

    /// Whether the blocks the node shows, and its Version height, count toward our blocks and
    /// votes. A Flux node can pass as zcashd, so only Zebra and Zakura count.
    pub fn shapes_heights(&self) -> bool {
        self.user_agent
            .as_ref()
            .is_some_and(|agent| census::is_zebra_or_zakura(&agent.0))
    }

    /// Whether the latest dial has brought a Version.
    pub fn answered_dial(&self) -> bool {
        self.last_version.is_some() && self.last_version >= self.last_attempt
    }

    /// Records a TCP connect.
    pub fn tcp_connected(&mut self, at: Instant) {
        self.connection_failures = 0;
        self.last_connected = Some(at);
        if !self.on_trial(at) {
            self.trial_start = Some(at);
        }
    }

    /// Records a Version message that says `theirs` and `height`, and arrived at `ours`.
    pub fn saw_version(&mut self, theirs: OffsetDateTime, ours: OffsetDateTime, height: i32) {
        let clock_offset_s = (theirs - ours).whole_seconds();
        self.versions += 1;
        self.last_version = Some(Instant::now());
        self.clock_offset_s = Some(clock_offset_s);
        self.keep_reading(Reading {
            at: DateTime::from_timestamp(ours.unix_timestamp(), 0).unwrap_or_default(),
            height,
            clock_offset_s,
        });
    }

    /// A held node was read again at `ours`, and is at `height`.
    pub fn saw_height(&mut self, height: i32, ours: DateTime<Utc>) {
        self.start_height = Some(height);
        self.last_seen = Some(ours);
        self.last_connected = Some(Instant::now());
        self.last_height = Some(Instant::now());
        self.keep_reading(Reading {
            at: ours,
            height,
            clock_offset_s: self.clock_offset_s.unwrap_or_default(),
        });
    }

    fn keep_reading(&mut self, reading: Reading) {
        if self.readings.len() == READINGS_KEPT {
            self.readings.remove(0);
        }
        self.readings.push(reading);
    }

    /// Returns why the node is due for a connection attempt at `now`, or `None` if it is not due.
    pub fn retry(&self, now: Instant) -> Option<Retry> {
        let since = |time: Option<Instant>| {
            time.map_or(Duration::MAX, |time| now.saturating_duration_since(time))
        };

        if self.protocol_version.is_some() && self.connection_failures == 0 {
            // The window runs from the end of the last session, or its start while none ended.
            let last = self.last_connected.max(self.last_disconnected);
            (since(last) >= RECONNECT_INTERVAL).then_some(Retry::Answered)
        } else if self.last_connected.is_some() && self.connection_failures == 0 {
            Some(Retry::SlotsFull)
        } else if self.connection_attempts == 0 {
            Some(Retry::New)
        } else {
            let doublings = self
                .connection_failures
                .saturating_sub(1)
                .min(RETRY_BACKOFF_MAX_DOUBLINGS);
            let backoff = RETRY_BACKOFF_BASE * (1 << doublings);
            (since(self.last_attempt) >= backoff).then_some(Retry::Later)
        }
    }
}

/// What Zebra counts as one peer for its inbound limit: an IPv4 address, or an IPv6 /64.
pub fn host(addr: &SocketAddr) -> [u8; 16] {
    match addr.ip().to_canonical() {
        std::net::IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
        std::net::IpAddr::V6(v6) => {
            let mut prefix = v6.octets();
            prefix[8..].fill(0);
            prefix
        }
    }
}

/// The network one operator is likely to hold: an IPv4 address, or an IPv6 /48. A /48 is 65,536
/// hosts to Zebra, so a vote or a limit per host would give its operator that many.
/// The most nodes `--hold` keeps in one operator's network, and in all. The rest of the
/// crawler's 1,200 connections stay free for dials.
pub const MAX_HELD_PER_OPERATOR: usize = 8;
pub const MAX_HELD: usize = 1_000;

/// Whether `--hold` may keep `addr`, which just sent its Version: its port and user agent put it
/// on the Zcash chain, so the blocks it shows can count, and the caps leave room.
pub fn may_hold(nodes: &HashMap<SocketAddr, KnownNode>, addr: &SocketAddr) -> bool {
    let Some(node) = nodes.get(addr) else {
        return false;
    };
    let user_agent = node
        .user_agent
        .as_ref()
        .map_or("", |agent| agent.0.as_str());
    if classify_chain(addr.port(), user_agent, 0, None) != census::Chain::Zcash {
        return false;
    }
    let held = nodes
        .iter()
        .filter(|(other, n)| *other != addr && n.is_held());
    let (mut all, mut same) = (0, 0);
    for (other, _) in held {
        all += 1;
        same += usize::from(operator(other) == operator(addr));
    }
    all < MAX_HELD && same < MAX_HELD_PER_OPERATOR
}

pub fn operator(addr: &SocketAddr) -> [u8; 16] {
    let mut net = host(addr);
    if addr.ip().to_canonical().is_ipv6() {
        net[6..].fill(0);
    }
    net
}

/// Whether an address can be a node on the public internet. A peer can name any address, and
/// a private one would point the crawler at its own network.
pub fn is_public(addr: &SocketAddr) -> bool {
    let routable = match addr.ip().to_canonical() {
        std::net::IpAddr::V4(ip) => {
            let [a, b, ..] = ip.octets();
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || a == 0
                || a >= 224
                || (a == 100 && (64..128).contains(&b)))
        }
        // The global unicast range.
        std::net::IpAddr::V6(ip) => ip.segments()[0] & 0xe000 == 0x2000,
    };
    routable && addr.port() != 0
}

/// The addresses to dial at `now`: one contact per host per `RECONNECT_INTERVAL` from the end
/// of the last, whatever became of it, and one port per IP at a time: 8233 first when a peer
/// names it, then the one that the most operators name (`named_by`). A port that takes a connection is held for
/// `PORT_TRIAL`, and for as long after that as it sends Versions. One that takes none is not,
/// since the first dial comes when few peers have named the host. A host is dialed on at most
/// `MAX_PORTS_PER_TRIAL` ports inside `PORT_TRIAL`. Peers name dozens of ports for some IPs, and trying them all
/// would be a port scan. `order` is the caller's preference, most wanted first.
pub fn due_politely(
    nodes: &HashMap<SocketAddr, KnownNode>,
    named_by: &HashMap<SocketAddr, usize>,
    dials: &HashMap<SocketAddr, Instant>,
    order: Vec<(Retry, SocketAddr)>,
    now: Instant,
) -> Vec<SocketAddr> {
    let recent = |at: Instant| now.saturating_duration_since(at) < PORT_TRIAL;
    let mut tried: HashMap<_, usize> = HashMap::new();
    for (addr, _) in dials.iter().filter(|(_, at)| recent(**at)) {
        *tried.entry(addr.ip().to_canonical()).or_default() += 1;
    }
    let mut latest: HashMap<[u8; 16], Instant> = HashMap::new();
    let mut ports = HashMap::new();
    for (addr, node) in nodes {
        // A port that connects without a Version can be a node with full slots, or no node.
        let connects = node.last_connected.is_some_and(recent);
        let ip = addr.ip().to_canonical();
        let dialed = dials.get(addr).copied().is_some_and(recent);
        let votes = named_by.get(addr).copied().unwrap_or(0);
        let default_port = addr.port() == ZCASH_P2P_DEFAULT_MAINNET_PORT;
        let may_dial = dialed
            || tried
                .get(&ip)
                .is_none_or(|ports| *ports < MAX_PORTS_PER_TRIAL);
        let rank = (
            node.on_trial(now),
            may_dial,
            default_port && !dialed && votes > 0,
            votes,
            connects,
            default_port,
            Reverse(addr.port()),
        );
        let best = ports.entry(ip).or_insert(rank);
        *best = (*best).max(rank);
        for at in [
            node.last_attempt,
            node.last_connected,
            node.last_disconnected,
        ]
        .into_iter()
        .flatten()
        {
            let seen = latest.entry(host(addr)).or_insert(at);
            *seen = (*seen).max(at);
        }
    }
    let mut taken = HashSet::new();
    order
        .into_iter()
        .map(|(_, addr)| addr)
        .filter(|addr| {
            let rested = latest
                .get(&host(addr))
                .is_none_or(|at| now.saturating_duration_since(*at) >= RECONNECT_INTERVAL);
            let (held, may_dial, .., Reverse(port)) = ports[&addr.ip().to_canonical()];
            rested && (held || may_dial) && addr.port() == port && taken.insert(host(addr))
        })
        .collect()
}

/// An address as one node described it.
#[derive(Debug, Clone, Copy)]
pub struct GossipedAddr {
    pub services: u64,
    /// When that node says it last saw the address, in Unix seconds.
    pub last_seen: i64,
    /// When that node last named the address to us.
    pub named_at: Instant,
}

/// What each node told us about other addresses. It proves the node heard of an address.
pub type Gossip = HashMap<SocketAddr, HashMap<SocketAddr, GossipedAddr>>;

/// The list of nodes and connections the crawler is aware of.
#[derive(Default)]
pub struct KnownNetwork {
    pub nodes: RwLock<HashMap<SocketAddr, KnownNode>>,
    pub connections: RwLock<HashSet<KnownConnection>>,
    pub gossip: RwLock<Gossip>,
    /// The latest dial of each address inside `PORT_TRIAL`, kept apart from `nodes` so that a
    /// forgotten address still counts toward its host's ports.
    pub dials: RwLock<HashMap<SocketAddr, Instant>>,
    /// Entries in `gossip`, counted as they are added, so the total cap is one comparison.
    gossip_held: std::sync::atomic::AtomicUsize,
    /// When gossip was last turned away at the total cap, so the run record can say the
    /// gossip file is cut. The cap is first come, first kept.
    refused_at: RwLock<Option<Instant>>,
}

impl KnownNetwork {
    /// Extends the list of known nodes and connections, up to the caps on known nodes.
    pub fn add_addrs(&self, source: SocketAddr, listening_addrs: &[SocketAddr]) {
        let mut nodes = self.nodes.write();
        nodes.entry(source).or_default();
        let mut held: HashMap<_, usize> = HashMap::new();
        for addr in nodes.keys() {
            *held.entry(operator(addr)).or_default() += 1;
        }
        for addr in listening_addrs {
            if nodes.contains_key(addr) {
                continue;
            }
            let held = held.entry(operator(addr)).or_default();
            if nodes.len() < MAX_KNOWN_NODES && *held < MAX_KNOWN_PER_OPERATOR {
                nodes.entry(*addr).or_default();
                *held += 1;
            }
        }
        let mut connections = self.connections.write();
        for addr in listening_addrs {
            if nodes.contains_key(addr) {
                connections.insert(KnownConnection::new(source, *addr));
            }
        }
    }

    /// How many operators name each address. One counts once, however often it says so.
    pub fn named_by(&self) -> HashMap<SocketAddr, usize> {
        let gossip = self.gossip.read();
        let pairs: HashSet<_> = gossip
            .iter()
            .flat_map(|(from, known)| known.keys().map(|addr| (operator(from), *addr)))
            .collect();
        let mut named = HashMap::new();
        for (_, addr) in pairs {
            *named.entry(addr).or_default() += 1;
        }
        named
    }

    /// Drops what nobody has said for a whole `window`, so a crawl can run for weeks: the
    /// gossip, and each address that is no longer named and took no connection in the window.
    /// One contacted in the last five minutes stays, since its host is still resting. The gossip of
    /// `held` stays too.
    pub fn forget_unnamed(&self, now: Instant, window: Duration, held: &HashSet<SocketAddr>) {
        use std::sync::atomic::Ordering::Relaxed;
        let recent = |at: Instant, within| now.saturating_duration_since(at) <= within;
        self.dials.write().retain(|_, at| recent(*at, PORT_TRIAL));
        let mut gossip = self.gossip.write();
        // `held` named theirs once, so it stays while they are held.
        gossip.retain(|source, known| {
            if !held.contains(source) {
                known.retain(|_, said| recent(said.named_at, window));
            }
            !known.is_empty()
        });
        self.gossip_held
            .store(gossip.values().map(HashMap::len).sum(), Relaxed);
        let named: HashSet<_> = gossip.values().flat_map(HashMap::keys).collect();
        self.nodes.write().retain(|addr, node| {
            named.contains(addr)
                || node.last_connected.is_some_and(|at| recent(at, window))
                || node
                    .last_attempt
                    .max(node.last_disconnected)
                    .is_some_and(|at| recent(at, RECONNECT_INTERVAL))
        });
        self.refused_at.write().take_if(|at| !recent(*at, window));
    }

    /// Keeps what `source` said about other addresses, the newest sighting of each. Returns the
    /// addresses it holds from `source` afterwards, out of `addrs`.
    pub fn add_gossip(&self, source: SocketAddr, addrs: &[NetworkAddr]) -> Vec<SocketAddr> {
        self.add_gossip_capped(source, addrs, MAX_GOSSIP_TOTAL)
    }

    fn add_gossip_capped(
        &self,
        source: SocketAddr,
        addrs: &[NetworkAddr],
        total_cap: usize,
    ) -> Vec<SocketAddr> {
        use std::sync::atomic::Ordering::Relaxed;
        let mut gossip = self.gossip.write(); // the count only changes under this lock
                                              // Every ip:port is its own source, so one host on many ports would otherwise take
                                              // the whole total and every later source would be turned away.
        let mut host_held: usize = gossip
            .iter()
            .filter(|(from, _)| operator(from) == operator(&source))
            .map(|(_, known)| known.len())
            .sum();
        let known = gossip.entry(source).or_default();
        for addr in addrs {
            let new = GossipedAddr {
                services: addr.services,
                last_seen: addr.last_seen.map_or(0, |time| time.unix_timestamp()),
                named_at: Instant::now(),
            };
            let under_total = self.gossip_held.load(Relaxed) < total_cap;
            let room = known.len() < MAX_GOSSIP_PER_SOURCE
                && host_held < MAX_GOSSIP_PER_OPERATOR
                && under_total;
            if !under_total && !known.contains_key(&addr.addr) {
                *self.refused_at.write() = Some(new.named_at);
            }
            let keep = known.get_mut(&addr.addr).map_or(room, |old| {
                old.named_at = new.named_at;
                new.last_seen > old.last_seen
            });
            if keep && known.insert(addr.addr, new).is_none() {
                self.gossip_held.fetch_add(1, Relaxed);
                host_held += 1;
            }
        }
        let named = addrs.iter().map(|addr| addr.addr);
        named.filter(|addr| known.contains_key(addr)).collect()
    }

    /// Whether any gossiped address was turned away at the total cap.
    pub fn gossip_full(&self) -> bool {
        self.refused_at.read().is_some()
    }

    /// Sets the node's connection state.
    pub fn set_node_state(&self, addr: SocketAddr, state: ConnectionState) {
        if let Some(node) = self.nodes.write().get_mut(&addr) {
            node.state = state;
        }
    }

    /// Returns a snapshot of the known connections.
    pub fn connections(&self) -> HashSet<KnownConnection> {
        self.connections.read().clone()
    }

    /// Returns a snapshot of the known nodes.
    pub fn nodes(&self) -> HashMap<SocketAddr, KnownNode> {
        self.nodes.read().clone()
    }

    /// Returns the number of known connections.
    pub fn num_connections(&self) -> usize {
        self.connections.read().len()
    }

    /// Returns the number of known nodes.
    pub fn num_nodes(&self) -> usize {
        self.nodes.read().len()
    }

    /// Prunes the list of known connections by removing connections last seen long ago.
    pub fn remove_old_connections(&self) {
        let mut old_conns: HashSet<KnownConnection> = HashSet::new();
        for conn in self.connections() {
            if conn.last_seen.elapsed().as_secs() > LAST_SEEN_CUTOFF {
                old_conns.insert(conn);
            }
        }

        if !old_conns.is_empty() {
            let mut conns = self.connections.write();
            for conn in old_conns {
                conns.remove(&conn);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The dials a crawl that made these nodes has on record.
    fn dials(nodes: &HashMap<SocketAddr, KnownNode>) -> HashMap<SocketAddr, Instant> {
        let dialed = |(addr, node): (&SocketAddr, &KnownNode)| Some((*addr, node.last_attempt?));
        nodes.iter().filter_map(dialed).collect()
    }

    #[test]
    fn only_zcash_nodes_are_held_up_to_the_caps() {
        let zebra = KnownNode {
            last_version: Some(Instant::now()),
            user_agent: Some(VarStr("/Zebra:8.0.1/".into())),
            ..Default::default()
        };
        let one = |addr: SocketAddr, node: &KnownNode| HashMap::from([(addr, node.clone())]);
        let v4 = |last, port| SocketAddr::from(([192, 0, 2, last], port));
        assert!(may_hold(&one(v4(1, 8233), &zebra), &v4(1, 8233)));
        assert!(!may_hold(&one(v4(1, 16125), &zebra), &v4(1, 16125)));
        let flux = KnownNode {
            user_agent: Some(VarStr("/MagicBean:9.0.6(FLUX)/".into())),
            ..zebra.clone()
        };
        assert!(!may_hold(&one(v4(1, 8233), &flux), &v4(1, 8233)));

        // One /48 with many /64s gets MAX_HELD_PER_OPERATOR, and another /48 still gets a seat.
        let v6 =
            |net: u16, host: u16| SocketAddr::from(([0x2001, 0xdb8, net, host, 0, 0, 0, 1], 8233));
        let held = KnownNode {
            held: true,
            ..zebra.clone()
        };
        let mut nodes: HashMap<_, _> = (0..MAX_HELD_PER_OPERATOR as u16)
            .map(|host| (v6(1, host), held.clone()))
            .collect();
        nodes.insert(v6(1, 999), zebra.clone());
        nodes.insert(v6(2, 0), zebra.clone());
        assert!(!may_hold(&nodes, &v6(1, 999)));
        assert!(may_hold(&nodes, &v6(2, 0)));
        // A held node that has been dialed again no longer takes a seat.
        nodes.get_mut(&v6(1, 0)).unwrap().last_attempt =
            Some(Instant::now() + Duration::from_millis(1));
        assert!(may_hold(&nodes, &v6(1, 999)));
    }

    #[test]
    fn a_held_node_keeps_its_port_and_its_gossip_while_it_is_read() {
        let start = Instant::now();
        let node = KnownNode {
            trial_start: Some(start),
            last_height: Some(start + PORT_TRIAL),
            ..Default::default()
        };
        assert!(node.on_trial(start + PORT_TRIAL + Duration::from_secs(60)));

        let network = KnownNetwork::default();
        let (peer, named) = (
            SocketAddr::from(([192, 0, 2, 1], 8233)),
            SocketAddr::from(([192, 0, 2, 2], 8233)),
        );
        network.add_gossip(peer, &[NetworkAddr::new(named)]);
        network.add_addrs(peer, &[named]);
        let window = Duration::from_secs(9_000);
        network.forget_unnamed(start + 2 * window, window, &HashSet::from([peer]));
        assert!(network.nodes().contains_key(&named));
        network.forget_unnamed(start + 2 * window, window, &HashSet::new());
        assert!(!network.nodes().contains_key(&named));
    }

    #[test]
    fn an_ip_is_dialed_on_one_port_at_a_time_and_held_there_once_it_connects() {
        let start = Instant::now();
        let at = |port| SocketAddr::from(([192, 0, 2, 1], port));
        let due = |nodes: &HashMap<SocketAddr, KnownNode>, named: &[(u16, usize)], now| {
            let order = nodes.keys().map(|a| (Retry::New, *a)).collect();
            let named = named.iter().map(|(port, n)| (at(*port), *n)).collect();
            let due = due_politely(nodes, &named, &dials(nodes), order, now);
            due.iter().map(SocketAddr::port).collect::<Vec<_>>()
        };
        let mut nodes: HashMap<_, _> = [8233, 9000]
            .map(|port| (at(port), KnownNode::default()))
            .into();

        // 8233 gets the first dial. When nothing listens there, the port most operators name is
        // next, so one false name for 8233 costs a node five minutes.
        assert_eq!(due(&nodes, &[(9000, 100), (8233, 1)], start), [8233]);
        nodes.get_mut(&at(8233)).unwrap().dial_started(start);
        let rested = start + RECONNECT_INTERVAL;
        assert_eq!(due(&nodes, &[(9000, 100), (8233, 1)], rested), [9000]);
        nodes.insert(at(8233), KnownNode::default());

        // The first dial went to the only port named then, and took no connection. Once more
        // peers name another port, that one is next, after the host has rested.
        let node = nodes.get_mut(&at(9000)).unwrap();
        node.dial_started(start);
        node.connection_failures = 1;
        let votes = [(9000, 1), (8233, 50)];
        assert!(due(&nodes, &votes, start + Duration::from_secs(299)).is_empty());
        let rested = start + RECONNECT_INTERVAL;
        assert_eq!(due(&nodes, &votes, rested), [8233]);
        // A dead port is not left for one that fewer name, so a crawl never walks the ports.
        nodes.get_mut(&at(8233)).unwrap().dial_started(start);
        assert_eq!(due(&nodes, &[(9000, 5), (8233, 1)], rested), [9000]);

        // A fourth port waits until one of the three tried has rested for a day.
        let mut four = HashMap::new();
        for port in 1..=4 {
            four.insert(at(port), KnownNode::default());
            if port < 4 {
                four.get_mut(&at(port)).unwrap().dial_started(start);
            }
        }
        assert_eq!(due(&four, &[(4, 50), (2, 3)], rested), [2]);
        assert_eq!(due(&four, &[(4, 50), (2, 3)], start + PORT_TRIAL), [4]);

        // A tried port still counts once its address is forgotten.
        let on_record = dials(&four);
        four.retain(|addr, _| *addr == at(4));
        let named = HashMap::from([(at(4), 50)]);
        let order = vec![(Retry::New, at(4))];
        let due_at = |now| due_politely(&four, &named, &on_record, order.clone(), now);
        assert!(due_at(rested).is_empty());
        assert_eq!(due_at(start + PORT_TRIAL), [at(4)]);

        // A connect holds the port, whatever peers say next, also under the mapped form of the IP.
        nodes.get_mut(&at(9000)).unwrap().tcp_connected(start);
        let mapped = "[::ffff:192.0.2.1]:8233".parse().unwrap();
        nodes.insert(mapped, KnownNode::default());
        let later = start + PORT_TRIAL - Duration::from_secs(1);
        assert_eq!(due(&nodes, &votes, later), [9000]);

        // A day without a Version frees it, though it still connects. 8233 gets a dial again, and
        // then a tie keeps the port that connects, since a node with full slots looks the same.
        nodes.get_mut(&at(9000)).unwrap().tcp_connected(later);
        let rested = later + RECONNECT_INTERVAL;
        assert_eq!(due(&nodes, &votes, rested), [8233]);
        nodes.remove(&mapped);
        nodes.get_mut(&at(8233)).unwrap().dial_started(later);
        assert_eq!(due(&nodes, &[(9000, 9), (8233, 9)], rested), [9000]);

        // A Version holds it for another day.
        nodes.get_mut(&at(9000)).unwrap().last_version = Some(later);
        assert_eq!(due(&nodes, &votes, rested), [9000]);
    }

    #[test]
    fn a_host_rests_from_the_end_of_its_last_session() {
        let now = Instant::now();
        let ago = |secs| Some(now - Duration::from_secs(secs));
        let ended: SocketAddr = "[2001:db8::1]:8233".parse().unwrap();
        let sibling: SocketAddr = "[2001:db8::2]:8233".parse().unwrap();
        let mut nodes = HashMap::from([
            (
                ended,
                KnownNode {
                    trial_start: ago(400),
                    last_attempt: ago(400),
                    last_connected: ago(400),
                    last_disconnected: ago(299),
                    ..Default::default()
                },
            ),
            (sibling, KnownNode::default()),
        ]);
        let due = |nodes: &_| {
            due_politely(
                nodes,
                &HashMap::new(),
                &dials(nodes),
                vec![(Retry::New, sibling)],
                now,
            )
        };
        assert!(due(&nodes).is_empty());
        nodes.get_mut(&ended).unwrap().last_disconnected = ago(300);
        assert_eq!(due(&nodes), [sibling]);
    }

    #[test]
    fn an_operator_has_one_vote_for_an_address() {
        let network = KnownNetwork::default();
        let addr = SocketAddr::from(([192, 0, 2, 9], 9000));
        for from in [
            "192.0.2.1:8233",
            "192.0.2.1:9999",
            "[2001:db8::1]:8233",
            "[2001:db8:0:ffff::2]:8233",
        ] {
            let said = [NetworkAddr::new(addr), NetworkAddr::new(addr)];
            network.add_gossip(from.parse().unwrap(), &said);
        }
        assert_eq!(network.named_by()[&addr], 2);
    }

    #[test]
    fn an_address_nobody_names_for_a_window_is_forgotten() {
        let network = KnownNetwork::default();
        let at = |n| SocketAddr::from(([192, 0, 2, n], 8233));
        let (peer, named, resting) = (at(1), at(2), at(3));
        let window = Duration::from_secs(9_000);
        let start = Instant::now();
        network.add_gossip(peer, &[NetworkAddr::new(named), NetworkAddr::new(resting)]);
        network.add_addrs(peer, &[named, resting]);
        let later = start + window + Duration::from_secs(60);
        {
            let mut nodes = network.nodes.write();
            nodes.get_mut(&peer).unwrap().tcp_connected(start);
            nodes.get_mut(&resting).unwrap().dial_started(later);
        }

        network.forget_unnamed(start + window, window, &HashSet::new());
        assert_eq!((network.num_nodes(), network.gossip.read().len()), (3, 1));

        // A node that took a connection stays, and so does one whose host is still resting.
        let connected = later - Duration::from_secs(600);
        network.nodes.write().get_mut(&peer).unwrap().last_connected = Some(connected);
        network.forget_unnamed(later, window, &HashSet::new());
        let nodes = network.nodes();
        assert!(nodes.contains_key(&peer) && nodes.contains_key(&resting));
        assert!(!nodes.contains_key(&named));
        assert!(network.gossip.read().is_empty());
        network.forget_unnamed(connected + window, window, &HashSet::new());
        assert_eq!(network.num_nodes(), 1);
        // One that has taken none for a window goes too, or a crawl of weeks would fill up.
        network.forget_unnamed(later + window, window, &HashSet::new());
        assert_eq!(network.num_nodes(), 0);
    }

    #[test]
    fn known_addresses_are_capped() {
        let network = KnownNetwork::default();
        let source = SocketAddr::from(([192, 0, 2, 1], 8233));
        let addrs: Vec<SocketAddr> = (1..=MAX_KNOWN_NODES as u32 + 5)
            .map(|n| SocketAddr::from((std::net::Ipv4Addr::from(n), 1)))
            .collect();
        network.add_addrs(source, &addrs);
        assert_eq!(network.num_nodes(), MAX_KNOWN_NODES);
        // A refused address leaves no connection behind, and the gossip file is still whole.
        assert_eq!(network.num_connections(), MAX_KNOWN_NODES - 1);
        assert!(!network.gossip_full());

        // One IPv6 /48, and one IPv4 address with many ports, hold a small share each.
        let network = KnownNetwork::default();
        let many = MAX_KNOWN_PER_OPERATOR as u16 + 5;
        let v6 = (0..many).map(|n| ([0x2001, 0xdb8, 0, n, 0, 0, 0, 1], 8233).into());
        let v4 = (0..many).map(|n| ([192, 0, 2, 9], 1 + n).into());
        network.add_addrs(source, &v6.chain(v4).collect::<Vec<_>>());
        assert_eq!(network.num_nodes(), 1 + 2 * MAX_KNOWN_PER_OPERATOR);
    }

    #[test]
    fn only_public_addresses_are_dialed() {
        let public = |addr: &str| is_public(&addr.parse().unwrap());
        for addr in ["8.8.8.8:8233", "100.128.0.1:8233", "[2a01::1]:8233"] {
            assert!(public(addr), "{addr}");
        }
        for addr in [
            "10.0.0.1:8233",
            "127.0.0.1:8233",
            "169.254.169.254:80",
            "100.64.0.1:8233",
            "0.0.0.0:8233",
            "224.0.0.1:8233",
            "[::1]:8233",
            "[fd00::1]:8233",
            "[fe80::1]:8233",
            "[::ffff:10.0.0.1]:8233",
            "8.8.8.8:0",
        ] {
            assert!(!public(addr), "{addr}");
        }
    }

    #[test]
    fn a_polite_crawl_contacts_a_host_once_in_five_minutes_on_any_port() {
        let now = Instant::now();
        let ago = |secs| Some(now - Duration::from_secs(secs));
        let at = |ip: &str, port: u16| SocketAddr::new(ip.parse().unwrap(), port);
        let (a1, a2, b, v6a, v6b) = (
            at("192.0.2.1", 8233),
            at("192.0.2.1", 18233),
            at("192.0.2.2", 8233),
            at("2001:db8::1", 8233),
            at("2001:db8::2", 8233),
        );
        let fresh = KnownNode::default;
        let all = |nodes: &HashMap<SocketAddr, KnownNode>| {
            let mut order: Vec<_> = nodes.keys().map(|a| (Retry::New, *a)).collect();
            order.sort_by_key(|(_, a)| *a);
            due_politely(nodes, &HashMap::new(), &dials(nodes), order, now)
        };

        // Two ports of one host, and two addresses of one IPv6 /64: one dial each.
        let nodes = HashMap::from([
            (a1, fresh()),
            (a2, fresh()),
            (b, fresh()),
            (v6a, fresh()),
            (v6b, fresh()),
        ]);
        assert_eq!(all(&nodes), vec![a1, b, v6a]);

        // A dial in flight on one port holds the host: dial_started stamps it.
        let mut dialling = fresh();
        dialling.dial_started(now - Duration::from_secs(2));
        let nodes = HashMap::from([(a1, dialling), (a2, fresh()), (b, fresh())]);
        assert_eq!(all(&nodes), vec![b]);

        // A node with full slots waits like the rest, and is due again at five minutes.
        let full = |secs| KnownNode {
            connection_attempts: 1,
            last_attempt: ago(secs),
            last_connected: ago(secs),
            ..Default::default()
        };
        assert_eq!(
            all(&HashMap::from([(a1, full(299)), (a2, fresh())])),
            vec![]
        );
        assert_eq!(
            all(&HashMap::from([(a1, full(300)), (a2, fresh())])),
            vec![a1]
        );
    }

    #[test]
    fn retry_test() {
        let now = Instant::now();
        let ago = |secs| Some(now - Duration::from_secs(secs));

        // A new address is due.
        assert_eq!(KnownNode::default().retry(now), Some(Retry::New));

        // A node that sent its Version waits out Zebra's per-IP window.
        let handshaken = KnownNode {
            connection_attempts: 1,
            last_attempt: ago(130),
            last_connected: ago(130),
            protocol_version: Some(ProtocolVersion(170_210)),
            ..Default::default()
        };
        assert_eq!(handshaken.retry(now), None);
        let handshaken = KnownNode {
            last_connected: ago(RECONNECT_INTERVAL.as_secs()),
            ..handshaken
        };
        assert_eq!(handshaken.retry(now), Some(Retry::Answered));
        // A long session waits out the window from its end, not its start.
        let long_session = KnownNode {
            last_connected: ago(RECONNECT_INTERVAL.as_secs() + 60),
            last_disconnected: ago(10),
            ..handshaken.clone()
        };
        assert_eq!(long_session.retry(now), None);
        // It is read again ahead of every other class, so its readings keep coming.
        assert!(Retry::Answered < Retry::SlotsFull);

        // A node that answered before and now fails at the TCP level backs off like any failed address.
        let refusing = KnownNode {
            connection_failures: 1,
            last_attempt: ago(59),
            ..handshaken.clone()
        };
        assert_eq!(refusing.retry(now), None);
        let refusing = KnownNode {
            last_attempt: ago(60),
            ..refusing
        };
        assert_eq!(refusing.retry(now), Some(Retry::Later));

        // A node with full inbound slots is due on every crawl loop.
        let slots_full = KnownNode {
            connection_attempts: 1,
            last_attempt: ago(1),
            last_connected: ago(1),
            ..Default::default()
        };
        assert_eq!(slots_full.retry(now), Some(Retry::SlotsFull));

        // A TCP failure backs off: 1 minute, then doubles up to 32 minutes.
        let failed = |failures, secs| KnownNode {
            connection_attempts: 1,
            connection_failures: failures,
            last_attempt: ago(secs),
            ..Default::default()
        };
        assert_eq!(failed(1, 59).retry(now), None);
        assert_eq!(failed(1, 60).retry(now), Some(Retry::Later));
        assert_eq!(failed(3, 239).retry(now), None);
        assert_eq!(failed(3, 240).retry(now), Some(Retry::Later));
        assert_eq!(failed(u8::MAX, 32 * 60 - 1).retry(now), None);
        assert_eq!(failed(u8::MAX, 32 * 60).retry(now), Some(Retry::Later));
    }

    #[test]
    fn gossip_keeps_the_newest_sighting_of_each_address() {
        let addr = |n: u8| SocketAddr::from(([192, 0, 2, n], 8233));
        let seen = |n, secs| NetworkAddr {
            last_seen: Some(OffsetDateTime::from_unix_timestamp(secs).unwrap()),
            services: 1,
            addr: addr(n),
        };
        let network = KnownNetwork::default();
        network.add_gossip(addr(1), &[seen(7, 100), seen(8, 100)]);
        network.add_gossip(addr(1), &[seen(7, 200), seen(8, 50)]);
        network.add_gossip(addr(2), &[seen(7, 10)]);
        let gossip = network.gossip.read();
        assert_eq!(gossip[&addr(1)][&addr(7)].last_seen, 200);
        assert_eq!(gossip[&addr(1)][&addr(8)].last_seen, 100);
        assert_eq!(gossip[&addr(2)][&addr(7)].last_seen, 10);
    }

    #[test]
    fn gossip_from_one_source_is_capped() {
        let source = SocketAddr::from(([192, 0, 2, 1], 8233));
        let network = KnownNetwork::default();
        let addrs: Vec<NetworkAddr> = (1..=MAX_GOSSIP_PER_SOURCE as u32 + 5)
            .map(|n| NetworkAddr::new(SocketAddr::from((std::net::Ipv4Addr::from(n), 1))))
            .collect();
        network.add_gossip(source, &addrs);
        assert_eq!(network.gossip.read()[&source].len(), MAX_GOSSIP_PER_SOURCE);
    }

    #[test]
    fn gossip_in_total_is_capped_so_many_ports_of_one_host_cannot_fill_memory() {
        let network = KnownNetwork::default();
        let addrs = |from: u32| -> Vec<NetworkAddr> {
            (from..from + 4)
                .map(|n| NetworkAddr::new(SocketAddr::from((std::net::Ipv4Addr::from(n), 1))))
                .collect()
        };
        for port in 1..=5 {
            network.add_gossip_capped(
                SocketAddr::from(([192, 0, 2, 1], port)),
                &addrs(port as u32 * 100),
                10,
            );
        }
        let held: usize = network
            .gossip
            .read()
            .values()
            .map(|known| known.len())
            .sum();
        assert_eq!(held, 10);
        // A newer sighting of an address already held still replaces it at the cap.
        let mut newer = addrs(100);
        newer[0].last_seen = Some(OffsetDateTime::from_unix_timestamp(4_000_000_000).unwrap()); // NetworkAddr::new stamps now
        network.add_gossip_capped(SocketAddr::from(([192, 0, 2, 1], 1)), &newer[..1], 10);
        let source = SocketAddr::from(([192, 0, 2, 1], 1));
        assert_eq!(
            network.gossip.read()[&source][&newer[0].addr].last_seen,
            4_000_000_000
        );
    }

    #[test]
    fn a_replaced_gossip_entry_is_not_counted_as_a_new_one() {
        let network = KnownNetwork::default();
        let source = SocketAddr::from(([192, 0, 2, 1], 8233));
        let at = |n: u32, secs| NetworkAddr {
            last_seen: Some(OffsetDateTime::from_unix_timestamp(secs).unwrap()),
            services: 1,
            addr: SocketAddr::from((std::net::Ipv4Addr::from(n), 1)),
        };
        // Under the cap, replace one address twice with newer sightings.
        for secs in [100, 200, 300] {
            network.add_gossip_capped(source, &[at(1, secs)], 4);
        }
        // Then fill: the cap is 4, so 3 more fit only if the replacements weren't counted.
        network.add_gossip_capped(source, &[at(2, 100), at(3, 100), at(4, 100)], 4);
        assert_eq!(network.gossip.read()[&source].len(), 4);
    }

    #[test]
    fn a_new_dial_clears_the_old_reason_and_a_connect_keeps_a_fresh_one() {
        let mut node = KnownNode {
            connection_failures: 2,
            last_failure: Some("Connection refused".into()),
            ..Default::default()
        };
        node.dial_started(Instant::now());
        assert_eq!(node.last_failure, None);
        // A peer that accepts and closes at once can have its close recorded before the
        // connect call returns. That reason is this attempt's, and stays.
        node.last_failure = Some("closed before Version".into());
        let at = Instant::now();
        node.tcp_connected(at);
        assert_eq!(node.last_failure.as_deref(), Some("closed before Version"));
        assert_eq!(node.connection_failures, 0);
        assert_eq!(node.last_connected, Some(at));
    }

    #[test]
    fn one_host_on_many_ports_cannot_fill_the_gossip_file() {
        let network = KnownNetwork::default();
        let batch = |port: u16| -> Vec<NetworkAddr> {
            (0..MAX_GOSSIP_PER_SOURCE as u32)
                .map(|n| {
                    let ip = std::net::Ipv4Addr::from(u32::from(port) << 16 | n);
                    NetworkAddr::new(SocketAddr::from((ip, 1)))
                })
                .collect()
        };
        for port in 1..=6 {
            network.add_gossip(SocketAddr::from(([192, 0, 2, 1], port)), &batch(port));
        }
        let held: usize = network
            .gossip
            .read()
            .values()
            .map(|known| known.len())
            .sum();
        assert_eq!(held, MAX_GOSSIP_PER_OPERATOR);
        // Another host still has its own room.
        network.add_gossip(SocketAddr::from(([192, 0, 2, 2], 1)), &batch(9)[..10]);
        assert_eq!(
            network.gossip.read()[&SocketAddr::from(([192, 0, 2, 2], 1))].len(),
            10
        );
    }

    #[test]
    fn the_network_says_when_gossip_was_turned_away_at_the_total_cap() {
        let network = KnownNetwork::default();
        let addrs: Vec<NetworkAddr> = (1..=4u32)
            .map(|n| NetworkAddr::new(SocketAddr::from((std::net::Ipv4Addr::from(n), 1))))
            .collect();
        network.add_gossip_capped(SocketAddr::from(([192, 0, 2, 1], 1)), &addrs[..3], 3);
        assert!(!network.gossip_full());
        network.add_gossip_capped(SocketAddr::from(([192, 0, 2, 2], 1)), &addrs[3..], 3);
        assert!(network.gossip_full());
    }

    #[test]
    fn a_version_records_its_count_and_clock_offset() {
        let at = |secs| OffsetDateTime::from_unix_timestamp(secs).unwrap();
        let mut node = KnownNode::default();
        node.saw_version(at(1_000), at(1_300), 10);
        node.saw_version(at(2_000), at(1_990), 11);
        assert_eq!((node.versions, node.clock_offset_s), (2, Some(10)));
    }

    #[test]
    fn every_version_is_kept_as_a_reading_up_to_the_newest_few() {
        let at = |secs: i64| OffsetDateTime::from_unix_timestamp(secs).unwrap();
        let mut node = KnownNode::default();
        node.saw_version(at(1_000), at(1_300), 10);
        node.saw_version(at(2_000), at(1_990), 11);
        let said: Vec<_> = node
            .readings
            .iter()
            .map(|r| (r.at.timestamp(), r.height, r.clock_offset_s))
            .collect();
        assert_eq!(said, [(1_300, 10, -300), (1_990, 11, 10)]);

        for height in 12..12 + READINGS_KEPT as i32 {
            node.saw_version(at(3_000), at(3_000), height);
        }
        assert_eq!(node.readings.len(), READINGS_KEPT);
        assert_eq!(node.readings[0].height, 12);
    }
}
