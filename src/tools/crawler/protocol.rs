use std::{
    collections::HashSet,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc,
    },
    time::{Duration, Instant},
};

use bytes::BytesMut;

use chrono::Utc;
use futures_util::SinkExt;
use parking_lot::Mutex;
use pea2pea::{
    protocols::{Disconnect, Handshake, Reading, Writing},
    Config, Connection, ConnectionSide, Node as Pea2PeaNode, Pea2Pea,
};
use time::OffsetDateTime;
use tokio_util::codec::{Decoder, Framed};
use tracing::*;
use ziggurat_zcash::{
    protocol::{
        message::{constants::NU8_PROTOCOL_VERSION, Message},
        payload::{
            block::{Header, Headers, LocatorHashes},
            inv::InvHash,
            Addr, Hash, ProtocolVersion, VarStr, Version,
        },
    },
    tools::synthetic_node::MessageCodec,
};

use super::network::KnownNetwork;
use crate::{
    heights::{Heights, Reply},
    network::{is_public, may_hold, operator, ConnectionState, KnownNode},
};

pub const NUM_CONN_ATTEMPTS_PERIODIC: usize = 500;
pub const MAX_CONCURRENT_CONNECTIONS: u16 = 1200;
pub const MAIN_LOOP_INTERVAL_SECS: u64 = 20;
pub const MAX_WAIT_FOR_ADDR_SECS: u64 = 3 * 60;
/// How often a held node is asked for addresses, and for its height.
const ASK_ADDRS_INTERVAL: Duration = Duration::from_secs(10 * 60);
const ASK_HEIGHT_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// How long a headers request with no reply stays open, so a late reply is read against the
/// blocks it answers, before the node is asked again.
const HEIGHT_REPLY_WAIT: Duration = Duration::from_secs(15 * 60);
/// A held node with no reading for this long is let go, well inside the 2.5 hour snapshot window.
const HELD_SILENCE: Duration = Duration::from_secs(30 * 60);
/// A reply this soon after the Version is about the same block, most of the time.
const VOTE_WINDOW: Duration = Duration::from_secs(5);
/// The longest message read, in bytes. A full headers reply is 238 KB, and no other message the
/// crawler uses is longer.
const MAX_MESSAGE_LEN: usize = 256 * 1024;
/// A message over this needs an open headers request. Addr, the longest other one, is 30 KB.
const SMALL_MESSAGE_LEN: usize = 64 * 1024;
/// The characters kept of a node's user agent, which the node can make as long as a message.
const MAX_USER_AGENT_CHARS: usize = 256;
/// The protocol's limit on the addresses in one Addr message.
const MAX_ADDRS_PER_MESSAGE: usize = 1_000;

/// Represents the crawler together with network metrics it has collected.
#[derive(Clone)]
pub struct Crawler {
    node: Pea2PeaNode,
    pub known_network: Arc<KnownNetwork>,
    pub start_time: Instant,
    /// The user agent the crawler sends in its Version message.
    user_agent: String,
    /// Keep the connection to a node that let us in, for as long as it does.
    pub hold: bool,
    heights: Arc<Mutex<Heights>>,
}

impl Pea2Pea for Crawler {
    fn node(&self) -> &Pea2PeaNode {
        &self.node
    }
}

impl Crawler {
    /// Creates a new instance of the `Crawler` without starting it.
    pub async fn new(user_agent: String) -> Self {
        let config = Config {
            name: Some("crawler".into()),
            listener_ip: None,
            max_connections: MAX_CONCURRENT_CONNECTIONS,
            ..Default::default()
        };

        Self {
            node: Pea2PeaNode::new(config),
            known_network: Default::default(),
            start_time: Instant::now(),
            user_agent,
            hold: false,
            heights: Default::default(),
        }
    }

    /// Asks each held node for its height, and now and then for addresses. Zebra renews its
    /// address answer every ten minutes.
    pub async fn read_held_nodes(&self) {
        let now = Instant::now();
        let due = |last: Option<Instant>, every| {
            last.is_none_or(|at| now.saturating_duration_since(at) >= every)
        };
        let mut requests = Vec::new();
        let mut silent = Vec::new();
        {
            let mut heights = self.heights.lock();
            let mut nodes = self.known_network.nodes.write();
            let held = |addr: &SocketAddr| self.node().is_connected(*addr);
            let operators: HashSet<_> = nodes
                .iter()
                .filter(|(addr, node)| node.is_held() && held(addr))
                .map(|(addr, _)| operator(addr))
                .collect();
            heights.keep(|operator| operators.contains(operator));
            let locator = heights.locator();
            let heights = &*heights;
            for (addr, node) in nodes.iter_mut() {
                if !node.is_held() || !held(addr) {
                    continue;
                }
                if is_silent(node, now) {
                    silent.push(*addr);
                    continue;
                }
                // Still connected, so not forgotten, even while no height comes.
                node.last_connected = Some(now);
                if due(node.asked_at.max(node.last_version), ASK_ADDRS_INTERVAL) {
                    node.asked_at = Some(now);
                    requests.push((*addr, Message::GetAddr));
                }
                if !locator.is_empty() && height_due(node, now) {
                    requests.extend(ask_height(*addr, node, heights, now, false));
                }
            }
        }
        // Queued, not awaited: a node that stops reading must not stall the crawl.
        for (addr, message) in requests {
            let _ = self.unicast(addr, message);
        }
        for addr in silent {
            self.node().disconnect(addr).await;
        }
    }

    /// Takes the node lock alone, so call it without the heights lock.
    fn is_held(&self, addr: SocketAddr) -> bool {
        let nodes = self.known_network.nodes.read();
        nodes.get(&addr).is_some_and(KnownNode::is_held)
    }

    /// The held zcashd nodes still connected. zcashd answers one getaddr a connection, while Zebra
    /// and Zakura renew theirs.
    pub fn held_once_named(&self) -> HashSet<SocketAddr> {
        let nodes = self.known_network.nodes.read();
        let held = nodes.iter().filter(|(addr, node)| {
            node.is_held() && !node.shapes_heights() && self.node().is_connected(**addr)
        });
        held.map(|(addr, _)| *addr).collect()
    }

    /// As `is_held`, and the node's blocks count toward ours.
    fn shapes_heights(&self, addr: SocketAddr) -> bool {
        let nodes = self.known_network.nodes.read();
        nodes
            .get(&addr)
            .is_some_and(|node| node.is_held() && node.shapes_heights())
    }

    /// Takes a held node's reply to a headers request as its height. Returns false for a node
    /// behind by more than a reply: only a new Version says where.
    fn read_height(&self, source: SocketAddr, headers: &[Header]) -> bool {
        let mut heights = self.heights.lock();
        let mut nodes = self.known_network.nodes.write();
        let Some(node) = nodes.get_mut(&source).filter(|node| node.is_held()) else {
            return true;
        };
        let Some((at, locator, _)) = node
            .asked_height
            .as_ref()
            .filter(|(.., generation)| *generation == heights.generation)
            .filter(|_| !node.height_answered)
        else {
            return true;
        };
        let counts = node.shapes_heights();
        let reply = heights.read(operator(&source), headers, locator, counts);
        // Its Version is seconds old, so both numbers are for the same block.
        let first = std::mem::take(&mut node.height_is_fresh) && at.elapsed() < VOTE_WINDOW;
        node.height_answered = true;
        node.big_reply.store(false, Relaxed);
        let height = match reply {
            Reply::Tip(number) => {
                if let Some(said) = node.start_height.filter(|_| first && counts) {
                    heights.vote(operator(&source), said, number);
                }
                heights.height(number)
            }
            Reply::Behind => return false,
            Reply::Unclear => None,
        };
        if let Some(height) = height {
            node.saw_height(height, Utc::now());
        }
        true
    }

    /// Attempts to connect the crawler to the given address.
    pub async fn connect(&self, addr: SocketAddr) -> io::Result<()> {
        let timestamp = Instant::now();
        self.known_network.dials.write().insert(addr, timestamp);
        if let Some(known_node) = self.known_network.nodes.write().get_mut(&addr) {
            known_node.dial_started(timestamp);
        }
        // A line per dial, so a run at debug level can be checked against the five-minute rule.
        debug!(parent: self.node().span(), "dial {}", addr);

        let result = self.node.connect(addr).await;

        if let Some(ref mut known_node) = self.known_network.nodes.write().get_mut(&addr) {
            known_node.connection_attempts += 1;
            known_node.last_attempt = Some(timestamp);
            match &result {
                Ok(_) => {
                    known_node.tcp_connected(Instant::now());
                    known_node.handshake_time = Some(timestamp.elapsed());
                    // The peer may have closed the connection already.
                    if self.node().is_connected(addr) {
                        known_node.state = ConnectionState::Connected;
                    }
                }
                Err(e) => {
                    trace!(parent: self.node().span(), "failed to connect to {}", addr);
                    // The host rests from here, since a dial can take over a minute to fail.
                    known_node.last_disconnected = Some(Instant::now());
                    known_node.connection_failures =
                        known_node.connection_failures.saturating_add(1);
                    known_node.last_failure = Some(match e.kind() {
                        io::ErrorKind::PermissionDenied => "crawler at its connection limit".into(),
                        _ => e.to_string(),
                    });
                }
            }
        }

        result
    }

    /// Checks to see if crawler should connect to the given address.
    pub fn should_connect(&self, addr: SocketAddr) -> bool {
        if self.known_network.nodes.read().contains_key(&addr) {
            // Ensure that crawler is not exceeding the MAX_CONCURRENT_CONNECTIONS.
            if self.node().num_connected() + self.node().num_connecting()
                >= MAX_CONCURRENT_CONNECTIONS.into()
            {
                return false;
            }

            // Ensure that there are no active connections with the given addr.
            if self.node().is_connected(addr) || self.node().is_connecting(addr) {
                return false;
            }

            true
        } else {
            panic!("Logic bug! The crawler should only attempt to connect to known addresses.");
        }
    }
}

/// Reads messages up to `SMALL_MESSAGE_LEN`, and one up to `MAX_MESSAGE_LEN` per open headers
/// request. With the queue per peer, that keeps the worst case near the 1.2 GB the service allows.
pub struct ReadCodec {
    inner: MessageCodec,
    big_reply: Arc<AtomicBool>,
    /// The message being read was let past the small limit.
    in_big: bool,
}

impl Decoder for ReadCodec {
    type Item = Message;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> io::Result<Option<Message>> {
        // The length follows the 4 byte magic and the 12 byte command.
        if let Some(len) = src.get(16..20) {
            let len = u32::from_le_bytes(len.try_into().expect("four bytes")) as usize;
            if len > SMALL_MESSAGE_LEN && !self.in_big {
                if !self.big_reply.swap(false, Relaxed) {
                    let refused = "a message over 64 KB with no headers request open";
                    return Err(io::Error::new(io::ErrorKind::InvalidData, refused));
                }
                self.in_big = true;
            }
        }
        let message = self.inner.decode(src)?;
        if message.is_some() {
            self.in_big = false;
        }
        Ok(message)
    }
}

/// Whether a held node has given no reading for `HELD_SILENCE`. It is let go, so a new Version
/// says where it is and keeps it in the snapshots.
fn is_silent(node: &KnownNode, now: Instant) -> bool {
    let read_at = node.last_height.max(node.last_version);
    read_at.is_none_or(|at| now.saturating_duration_since(at) >= HELD_SILENCE)
}

/// Whether a held node is due a headers request at `now`.
fn height_due(node: &KnownNode, now: Instant) -> bool {
    let Some((at, ..)) = &node.asked_height else {
        return true;
    };
    let every = if node.height_answered {
        ASK_HEIGHT_INTERVAL
    } else {
        HEIGHT_REPLY_WAIT
    };
    now.saturating_duration_since(*at) >= every
}

/// The headers request for a node, or `None` while there is no block to ask with. Zebra drops a
/// peer that asks with a version other than the negotiated one. `after_version` marks the request
/// sent right after the node's Version, whose reply can vote on the offset.
fn ask_height(
    addr: SocketAddr,
    node: &mut KnownNode,
    heights: &Heights,
    now: Instant,
    after_version: bool,
) -> Option<(SocketAddr, Message)> {
    let theirs = node.protocol_version?.0;
    let locator = heights.locator();
    if locator.is_empty() {
        return None;
    }
    let hashes = locator.iter().map(|(_, hash)| *hash).collect();
    node.asked_height = Some((now, locator, heights.generation));
    node.height_answered = false;
    node.big_reply.store(true, Relaxed);
    node.height_is_fresh = after_version;
    let request = LocatorHashes {
        version: ProtocolVersion(theirs.min(NU8_PROTOCOL_VERSION)),
        ..LocatorHashes::new(hashes, Hash::zeroed())
    };
    Some((addr, Message::GetHeaders(request)))
}

#[async_trait::async_trait]
impl Handshake for Crawler {
    // Set handshake timeout (must be generous for international nodes and Zebra's delayed Version)
    const TIMEOUT_MS: u64 = 10_000;

    async fn perform_handshake(&self, mut conn: Connection) -> io::Result<Connection> {
        let conn_addr = conn.addr();
        let own_listening_addr: SocketAddr = ([127, 0, 0, 1], 0).into();
        let mut framed_stream = Framed::new(self.borrow_stream(&mut conn), MessageCodec::default());

        let mut own_version =
            Version::new(conn_addr, own_listening_addr).with_version(NU8_PROTOCOL_VERSION);
        own_version.user_agent = VarStr(self.user_agent.clone());
        // The crawler serves no blocks, and says so. Zebra then asks other peers for them.
        if self.hold {
            own_version.services = 0;
            own_version.addr_from.services = 0;
        }
        framed_stream.send(Message::Version(own_version)).await?;

        // Here should be waiting for remote version message but as some nodes don't send it
        // quickly enough we will wait for it in the process_message function.
        // @see process_message function for more details.

        Ok(conn)
    }
}

#[async_trait::async_trait]
impl Reading for Crawler {
    // Bounds what one peer can have waiting. A message past it is dropped, and the connection kept,
    // so it leaves room for the burst after a Version.
    const MESSAGE_QUEUE_DEPTH: usize = 8;

    type Message = Message;
    type Codec = ReadCodec;

    fn codec(&self, addr: SocketAddr, _side: ConnectionSide) -> Self::Codec {
        let nodes = self.known_network.nodes.read();
        ReadCodec {
            inner: MessageCodec::with_max_message_len(MAX_MESSAGE_LEN),
            big_reply: nodes
                .get(&addr)
                .map(|node| node.big_reply.clone())
                .unwrap_or_default(),
            in_big: false,
        }
    }

    async fn process_message(&self, source: SocketAddr, message: Self::Message) -> io::Result<()> {
        match message {
            Message::Addr(addr) => {
                let len = addr.addrs.len();
                info!(parent: self.node().span(), "got {} address(es) from {}", len, source);

                // An honest node keeps to the limit. One that breaks it adds nothing.
                if len <= MAX_ADDRS_PER_MESSAGE {
                    let public: Vec<_> = addr
                        .iter()
                        .filter(|addr| is_public(&addr.addr))
                        .cloned()
                        .collect();
                    // Gossip first: an address nobody names is forgotten.
                    let kept = self.known_network.add_gossip(source, &public);
                    self.known_network.add_addrs(source, &kept);
                }

                // Disconnect after getting more than 1 addresses or if the received address is
                // not the same as the source address.
                // In theory, zero length addr response has no sense but it's not
                // forbidden by the standard so we should handle it. (that's why there is len == 1
                // condition preventing address comparision to source when len would be 0).
                let held = self.hold && self.is_held(source);
                if !held && (len > 1 || (len == 1 && addr.addrs[0].addr != source)) {
                    self.node().disconnect(source).await;
                    self.known_network
                        .set_node_state(source, ConnectionState::Disconnected);
                }
            }
            Message::Ping(nonce) => {
                let _ = self.unicast(source, Message::Pong(nonce))?.await;
            }
            Message::GetAddr => {
                let _ = self.unicast(source, Message::Addr(Addr::empty()))?.await;
            }
            Message::Headers(headers) if self.hold => {
                if !self.read_height(source, &headers.headers) {
                    self.node().disconnect(source).await;
                }
            }
            // A node announces a new block alone in its message.
            Message::Inv(inv) if self.hold => {
                if let [InvHash::Block(hash)] = inv.inventory[..] {
                    if self.shapes_heights(source) {
                        self.heights.lock().shown(operator(&source), hash);
                    }
                }
            }
            Message::GetHeaders(_) => {
                let _ = self
                    .unicast(source, Message::Headers(Headers::empty()))?
                    .await;
            }
            Message::GetData(inv) => {
                let _ = self.unicast(source, Message::NotFound(inv.clone()))?.await;
            }
            Message::Version(ver) => {
                // Update source node with information from version.
                {
                    let mut nodes = self.known_network.nodes.write();
                    if let Some(known_node) = nodes.get_mut(&source) {
                        known_node.saw_version(
                            ver.timestamp,
                            OffsetDateTime::now_utc(),
                            ver.start_height,
                        );
                        known_node.protocol_version = Some(ver.version);
                        let user_agent = ver.user_agent.0.chars().take(MAX_USER_AGENT_CHARS);
                        known_node.user_agent = Some(VarStr(user_agent.collect()));
                        known_node.services = Some(ver.services);
                        known_node.start_height = Some(ver.start_height);
                        known_node.relay = Some(ver.relay);
                        known_node.last_failure = None;
                        let now = Utc::now();
                        known_node.first_seen.get_or_insert(now);
                        known_node.last_seen = Some(now);
                    }
                    let held = self.hold && may_hold(&nodes, &source);
                    if let Some(known_node) = nodes.get_mut(&source) {
                        known_node.held = held;
                    }
                }

                let _ = self.unicast(source, Message::Verack)?.await;

                // Send GetAddr as soon as we get version message from the peer.
                // In fact, this part should be done during the handshake but it would increase
                // handshake time and there are some nodes that do not send version message
                // quickly (we know that zebra can delay sending version message for over 30 seconds).
                // Sending GetAddr before receiving the version results in dropping this message by
                // the remote peer, so we're stuck waiting for a reply that will never come that's why we
                // need to wait for the remote version message response.
                // Extra background: Sending GetAddr message was moved to this place,
                // and it's not sent anymore directly from the main module.
                let _ = self.unicast(source, Message::GetAddr)?.await;

                if self.hold {
                    let request = {
                        let heights = self.heights.lock();
                        let mut nodes = self.known_network.nodes.write();
                        nodes
                            .get_mut(&source)
                            .filter(|node| node.is_held())
                            .and_then(|node| {
                                ask_height(source, node, &heights, Instant::now(), true)
                            })
                    };
                    if let Some((_, message)) = request {
                        let _ = self.unicast(source, message)?.await;
                    }
                }
            }
            _ => {}
        }

        Ok(())
    }
}

impl Writing for Crawler {
    type Message = Message;
    type Codec = MessageCodec;

    fn codec(&self, _addr: SocketAddr, _side: ConnectionSide) -> Self::Codec {
        Default::default()
    }
}

#[async_trait::async_trait]
impl Disconnect for Crawler {
    /// Records peers that close the connection before they send their Version message.
    async fn handle_disconnect(&self, addr: SocketAddr) {
        if let Some(known_node) = self.known_network.nodes.write().get_mut(&addr) {
            if let Some(at) = known_node
                .last_version
                .filter(|_| known_node.answered_dial())
            {
                debug!(parent: self.node().span(), "session {} lasted {}s", addr, at.elapsed().as_secs());
            }
            if !known_node.answered_dial() {
                known_node.last_failure = Some("closed before Version".into());
            }
            known_node.state = ConnectionState::Disconnected;
            known_node.last_disconnected = Some(Instant::now());
            known_node.held = false;
            known_node.big_reply.store(false, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use ziggurat_zcash::protocol::payload::{addr::NetworkAddr, block::Block};

    use tokio_util::codec::{Decoder, Encoder};

    use super::*;

    #[tokio::test]
    async fn a_full_addr_message_is_read_and_a_longer_one_is_refused() {
        let crawler = Crawler::new("/test/".into()).await;
        let addr: SocketAddr = ([192, 0, 2, 1], 8233).into();
        let read = |addrs: usize| {
            let message = Message::Addr(Addr::new(vec![NetworkAddr::new(addr); addrs]));
            let mut bytes = bytes::BytesMut::new();
            MessageCodec::default().encode(message, &mut bytes).unwrap();
            Reading::codec(&crawler, addr, ConnectionSide::Initiator).decode(&mut bytes)
        };
        assert!(read(MAX_ADDRS_PER_MESSAGE).unwrap().is_some());
        assert!(read(9 * MAX_ADDRS_PER_MESSAGE).is_err());
    }

    #[tokio::test]
    async fn a_large_message_passes_only_once_per_open_headers_request() {
        let crawler = Crawler::new("/test/".into()).await;
        let addr: SocketAddr = ([192, 0, 2, 1], 8233).into();
        crawler.known_network.add_addrs(addr, &[addr]);
        // 3,000 addresses are about 90 KB: over the small limit, under the large one.
        let large = || {
            let message = Message::Addr(Addr::new(vec![NetworkAddr::new(addr); 3_000]));
            let mut bytes = bytes::BytesMut::new();
            MessageCodec::default().encode(message, &mut bytes).unwrap();
            bytes
        };
        let mut codec = Reading::codec(&crawler, addr, ConnectionSide::Initiator);
        assert!(codec.decode(&mut large()).is_err());

        crawler.known_network.nodes.read()[&addr]
            .big_reply
            .store(true, Relaxed);
        // Half a message first, as a socket can give it.
        let mut bytes = large();
        let rest = bytes.split_off(bytes.len() / 2);
        assert!(codec.decode(&mut bytes).unwrap().is_none());
        bytes.unsplit(rest);
        assert!(codec.decode(&mut bytes).unwrap().is_some());
        assert!(codec.decode(&mut large()).is_err());
    }

    #[tokio::test]
    async fn a_failed_dial_rests_its_host_from_when_it_ended() {
        // A port that was free a moment ago, so the dial is refused.
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let crawler = Crawler::new("/test/".into()).await;
        let nodes = &crawler.known_network.nodes;
        nodes.write().insert(addr, Default::default());
        assert!(crawler.connect(addr).await.is_err());
        let node = nodes.read()[&addr].clone();
        assert!(node.last_disconnected > node.last_attempt);
    }

    #[tokio::test]
    async fn version_and_addr_messages_reach_the_export() {
        let source: SocketAddr = ([192, 0, 2, 1], 8233).into();
        let other: SocketAddr = ([192, 0, 2, 2], 8233).into();
        let crawler = Crawler::new("/test/".into()).await;
        crawler
            .known_network
            .nodes
            .write()
            .insert(source, Default::default());

        // The reply fails, because the connection is absent.
        let mut version = Version::new(source, other);
        version.user_agent = VarStr("é".repeat(60_000));
        let _ = crawler
            .process_message(source, Message::Version(version))
            .await;
        let addr = Addr::new(vec![NetworkAddr::new(other)]);
        let _ = crawler.process_message(source, Message::Addr(addr)).await;
        // A message over the limit, and a private address, add nothing.
        let many = (1..=MAX_ADDRS_PER_MESSAGE as u32 + 1)
            .map(|n| NetworkAddr::new((std::net::Ipv4Addr::from(0x0800_0000 + n), 8233).into()))
            .collect();
        let private = vec![NetworkAddr::new(([10, 0, 0, 1], 8233).into())];
        for addrs in [many, private] {
            let _ = crawler
                .process_message(source, Message::Addr(Addr::new(addrs)))
                .await;
        }
        assert_eq!(crawler.known_network.num_nodes(), 2);

        let node = crawler.known_network.nodes()[&source].clone();
        assert_eq!(node.versions, 1);
        assert_eq!(node.user_agent.unwrap().0.len(), 2 * MAX_USER_AGENT_CHARS);
        assert!(node.clock_offset_s.unwrap().abs() <= 1);
        assert!(crawler.known_network.gossip.read()[&source].contains_key(&other));
    }

    #[test]
    fn only_the_request_right_after_a_version_can_vote() {
        let addr: SocketAddr = "1.2.3.4:8233".parse().unwrap();
        let mut heights = Heights::default();
        let mut node = KnownNode {
            protocol_version: Some(ProtocolVersion(NU8_PROTOCOL_VERSION)),
            ..Default::default()
        };
        assert!(ask_height(addr, &mut node, &heights, Instant::now(), true).is_none());
        assert!(!node.height_is_fresh);

        let block = Block::testnet_1().header.double_sha256().unwrap();
        for operator in 0..3 {
            heights.shown([operator; 16], block);
        }
        assert!(ask_height(addr, &mut node, &heights, Instant::now(), true).is_some());
        assert!(node.height_is_fresh);
        // No reply came, and the next request is minutes after the Version.
        assert!(ask_height(addr, &mut node, &heights, Instant::now(), false).is_some());
        assert!(!node.height_is_fresh);
    }

    #[test]
    fn a_request_with_no_reply_stays_open_until_the_wait_is_over() {
        let mut heights = Heights::default();
        let block = Block::testnet_1().header.double_sha256().unwrap();
        for operator in 0..3 {
            heights.shown([operator; 16], block);
        }
        let mut node = KnownNode {
            protocol_version: Some(ProtocolVersion(NU8_PROTOCOL_VERSION)),
            ..Default::default()
        };
        let start = Instant::now();
        assert!(height_due(&node, start));
        ask_height(
            "1.2.3.4:8233".parse().unwrap(),
            &mut node,
            &heights,
            start,
            false,
        );
        assert!(!height_due(&node, start + ASK_HEIGHT_INTERVAL));
        assert!(height_due(&node, start + HEIGHT_REPLY_WAIT));
        node.height_answered = true;
        assert!(height_due(&node, start + ASK_HEIGHT_INTERVAL));
    }

    #[test]
    fn a_held_node_with_no_reading_is_let_go() {
        let start = Instant::now();
        let mut node = KnownNode {
            last_version: Some(start),
            ..Default::default()
        };
        assert!(!is_silent(
            &node,
            start + HELD_SILENCE - Duration::from_secs(1)
        ));
        assert!(is_silent(&node, start + HELD_SILENCE));
        // A reading later on keeps it.
        node.last_height = Some(start + HELD_SILENCE);
        assert!(!is_silent(
            &node,
            start + HELD_SILENCE + Duration::from_secs(60)
        ));
    }
}
