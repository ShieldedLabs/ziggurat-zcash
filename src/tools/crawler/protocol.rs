use std::{io, net::SocketAddr, sync::Arc, time::Instant};

use chrono::Utc;
use futures_util::SinkExt;
use pea2pea::{
    protocols::{Disconnect, Handshake, Reading, Writing},
    Config, Connection, ConnectionSide, Node as Pea2PeaNode, Pea2Pea,
};
use time::OffsetDateTime;
use tokio_util::codec::Framed;
use tracing::*;
use ziggurat_zcash::{
    protocol::{
        message::{constants::NU8_PROTOCOL_VERSION, Message},
        payload::{block::Headers, Addr, VarStr, Version},
    },
    tools::synthetic_node::MessageCodec,
};

use super::network::KnownNetwork;
use crate::network::{is_public, ConnectionState};

pub const NUM_CONN_ATTEMPTS_PERIODIC: usize = 500;
pub const MAX_CONCURRENT_CONNECTIONS: u16 = 1200;
pub const MAIN_LOOP_INTERVAL_SECS: u64 = 20;
pub const MAX_WAIT_FOR_ADDR_SECS: u64 = 3 * 60;
/// How long a held node rests between two requests for addresses.
const ASK_AGAIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10 * 60);
/// The longest message read, in bytes. A full Addr message is 30 KB, and no other message the
/// crawler uses is longer.
const MAX_MESSAGE_LEN: usize = 64 * 1024;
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
        }
    }

    /// Asks every held node for addresses again. Zebra renews its answer every ten minutes.
    pub async fn ask_held_nodes(&self) {
        let now = Instant::now();
        let due: Vec<_> = {
            let mut nodes = self.known_network.nodes.write();
            nodes
                .iter_mut()
                .filter(|(addr, node)| {
                    node.answered_dial()
                        && self.node().is_connected(**addr)
                        && node.asked_at.max(node.last_version).is_none_or(|at| {
                            now.saturating_duration_since(at) >= ASK_AGAIN_INTERVAL
                        })
                })
                .map(|(addr, node)| {
                    node.asked_at = Some(now);
                    *addr
                })
                .collect()
        };
        for addr in due {
            if let Ok(sent) = self.unicast(addr, Message::GetAddr) {
                let _ = sent.await;
            }
        }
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
        own_version.services = 0;
        own_version.addr_from.services = 0;
        framed_stream.send(Message::Version(own_version)).await?;

        // Here should be waiting for remote version message but as some nodes don't send it
        // quickly enough we will wait for it in the process_message function.
        // @see process_message function for more details.

        Ok(conn)
    }
}

#[async_trait::async_trait]
impl Reading for Crawler {
    // Bounds what one peer can have waiting.
    const MESSAGE_QUEUE_DEPTH: usize = 16;

    type Message = Message;
    type Codec = MessageCodec;

    fn codec(&self, _addr: SocketAddr, _side: ConnectionSide) -> Self::Codec {
        MessageCodec::with_max_message_len(MAX_MESSAGE_LEN)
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
                if !self.hold && (len > 1 || (len == 1 && addr.addrs[0].addr != source)) {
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
                if let Some(known_node) = self.known_network.nodes.write().get_mut(&source) {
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
            if let Some(at) = known_node.last_version.filter(|_| known_node.answered_dial()) {
                debug!(parent: self.node().span(), "session {} lasted {}s", addr, at.elapsed().as_secs());
            }
            if !known_node.answered_dial() {
                known_node.last_failure = Some("closed before Version".into());
            }
            known_node.state = ConnectionState::Disconnected;
            known_node.last_disconnected = Some(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use ziggurat_zcash::protocol::payload::addr::NetworkAddr;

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
        assert!(read(3 * MAX_ADDRS_PER_MESSAGE).is_err());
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
}
