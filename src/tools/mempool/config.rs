//! The listener's TOML config. Every field has a default, so an empty file works.

use std::{net::SocketAddr, path::PathBuf};

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub listener: ListenerConfig,
    pub lookup: LookupConfig,
    pub wire: WireConfig,
    pub rules: RulesConfig,
    pub zero_indexer: ZeroIndexerConfig,
}

impl Config {
    pub fn load(path: &std::path::Path) -> Result<Self, Box<dyn std::error::Error>> {
        let text = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&text)?)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ListenerConfig {
    /// The newest `census-*.ndjson.gz` in this directory supplies the peers.
    pub census_dir: PathBuf,
    /// Peers to use instead of the census, as `ip:port`.
    pub peers: Vec<SocketAddr>,
    /// Peers dialed on top of the others and never replaced, as `ip:port`.
    pub fixed_peers: Vec<SocketAddr>,
    /// How often to ask each fixed peer for its mempool.
    pub fixed_poll_secs: u64,
    /// How many peers to keep connected.
    pub target_peers: usize,
    pub data_dir: PathBuf,
    pub user_agent: String,
    pub metrics_addr: Option<SocketAddr>,
    pub mempool_poll_secs: u64,
    /// How often to ask each peer for headers. It needs `[lookup] servers`.
    pub headers_poll_secs: u64,
    pub getdata_timeout_secs: u64,
    /// A tx missing from every snapshot and inv for this long gets a `gone` event.
    pub gone_after_secs: u64,
    /// Zebra drops a new connection from an IP it saw recently, so wait this long.
    pub reconnect_secs: u64,
    /// Replace a peer after this many failed connects in a row.
    pub max_failures: u32,
}

impl Default for ListenerConfig {
    fn default() -> Self {
        Self {
            census_dir: "data/census".into(),
            peers: Vec::new(),
            fixed_peers: Vec::new(),
            fixed_poll_secs: 2,
            target_peers: 50,
            data_dir: "data/mempool".into(),
            user_agent: "/zero-mempool:0.1.0/".into(),
            metrics_addr: None,
            mempool_poll_secs: 60,
            headers_poll_secs: 30,
            getdata_timeout_secs: 30,
            gone_after_secs: 600,
            reconnect_secs: 120,
            max_failures: 1,
        }
    }
}

/// Fees for txs with transparent inputs, from the spent outputs' parent txs on lightwalletd.
/// The same servers give the chain tip.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LookupConfig {
    /// lightwalletd gRPC URLs, used in turn. Empty turns lookups off.
    pub servers: Vec<String>,
    /// Calls per second, over all servers.
    pub per_sec: f64,
    /// A tx whose parents take longer than this gets `fee_source: unknown`.
    pub timeout_secs: u64,
    /// Txs that wait for lookups at once. More get `fee_source: unknown` at once.
    pub max_pending: usize,
}

impl Default for LookupConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            per_sec: 10.0,
            timeout_secs: 120,
            max_pending: 20,
        }
    }
}

/// The wire log: every frame in and out, as hourly zstd NDJSON.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WireConfig {
    /// No dir turns the wire log off.
    pub dir: Option<PathBuf>,
    pub zstd_level: i32,
}

impl Default for WireConfig {
    fn default() -> Self {
        Self {
            dir: None,
            zstd_level: 9,
        }
    }
}

/// The two-week count of zero-indexer migrations (`--zero-indexer-count`).
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ZeroIndexerConfig {
    /// The Zebra beside the hub's indexer. Also list it in `[listener] fixed_peers`.
    pub hub_peer: Option<SocketAddr>,
    /// A tx counts if the hub peer announced it at most this long after a flush block.
    pub window_secs: i64,
    /// Or at most this long before it, for announcement order.
    pub early_secs: i64,
    /// The hub flushes when the chain reaches a multiple of this height.
    pub flush_interval: u32,
}

impl Default for ZeroIndexerConfig {
    fn default() -> Self {
        Self {
            hub_peer: None,
            window_secs: 45,
            early_secs: 5,
            flush_interval: 60,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RulesConfig {
    /// Each alert shape fires at most once per cooldown.
    pub cooldown_secs: u64,
    pub burst: BurstConfig,
    pub under_floor: UnderFloorConfig,
    pub large_tx: LargeTxConfig,
}

impl Default for RulesConfig {
    fn default() -> Self {
        Self {
            cooldown_secs: 3600,
            burst: Default::default(),
            under_floor: Default::default(),
            large_tx: Default::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BurstConfig {
    /// The fewest txs of one shape inside the window that can fire.
    pub count: usize,
    pub window_secs: u64,
    /// Fire only above this many times the shape's usual count per window.
    pub factor: f64,
    /// Fire only on a count this unlikely at the usual rate (Poisson tail).
    pub max_chance: f64,
    /// The usual count comes from this span before the window. No burst fires until the
    /// listener has run this long.
    pub baseline_secs: u64,
    /// Sizes inside the same bucket count as the same shape.
    pub size_bucket_bytes: usize,
}

impl Default for BurstConfig {
    fn default() -> Self {
        Self {
            count: 5,
            window_secs: 600,
            factor: 3.0,
            max_chance: 1e-4,
            baseline_secs: 3600,
            size_bucket_bytes: 1000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UnderFloorConfig {
    pub count: usize,
    pub window_secs: u64,
    /// The fee floor per ZIP 317 logical action.
    pub zats_per_action: u64,
}

impl Default for UnderFloorConfig {
    fn default() -> Self {
        Self {
            count: 3,
            window_secs: 600,
            zats_per_action: 1000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LargeTxConfig {
    pub bytes: usize,
}

impl Default for LargeTxConfig {
    fn default() -> Self {
        Self { bytes: 100_000 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_config_uses_defaults() {
        let config: Config = toml::from_str("").unwrap();
        assert_eq!(config.listener.target_peers, 50);
        assert_eq!(config.rules.burst.count, 5);
    }

    #[test]
    fn example_config_parses() {
        let text = include_str!("../../../deploy/mempool/mempool.toml");
        let config: Config = toml::from_str(text).unwrap();
        assert!(config.listener.metrics_addr.is_some());
        assert!(!config.lookup.servers.is_empty());
        assert!(config.wire.dir.is_some());
    }
}
