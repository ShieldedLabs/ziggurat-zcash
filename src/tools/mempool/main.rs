//! Listens to Zcash mempool gossip from many peers, logs it, and exports metrics.
//! Grafana alerts on the metrics.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::File,
    io::{self, BufRead, BufReader},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDate, Utc};
use clap::Parser;
use metrics_exporter_prometheus::Matcher;
use metrics_util::MetricKindMask;
use pea2pea::Pea2Pea;
use serde_json::{json, Value};
use tokio::{
    signal::unix::{signal, SignalKind},
    sync::mpsc,
    time::MissedTickBehavior,
};
use tracing::{debug, error, info};
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use ziggurat_zcash::protocol::{
    message::{constants::NU8_PROTOCOL_VERSION, Message},
    payload::{
        block::{Headers, LocatorHashes},
        inv::{Inv, InvHash},
        Hash, ProtocolVersion, Tx,
    },
};

use crate::{
    chain::{Chain, Height, Locator, Tips},
    config::{Config, ListenerConfig},
    events::{display_hex, event_line, EventLog, SeenToday, TxIds, TxSummary},
    fetch::Fetches,
    lookup::{FeeSource, Lookup},
    node::{Listener, NodeEvent},
    peers::PeerSet,
    rules::{Alert, Rules, RULES},
};

mod chain;
mod config;
mod count;
mod events;
mod fetch;
mod lookup;
mod node;
mod peers;
mod rules;
mod wire;

const TICK: Duration = Duration::from_secs(5);
/// Zebra answers `mempool` at once, so a later inv is gossip.
const SNAPSHOT_REPLY: Duration = Duration::from_secs(10);
const DEPTH_INTERVAL: Duration = Duration::from_secs(60);
const ALIVE_INTERVAL: Duration = Duration::from_secs(3600);
/// A tx that returns this soon after `gone` is the same tx, not a new one.
const GONE_MEMORY: Duration = Duration::from_secs(3600);
const GAUGE_IDLE: Duration = Duration::from_secs(300);
/// Characters of a peer's user agent we keep. Real ones are under 40.
const USER_AGENT_KEPT: usize = 128;
/// Confirmed blocks remembered, so each counts once, even after its first announcer drops.
const CONFIRMED_KEPT: usize = 200;
/// A second host confirms a block only this long after the first named it. A peer's own list
/// holds hours of blocks, longer than the confirmed memory, so an old block named again by one
/// peer would otherwise count as new and hide a stall.
const CONFIRM_WINDOW: Duration = Duration::from_secs(600);
/// Ask for headers with blocks this fresh. Past 160 blocks, an hour, every reply is full.
const CHAIN_FRESH: Duration = Duration::from_secs(1800);
/// The slowest real headers reply took 7.2 s.
const HEADERS_REPLY: Duration = Duration::from_secs(10);
/// A peer's last height or ceiling is exported for this long after its last answer. A halted
/// peer on a block we listed answers with silence until the next block, and the longest gap
/// in 25,117 post-NU7 blocks was 249 s. At one minute the behind alert resolved and fired
/// again between blocks.
const POSITION_FRESH: Duration = Duration::from_secs(360);
/// The events for what became of a connection to a peer.
const PEER_EVENTS: [&str; 4] = ["peer_up", "peer_down", "connect_failed", "turned_away"];
/// A peer announces one block at a time, or a few after a gap.
const BLOCKS_PER_INV: usize = 50;
/// Blocks remembered per peer, so a flood costs only the peer that sent it.
const BLOCKS_KEPT: usize = 200;
/// A peer logs at most `BLOCKS_KEPT` blocks in this time.
const BLOCKS_WINDOW: Duration = Duration::from_secs(60);
const TIP_INTERVAL: Duration = Duration::from_secs(30);
/// The lookup's cache of parent output values, in the data dir.
const PREVOUTS: &str = "prevouts.ndjson";
/// 999 is the last bucket under the 1,000 zats per action floor.
const FEE_PER_ACTION_BUCKETS: [f64; 11] = [
    100.0, 250.0, 500.0, 800.0, 999.0, 1500.0, 2500.0, 5000.0, 10_000.0, 25_000.0, 100_000.0,
];

#[derive(Parser)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// The TOML config file
    #[clap(long, value_parser, default_value = "mempool.toml")]
    config: PathBuf,

    /// Feed the tx events of an NDJSON file (or .ndjson.gz) through the rules, print the alerts, and exit
    #[clap(long, value_parser)]
    replay: Option<PathBuf>,

    /// With --replay: the day's raw file, so the lookup can fill in unknown fees
    #[clap(long, value_parser, requires = "replay")]
    raw: Option<PathBuf>,

    /// Add the zero-indexer migrations mined through the end of --through to the totals in
    /// this state file, write the site's data file, and exit
    #[clap(long, value_parser, requires_all = ["through", "site_file"])]
    zero_indexer_count: Option<PathBuf>,

    /// With --zero-indexer-count: the last day to count, a Sunday (UTC)
    #[clap(long, value_parser)]
    through: Option<NaiveDate>,

    /// With --zero-indexer-count: where to write the site's data/zero_indexer.yaml
    #[clap(long, value_parser)]
    site_file: Option<PathBuf>,

    /// With --zero-indexer-count and no state file yet: the first day to count
    #[clap(long, value_parser, requires_all = ["zero_indexer_count", "start_height"])]
    since: Option<NaiveDate>,

    /// With --since: the first block of that day
    #[clap(long, value_parser)]
    start_height: Option<u32>,

    /// With --zero-indexer-count: also print how long after each flush block the hub peer
    /// announced the txs it was first to announce, in 5 s buckets, to set window_secs
    #[clap(long, requires = "zero_indexer_count")]
    measure: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    start_logger();
    let args = Args::parse();
    let config = match Config::load(&args.config) {
        Ok(config) => config,
        Err(e) => {
            error!("can't load {}: {e}", args.config.display());
            return ExitCode::FAILURE;
        }
    };
    if let Some(state) = &args.zero_indexer_count {
        return match count_period(&config, state, &args).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                error!("zero-indexer count failed: {e}");
                ExitCode::FAILURE
            }
        };
    }
    if let Some(path) = args.replay {
        return match replay(&config, &path, args.raw.as_deref()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                error!("replay failed: {e}");
                ExitCode::FAILURE
            }
        };
    }

    match run(config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            ExitCode::FAILURE
        }
    }
}

fn start_logger() {
    let filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy()
        .add_directive("tokio_util=off".parse().unwrap())
        .add_directive("mio=off".parse().unwrap())
        .add_directive("pea2pea=warn".parse().unwrap());
    // Replay prints its alerts on stdout, so logs go to stderr.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .with_target(false)
        .init();
}

fn read_lines(path: &Path) -> io::Result<io::Lines<Box<dyn BufRead>>> {
    let file = File::open(path)?;
    let reader: Box<dyn BufRead> = if path.extension().is_some_and(|e| e == "gz") {
        Box::new(BufReader::new(flate2::read::MultiGzDecoder::new(file)))
    } else {
        Box::new(BufReader::new(file))
    };
    Ok(reader.lines())
}

async fn replay(config: &Config, path: &Path, raw: Option<&Path>) -> io::Result<()> {
    let mut txs = HashMap::new();
    if let Some(raw) = raw {
        for line in read_lines(raw)? {
            let value: Value = serde_json::from_str(&line?)?;
            if let (Some(wtxid), Some(hex)) = (value["wtxid"].as_str(), value["hex"].as_str()) {
                let bytes =
                    hex::decode(hex).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                txs.insert(wtxid.to_owned(), bytes);
            }
        }
    }
    let lookup = match raw {
        Some(_) => Lookup::new(&config.lookup, &config.listener.data_dir.join(PREVOUTS))
            .map_err(io::Error::other)?,
        None => None,
    };
    let replay = Replay { txs, lookup };
    for (t, alert) in replay_alerts(config, read_lines(path)?, &replay).await? {
        print!("{}", event_line(t, "alert", serde_json::to_value(&alert)?));
    }
    Ok(())
}

/// The two-week zero-indexer count. See `count.rs`.
async fn count_period(config: &Config, state_path: &Path, args: &Args) -> Result<(), String> {
    let through = args.through.ok_or("--through is required")?;
    let site_file = args.site_file.as_deref().ok_or("--site-file is required")?;
    let zi = &config.zero_indexer;
    let hub = zi
        .hub_peer
        .ok_or("set [zero_indexer] hub_peer in the config")?;
    // Without the fixed peer's snapshots the hub's first announcements are missing, and the
    // count comes out low.
    if !config.listener.fixed_peers.contains(&hub) {
        return Err(format!(
            "hub_peer {hub} must also be in [listener] fixed_peers"
        ));
    }
    if !count::is_sunday(through) {
        return Err(format!("{through} is not a Sunday"));
    }
    // A Sunday not yet over would advance the state past weeks still to come.
    if !count::is_over(through, Utc::now().date_naive()) {
        return Err(format!("{through} is not over yet (UTC)"));
    }
    let state = match (
        count::State::load(state_path).map_err(|e| e.to_string())?,
        args.since,
    ) {
        (Some(_), Some(_)) => return Err("--since is for the first run only".into()),
        (Some(state), None) => state,
        (None, Some(since)) => count::State::new(
            since,
            args.start_height.ok_or("--start-height is required")?,
        ),
        (None, None) => {
            return Err(format!(
                "no {}: give --since and --start-height for the first run",
                state_path.display()
            ))
        }
    };
    if state.as_of.is_some_and(|as_of| through <= as_of) {
        return Err(format!("already counted through {:?}", state.as_of));
    }
    // Cron runs every Monday; a run counts through the last period end not yet counted, as
    // send-tap does. The state is saved so a first run with --since on any Monday sets the
    // schedule.
    let Some(through) = count::period_end_through(&state, through) else {
        state.save(state_path).map_err(|e| e.to_string())?;
        info!("no period ends by {through}; nothing to count");
        return Ok(());
    };
    let lookup = Lookup::new(&config.lookup, &config.listener.data_dir.join(PREVOUTS))?
        .ok_or("set [lookup] servers in the config")?;
    let tip = chain::median(&lookup.tips().await).ok_or("no lookup server gave its tip")?;

    // Every block of the span is fetched, whether or not it holds a member, so the servers
    // learn nothing of which txs the count is after.
    let cutoff = count::end_of_day(through);
    let start = (state.height + 1).saturating_sub(count::LOOKBACK);
    let mut blocks = Vec::new();
    let mut from = start;
    while from <= tip {
        let to = (from + count::RANGE - 1).min(tip);
        let mut range = lookup.blocks(from, to).await?;
        if let (Some(last), Some(next)) = (blocks.last(), range.first()) {
            let (last, next): (&lookup::ChainBlock, &lookup::ChainBlock) = (last, next);
            if next.prev_hash != last.hash {
                return Err(format!(
                    "block {} does not link to the one before it",
                    next.height
                ));
            }
        }
        blocks.append(&mut range);
        // Header times may run a little out of order, so read an hour past the cutoff.
        if blocks.last().is_some_and(|b| b.time > cutoff + 3600) {
            break;
        }
        from = to + 1;
    }
    if !blocks.last().is_some_and(|b| b.time > cutoff + 3600) {
        return Err(format!(
            "the lookup servers' tip {tip} does not yet reach an hour past {through}"
        ));
    }
    let through_height = blocks
        .iter()
        .filter(|b| b.height > state.height && b.time <= cutoff)
        .map(|b| b.height)
        .max()
        .ok_or("no new block before the cutoff")?;
    if through_height + count::CONFIRMATIONS > tip {
        return Err(format!(
            "block {through_height} has fewer than {} confirmations; run later",
            count::CONFIRMATIONS
        ));
    }

    let first_day = blocks
        .first()
        .and_then(|b| DateTime::from_timestamp(b.time, 0))
        .map(|t| t.date_naive().pred_opt().unwrap_or(t.date_naive()))
        .ok_or("no blocks")?;
    let (files, missing) = count::day_files(
        &config.listener.data_dir,
        first_day,
        through.succ_opt().unwrap_or(through),
    );
    let mut events = count::Events::new(hub.to_string());
    for file in &files {
        for line in read_lines(file).map_err(|e| format!("{}: {e}", file.display()))? {
            let Ok(line) = line else { continue };
            // A crash can cut a line.
            if let Ok(value) = serde_json::from_str::<Value>(&line) {
                events.read(&value);
            }
        }
    }
    let tally = count::tally(
        &events,
        &blocks,
        state.height,
        through_height,
        zi,
        args.measure,
    );
    drop(events);
    count::report(&tally, &missing);

    let next = count::advance(&state, &tally, through_height, through);
    // The site file first: if its write fails, the state stays put and the same run can be
    // repeated. If the state save fails after it, a repeat writes the same site file again.
    count::write_whole(site_file, &next.site_yaml())
        .map_err(|e| format!("{}: {e}", site_file.display()))?;
    next.save(state_path)
        .map_err(|e| format!("{}: {e}", state_path.display()))?;
    info!(
        "through block {through_height} ({through}): sapling {}, orchard {}, other {} since {}",
        next.sapling, next.orchard, next.other, next.since
    );
    Ok(())
}

/// What a replay needs to fill in unknown fees.
#[derive(Default)]
struct Replay {
    /// Raw tx bytes by wtxid.
    txs: HashMap<String, Vec<u8>>,
    lookup: Option<Lookup>,
}

/// Feeds the `tx` events of NDJSON lines through fresh rules.
async fn replay_alerts(
    config: &Config,
    lines: impl Iterator<Item = io::Result<String>>,
    replay: &Replay,
) -> io::Result<Vec<(DateTime<Utc>, Alert)>> {
    let mut rules: Option<Rules> = None;
    let mut alerts = Vec::new();
    let mut sources: HashMap<FeeSource, u64> = HashMap::new();
    for line in lines {
        let value: Value = serde_json::from_str(&line?)?;
        if value["event"] != "tx" {
            continue;
        }
        let t = value["t"]
            .as_i64()
            .and_then(|t| DateTime::from_timestamp(t, 0))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad t"))?;
        let mut summary: TxSummary = serde_json::from_value(value)?;
        if summary.fee.is_none() {
            let tx = replay
                .txs
                .get(&summary.wtxid)
                .map(|raw| Tx::from_raw(raw.clone()));
            if let (Some(lookup), Some(parsed)) =
                (&replay.lookup, tx.as_ref().and_then(Tx::transaction))
            {
                if let Err(e) = set_fee(&mut summary, lookup.fee(parsed).await) {
                    debug!("{}: {e}", summary.txid);
                }
            }
        } else if summary.fee_source == FeeSource::Unknown {
            // Logs from before fee_source only had shielded fees.
            summary.fee_source = FeeSource::Shielded;
        }
        *sources.entry(summary.fee_source).or_default() += 1;
        let rules = match &mut rules {
            Some(rules) => rules,
            None => rules.insert(Rules::new(config.rules.clone(), t)),
        };
        alerts.extend(rules.on_tx(t, &summary).into_iter().map(|a| (t, a)));
    }
    info!("fee sources: {sources:?}");
    Ok(alerts)
}

/// Records a lookup's fee. Returns the lookup's error.
fn set_fee(summary: &mut TxSummary, fee: Result<i64, String>) -> Result<(), String> {
    let fee = fee?;
    summary.fee = Some(fee);
    summary.fee_source = FeeSource::Lookup;
    Ok(())
}

async fn run(config: Config) -> Result<(), String> {
    let listener_config = config.listener.clone();
    let candidates = if listener_config.peers.is_empty() {
        let census =
            peers::newest_census(&listener_config.census_dir).map_err(|e| e.to_string())?;
        let candidates = peers::census_candidates(&census).map_err(|e| e.to_string())?;
        info!(
            "{} Zebra and Zakura NU8 peers in {}",
            candidates.len(),
            census.display()
        );
        candidates
    } else {
        listener_config.peers.clone()
    };
    // Before NU8 activates a census may hold no node at the NU8 version yet. The fixed peers
    // are dialed whatever the census holds, so they are enough to start with.
    if !peers::any_to_dial(&candidates, &listener_config.fixed_peers) {
        return Err("no peers to connect to".into());
    }

    if let Some(addr) = listener_config.metrics_addr {
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .with_http_listener(addr)
            .set_buckets_for_metric(
                Matcher::Full("mempool_fee_per_action_zats".into()),
                &FEE_PER_ACTION_BUCKETS,
            )
            .map_err(|e| format!("metrics buckets: {e}"))?
            // A dropped peer's gauge expires. Every other gauge is set on each tick.
            .idle_timeout(MetricKindMask::GAUGE, Some(GAUGE_IDLE))
            .install()
            .map_err(|e| format!("metrics on {addr}: {e}"))?;
        // Start the counters at zero, so Prometheus sees the first event as an increase.
        for rule in RULES {
            metrics::counter!("mempool_alerts_total", 0, "rule" => rule);
        }
        metrics::counter!("mempool_txs_seen_total", 0);
        metrics::counter!("mempool_txs_undecoded_total", 0);
        metrics::counter!("chain_block_announcements_total", 0);
        metrics::counter!("chain_blocks_confirmed_total", 0);
        for result in ["at", "at_most", "unplaced", "no_reply"] {
            metrics::counter!("chain_headers_total", 0, "result" => result);
        }
        for event in PEER_EVENTS {
            metrics::counter!("chain_peer_events_total", 0, "event" => event);
        }
        for result in ["ok", "error"] {
            metrics::counter!("mempool_fee_lookups_total", 0, "result" => result);
        }
        info!("metrics on http://{addr}/metrics");
    }

    let wire = match &config.wire.dir {
        Some(dir) => wire::WireLog::open(dir, config.wire.zstd_level)
            .map_err(|e| format!("wire log in {}: {e}", dir.display()))?,
        None => wire::WireLog::off(),
    };
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let max_connections = (listener_config.target_peers + listener_config.fixed_peers.len() + 10)
        .min(u16::MAX as usize) as u16;
    let fixed_poll = Duration::from_secs(listener_config.fixed_poll_secs.max(1));
    let listener = Listener::new(
        listener_config.user_agent.clone(),
        max_connections,
        events_tx,
        wire,
    );
    listener.enable().await;

    let log = EventLog::open(&listener_config.data_dir).map_err(|e| e.to_string())?;
    let rules = Rules::new(config.rules.clone(), Utc::now());
    let seen_today =
        SeenToday::load(&listener_config.data_dir, Utc::now()).map_err(|e| e.to_string())?;
    info!("{} txs seen earlier today", seen_today.len());
    let lookup = Lookup::new(&config.lookup, &listener_config.data_dir.join(PREVOUTS))?;
    let (fees_tx, mut fees_rx) = mpsc::unbounded_channel();
    let (tips_tx, mut tips_rx) = mpsc::unbounded_channel();
    if let Some(lookup) = &lookup {
        tokio::spawn(poll_tip(lookup.clone(), tips_tx));
    }
    let mut core = Core::new(
        listener_config,
        listener,
        candidates,
        log,
        seen_today,
        rules,
    );
    core.lookup = lookup.map(|lookup| (lookup, fees_tx));

    let mut sigterm = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    let mut tick = tokio::time::interval(TICK);
    let mut fixed_tick = tokio::time::interval(fixed_poll);
    fixed_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            Some(event) = events_rx.recv() => core.on_node_event(event),
            Some((wtxid, fee)) = fees_rx.recv() => core.on_fee(wtxid, fee),
            Some(news) = tips_rx.recv() => core.on_chain(news),
            _ = tick.tick() => core.on_tick(),
            _ = fixed_tick.tick() => core.poll_fixed(),
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
        }
    }
    core.finish_pending();
    core.alive("stop");
    // Disconnect first, so each peer's `disconnect` lands before the file closes.
    core.listener.node().shut_down().await;
    core.listener.wire().close();
    info!("stopped");
    Ok(())
}

/// The blocks at these heights, or `None` if the fetch of one of them fails.
async fn fetch_blocks<F>(heights: &[u32], block: impl Fn(u32) -> F) -> Option<Locator>
where
    F: std::future::Future<Output = Result<Hash, String>>,
{
    let mut found = Vec::new();
    for height in heights {
        match block(*height).await {
            Ok(hash) => found.push((*height, hash)),
            Err(e) => {
                debug!("block {height}: {e}");
                return None;
            }
        }
    }
    Some(found)
}

/// What the lookup servers say of the chain.
enum ChainNews {
    Tip(u32),
    Blocks { blocks: Locator, reset: bool },
}

/// Sends the chain tip every `TIP_INTERVAL`, and the blocks a locator needs. The last tip
/// stays after a failed poll.
async fn poll_tip(lookup: Lookup, news: mpsc::UnboundedSender<ChainNews>) {
    let mut tips = Tips::default();
    let mut interval = tokio::time::interval(TIP_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let answers = lookup.tips().await;
        on_tips(&mut tips, &answers, lookup.servers(), &news, |h| {
            lookup.block(h)
        })
        .await;
        if news.is_closed() {
            return;
        }
    }
}

/// Sends the servers' median tip, then the blocks a locator needs if most of them agree on it.
async fn on_tips<F>(
    tips: &mut Tips,
    answers: &[u32],
    servers: usize,
    news: &mpsc::UnboundedSender<ChainNews>,
    block: impl Fn(u32) -> F,
) where
    F: std::future::Future<Output = Result<Hash, String>>,
{
    let Some(tip) = chain::median(answers) else {
        debug!("tip: no server answered");
        return;
    };
    let _ = news.send(ChainNews::Tip(tip));
    let Some(tip) = chain::agreed_tip(answers, servers) else {
        debug!("tip: the servers disagree: {answers:?}");
        return;
    };
    let wanted = tips.see(tip);
    if let Some(blocks) = fetch_blocks(&wanted.heights, block).await {
        tips.done(tip);
        let reset = wanted.reset;
        let _ = news.send(ChainNews::Blocks { blocks, reset });
    }
}

/// A tx's wtxid and its lookup's fee.
type FeeResult = (String, Result<i64, String>);

struct PeerInfo {
    user_agent: String,
    protocol_version: u32,
    /// The peer's chain height at the handshake, by its own word.
    start_height: i32,
    /// The blocks this peer announced, oldest first.
    blocks: VecDeque<(Hash, Instant)>,
    last_headers: Option<Instant>,
    /// The headers request that waits for its reply, and the locator it carried.
    asked: Option<(Instant, Locator)>,
    /// The height from the latest headers reply.
    height: Option<(Instant, u32)>,
    /// The ceiling from the latest reply, when it was a full reply. A full reply has a
    /// ceiling in place of a height.
    ceiling: Option<(Instant, u32)>,
    ready_at: Option<Instant>,
    last_poll: Option<Instant>,
    awaiting_snapshot: Option<Instant>,
    snapshot: Option<Snapshot>,
    /// The txs this peer announced, by wtxid.
    announced: HashSet<String>,
    fetches: Fetches,
}

/// A peer's latest `mempool` reply.
#[derive(Clone, Copy)]
struct Snapshot {
    at: Instant,
    count: u64,
    /// Bytes of the listed txs the listener has fetched. A tx fetched after the reply
    /// counts from the next reply.
    bytes: u64,
}

/// The median peer's count and bytes over fresh snapshots. Each is a median of its own,
/// so one peer with a long backlog moves neither.
fn median_depth(
    snapshots: impl Iterator<Item = Snapshot>,
    now: Instant,
    fresh: Duration,
) -> (u64, u64) {
    let (mut counts, mut bytes): (Vec<u64>, Vec<u64>) = snapshots
        .filter(|s| now.duration_since(s.at) < fresh)
        .map(|s| (s.count, s.bytes))
        .unzip();
    counts.sort_unstable();
    bytes.sort_unstable();
    let median = |v: &[u64]| v.get(v.len() / 2).copied().unwrap_or(0);
    (median(&counts), median(&bytes))
}

struct TxEntry {
    ids: TxIds,
    inv: InvHash,
    first_seen: Instant,
    last_seen: Instant,
    announcers: Vec<SocketAddr>,
    size: Option<usize>,
    request: Option<(SocketAddr, Instant)>,
    tried: HashSet<SocketAddr>,
}

#[derive(Default)]
struct Counts {
    seen: u64,
    fetched: u64,
    undecoded: u64,
    alerts: u64,
}

struct Core {
    config: ListenerConfig,
    listener: Listener,
    peers: PeerSet,
    connected: HashMap<SocketAddr, PeerInfo>,
    /// The latest confirmed blocks, oldest first.
    confirmed: VecDeque<Hash>,
    txs: HashMap<String, TxEntry>,
    /// Txs marked gone in the last hour, with when and their size if fetched.
    recently_gone: HashMap<String, (Instant, Option<usize>)>,
    log: EventLog,
    seen_today: SeenToday,
    rules: Rules,
    /// The lookup, and where its tasks send each tx's fee.
    lookup: Option<(Lookup, mpsc::UnboundedSender<FeeResult>)>,
    /// Fetched txs that wait for a lookup, by wtxid.
    pending: HashMap<String, (SocketAddr, TxSummary)>,
    /// The chain tip from the lookup servers. `None` without servers.
    tip: Option<u32>,
    chain: Chain,
    /// When a block at a new height last came.
    chain_moved: Option<Instant>,
    last_depth: Instant,
    last_alive: Option<Instant>,
    counts: Counts,
}

impl Core {
    fn new(
        config: ListenerConfig,
        listener: Listener,
        candidates: Vec<SocketAddr>,
        log: EventLog,
        seen_today: SeenToday,
        rules: Rules,
    ) -> Self {
        let now = Instant::now();
        let peers = PeerSet::new(
            candidates,
            config.target_peers,
            Duration::from_secs(config.reconnect_secs),
            config.max_failures,
        )
        .with_fixed(&config.fixed_peers);
        Self {
            config,
            listener,
            peers,
            connected: HashMap::new(),
            txs: HashMap::new(),
            recently_gone: HashMap::new(),
            log,
            seen_today,
            rules,
            lookup: None,
            pending: HashMap::new(),
            tip: None,
            chain: Chain::default(),
            chain_moved: None,
            last_depth: now,
            last_alive: None,
            counts: Counts::default(),
            confirmed: VecDeque::new(),
        }
    }

    fn on_chain(&mut self, news: ChainNews) {
        match news {
            ChainNews::Tip(height) => self.tip = Some(height),
            ChainNews::Blocks { blocks, reset } => {
                if reset {
                    self.chain = Chain::default();
                }
                for (height, hash) in blocks {
                    if !self.chain.has(height) {
                        self.chain_moved = Some(Instant::now());
                    }
                    self.chain.insert(height, hash);
                }
            }
        }
    }

    fn emit(&mut self, event: &'static str, fields: Value) {
        if PEER_EVENTS.contains(&event) {
            metrics::increment_counter!("chain_peer_events_total", "event" => event);
        }
        if let Err(e) = self.log.write(Utc::now(), event, fields) {
            error!("can't write {event} event: {e}");
        }
    }

    fn ready_peers(&self) -> usize {
        self.connected
            .values()
            .filter(|p| p.ready_at.is_some())
            .count()
    }

    fn on_node_event(&mut self, event: NodeEvent) {
        let now = Instant::now();
        match event {
            NodeEvent::Version(addr, version) => {
                // One Version per session. A second one would replace the peer's record, which
                // resets its block cap and turns a good session into a turned_away.
                if self.connected.contains_key(&addr) {
                    return;
                }
                // pea2pea can report a drop before the messages the peer sent just ahead of
                // it. A Version for a session that already ended would leave a peer whose
                // connection is gone, counted as up and silent on every poll.
                if self.peers.closed(addr) {
                    return;
                }
                self.connected.insert(
                    addr,
                    PeerInfo {
                        // A user agent can fill a 2 MB message, and it goes into events and
                        // onto gauge labels.
                        user_agent: version.user_agent.0.chars().take(USER_AGENT_KEPT).collect(),
                        protocol_version: version.version.0,
                        start_height: version.start_height,
                        blocks: VecDeque::new(),
                        last_headers: None,
                        asked: None,
                        ceiling: None,
                        height: None,
                        ready_at: None,
                        last_poll: None,
                        awaiting_snapshot: None,
                        snapshot: None,
                        announced: HashSet::new(),
                        fetches: Fetches::default(),
                    },
                );
            }
            NodeEvent::Ready(addr) => {
                let Some(peer) = self
                    .connected
                    .get_mut(&addr)
                    .filter(|p| p.ready_at.is_none())
                else {
                    return; // a Verack before the Version, or a second Verack
                };
                peer.ready_at = Some(now);
                let fields = json!({
                    "peer": addr,
                    "user_agent": peer.user_agent,
                    "protocol_version": peer.protocol_version,
                    "start_height": peer.start_height,
                });
                self.peers.connected(addr);
                self.emit("peer_up", fields);
                self.poll(addr, now);
            }
            NodeEvent::ConnectFailed(addr, e) => {
                debug!("connect to {addr} failed: {e}");
                self.peers.failed(addr);
                self.peers.ended(addr, now);
                self.emit("connect_failed", json!({ "peer": addr, "reason": e }));
            }
            NodeEvent::Disconnected(addr) => {
                let peer = self.connected.remove(&addr);
                let open = self.peers.ended(addr, now);
                // pea2pea's reader and writer can each report the same drop.
                if peer.is_none() && !open {
                    return;
                }
                if let Some(peer) = &peer {
                    // The export keeps a gauge's last value for five minutes, so a peer that
                    // has gone is set to NaN here and leaves the counts at once. An old
                    // ceiling would count it as behind.
                    for name in [
                        "chain_peer_height",
                        "chain_peer_height_at_most",
                        "chain_peer_start_height",
                    ] {
                        metrics::gauge!(
                            name,
                            f64::NAN,
                            "peer" => addr.to_string(),
                            "user_agent" => peer.user_agent.clone()
                        );
                    }
                }
                match peer.as_ref().and_then(|p| p.ready_at) {
                    Some(ready_at) => {
                        // A peer that hangs up on a headers request left it unanswered. Zebra
                        // and Zakura do that to a request they reject.
                        if peer.as_ref().is_some_and(|p| p.asked.is_some()) {
                            metrics::increment_counter!("chain_headers_total", "result" => "no_reply");
                            self.emit("no_reply", json!({ "peer": addr, "dropped": true }));
                        }
                        let secs = now.duration_since(ready_at).as_secs();
                        self.emit("peer_down", json!({ "peer": addr, "secs": secs }));
                    }
                    None => {
                        self.peers.failed(addr);
                        let start_height = peer.as_ref().map(|p| p.start_height);
                        self.emit(
                            "turned_away",
                            json!({ "peer": addr, "start_height": start_height }),
                        );
                    }
                }
                for wtxid in peer.into_iter().flat_map(|p| p.fetches.into_wtxids()) {
                    self.retry(&wtxid, now);
                }
            }
            NodeEvent::Message(addr, Message::Inv(inv)) => {
                self.on_blocks(addr, &inv, now);
                self.on_inv(addr, inv, now);
            }
            NodeEvent::Message(addr, Message::Headers(headers)) => {
                self.on_headers(addr, headers, now)
            }
            NodeEvent::Message(addr, Message::Tx(tx)) => self.on_tx(addr, tx, now),
            NodeEvent::Message(addr, Message::NotFound(inv)) => {
                for hash in &inv.inventory {
                    let Some(ids) = TxIds::from_inv(hash) else {
                        continue;
                    };
                    let asked = self
                        .txs
                        .get(&ids.wtxid)
                        .and_then(|entry| entry.request)
                        .is_some_and(|(peer, _)| peer == addr);
                    if asked {
                        self.retry(&ids.wtxid, now);
                    }
                }
            }
            NodeEvent::Message(..) => {}
        }
    }

    /// Logs each block the first time this peer announces it, with the time since any
    /// connected peer did.
    fn on_blocks(&mut self, addr: SocketAddr, inv: &Inv, now: Instant) {
        let blocks = inv.inventory.iter().filter_map(|hash| match hash {
            InvHash::Block(hash) => Some(*hash),
            _ => None,
        });
        for hash in blocks.take(BLOCKS_PER_INV) {
            let Some(peer) = self.connected.get(&addr).filter(|p| p.ready_at.is_some()) else {
                return;
            };
            // Checked before the scan over every peer, so a flood stays cheap.
            let full = peer.blocks.len() == BLOCKS_KEPT;
            if full && now.duration_since(peer.blocks[0].1) < BLOCKS_WINDOW {
                return;
            }
            if peer.blocks.iter().any(|(h, _)| *h == hash) {
                continue;
            }
            let earlier: Vec<(IpAddr, Instant)> = self
                .connected
                .iter()
                .flat_map(|(a, p)| p.blocks.iter().map(move |b| (a.ip(), b)))
                .filter(|(_, (h, _))| *h == hash)
                .map(|(ip, (_, at))| (ip, *at))
                .collect();
            let first = earlier.iter().map(|(_, at)| *at).min();
            // The second host to announce a block confirms it. An old or invented hash from
            // one host alone, on however many ports, stays out of the count that shows the
            // chain alive.
            let hosts: HashSet<IpAddr> = earlier.iter().map(|(ip, _)| *ip).collect();
            let fresh = first.is_some_and(|at| now.duration_since(at) < CONFIRM_WINDOW);
            if fresh
                && hosts.len() == 1
                && !hosts.contains(&addr.ip())
                && !self.confirmed.contains(&hash)
            {
                if self.confirmed.len() == CONFIRMED_KEPT {
                    self.confirmed.pop_front();
                }
                self.confirmed.push_back(hash);
                metrics::increment_counter!("chain_blocks_confirmed_total");
            }
            let peer = self.connected.get_mut(&addr).expect("looked up above");
            if full {
                peer.blocks.pop_front();
            }
            peer.blocks.push_back((hash, now));
            let after_ms = now.duration_since(first.unwrap_or(now)).as_millis() as u64;
            let hash = display_hex(&hash);
            metrics::increment_counter!("chain_block_announcements_total");
            self.emit(
                "block",
                json!({ "hash": hash, "peer": addr, "after_ms": after_ms }),
            );
        }
    }

    fn on_inv(&mut self, addr: SocketAddr, inv: Inv, now: Instant) {
        let Some(peer) = self.connected.get_mut(&addr) else {
            return;
        };
        let snapshot = peer
            .awaiting_snapshot
            .take()
            .is_some_and(|sent| now.duration_since(sent) < SNAPSHOT_REPLY);
        let hashes: Vec<(TxIds, InvHash)> = inv
            .inventory
            .iter()
            .filter_map(|hash| TxIds::from_inv(hash).map(|ids| (ids, *hash)))
            .collect();
        if hashes.is_empty() && !snapshot {
            return;
        }

        let mut lines = Vec::new();
        let count = hashes.len();
        let mut bytes = 0;
        let src = if snapshot { "mempool" } else { "inv" };
        let fixed = self.peers.is_fixed(addr);

        let mut new = 0;
        let today = Utc::now();
        let mut fetch = Vec::new();
        for (ids, hash) in hashes {
            let new_for_peer = peer.announced.insert(ids.wtxid.clone());
            let first = !self.txs.contains_key(&ids.wtxid);
            let back = if first {
                self.recently_gone.remove(&ids.wtxid)
            } else {
                None
            };
            let entry = self
                .txs
                .entry(ids.wtxid.clone())
                .or_insert_with(|| TxEntry {
                    ids: ids.clone(),
                    inv: hash,
                    first_seen: now,
                    last_seen: now,
                    announcers: Vec::new(),
                    size: back.and_then(|(_, size)| size),
                    request: None,
                    tried: HashSet::new(),
                });
            // After a restart, the first snapshots list txs the day file already has.
            let first_today = first && back.is_none() && self.seen_today.first(&ids.wtxid, today);
            entry.last_seen = now;
            bytes += entry.size.unwrap_or(0) as u64;
            if !entry.announcers.contains(&addr) {
                entry.announcers.push(addr);
            }
            if let Some((gone_at, _)) = back {
                let after = now.duration_since(gone_at).as_secs();
                lines.push((
                    "back",
                    json!({ "txid": ids.txid, "wtxid": ids.wtxid, "peer": addr, "after_secs": after }),
                ));
            }
            // A snapshot repeats what the peer has, so only gossip and new txs log. A fixed
            // peer's first listing of each tx logs too, to time it against the first peer.
            if new_for_peer && (!snapshot || first_today || fixed) {
                lines.push((
                    "seen",
                    json!({ "txid": ids.txid, "wtxid": ids.wtxid, "peer": addr, "src": src }),
                ));
            }
            if first_today {
                new += 1;
            }
            if first && entry.size.is_none() {
                fetch.push(ids.wtxid);
            }
        }

        if snapshot {
            peer.snapshot = Some(Snapshot {
                at: now,
                count: count as u64,
                bytes,
            });
        }
        // A fixed peer's snapshot every few seconds would be most of the file.
        if snapshot && !fixed {
            lines.insert(
                0,
                (
                    "snapshot",
                    json!({ "peer": addr, "count": count, "bytes": bytes }),
                ),
            );
        }

        for (event, fields) in lines {
            self.emit(event, fields);
        }
        self.counts.seen += new;
        metrics::counter!("mempool_txs_seen_total", new);
        for wtxid in fetch {
            self.request(wtxid, addr);
        }
        self.pump(addr, now);
    }

    /// Queues the tx for a getdata to the peer. `pump` sends it.
    fn request(&mut self, wtxid: String, addr: SocketAddr) {
        let (Some(entry), Some(peer)) = (self.txs.get_mut(&wtxid), self.connected.get_mut(&addr))
        else {
            return;
        };
        entry.tried.insert(addr);
        peer.fetches.push(wtxid);
    }

    /// Sends the peer's queued txs in batches, while its window has room.
    fn pump(&mut self, addr: SocketAddr, now: Instant) {
        let Some(peer) = self.connected.get_mut(&addr) else {
            return;
        };
        let txs = &mut self.txs;
        while let Some(batch) = peer.fetches.next_batch(|wtxid| {
            txs.get(wtxid)
                .is_some_and(|e| e.size.is_none() && e.request.is_none())
        }) {
            let mut invs = Vec::with_capacity(batch.len());
            for wtxid in &batch {
                let entry = txs.get_mut(wtxid).expect("next_batch keeps live txs");
                entry.request = Some((addr, now));
                invs.push(entry.inv);
            }
            self.listener.send(addr, Message::GetData(Inv::new(invs)));
        }
    }

    /// Clears the tx's request, and sends the asked peer its next batch.
    fn settle(&mut self, wtxid: &str, now: Instant) {
        let Some((addr, _)) = self.txs.get_mut(wtxid).and_then(|e| e.request.take()) else {
            return;
        };
        if let Some(peer) = self.connected.get_mut(&addr) {
            peer.fetches.settle(wtxid);
            self.pump(addr, now);
        }
    }

    /// Asks another peer that announced the tx, or gives up.
    fn retry(&mut self, wtxid: &str, now: Instant) {
        self.settle(wtxid, now);
        let Some(entry) = self.txs.get(wtxid).filter(|e| e.size.is_none()) else {
            return;
        };
        let next = entry.announcers.iter().copied().find(|addr| {
            !entry.tried.contains(addr)
                && self
                    .connected
                    .get(addr)
                    .is_some_and(|p| p.ready_at.is_some())
        });
        if let Some(addr) = next {
            self.request(wtxid.to_owned(), addr);
            self.pump(addr, now);
        }
    }

    fn on_tx(&mut self, addr: SocketAddr, tx: Tx, now: Instant) {
        let hash = tx.inv_hash();
        let ids = TxIds::from_inv(&hash).expect("a tx inv hash names a tx");
        let t = Utc::now();

        let Some(parsed) = tx.transaction() else {
            self.counts.undecoded += 1;
            metrics::increment_counter!("mempool_txs_undecoded_total");
            let error = tx.decode_error().unwrap_or_default().to_owned();
            self.emit(
                "tx_undecoded",
                json!({ "txid": ids.txid, "peer": addr, "size": tx.raw().len(), "error": error }),
            );
            if let Err(e) = self.log.write_raw(t, &ids.wtxid, tx.raw()) {
                error!("can't write raw tx: {e}");
            }
            return;
        };

        let entry = self
            .txs
            .entry(ids.wtxid.clone())
            .or_insert_with(|| TxEntry {
                ids: ids.clone(),
                inv: hash,
                first_seen: now,
                last_seen: now,
                announcers: vec![addr],
                size: None,
                request: None,
                tried: HashSet::new(),
            });
        if entry.size.is_some() {
            return;
        }
        entry.size = Some(tx.raw().len());
        self.settle(&ids.wtxid, now);

        if let Err(e) = self.log.write_raw(t, &ids.wtxid, tx.raw()) {
            error!("can't write raw tx: {e}");
        }
        let mut summary = TxSummary::new(ids.clone(), parsed, tx.raw().len());
        let mut fee_error = None;
        if let (FeeSource::Unknown, Some((lookup, fees))) = (summary.fee_source, &self.lookup) {
            if let Some(fee) = lookup.cached_fee(parsed) {
                fee_error = set_fee(&mut summary, fee).err();
            } else if let Some(slot) = lookup.slot() {
                let (lookup, fees, parsed) = (lookup.clone(), fees.clone(), parsed.clone());
                let wtxid = ids.wtxid.clone();
                tokio::spawn(async move {
                    let fee = lookup.fee(&parsed).await;
                    drop(slot);
                    let _ = fees.send((wtxid, fee));
                });
                self.pending.insert(ids.wtxid, (addr, summary));
                return;
            } else {
                fee_error = Some("too many lookups pending".into());
            }
        }
        self.finish_tx(addr, summary, fee_error);
    }

    fn on_fee(&mut self, wtxid: String, fee: Result<i64, String>) {
        if let Some((addr, mut summary)) = self.pending.remove(&wtxid) {
            let fee_error = set_fee(&mut summary, fee).err();
            self.finish_tx(addr, summary, fee_error);
        }
    }

    /// Logs the txs still waiting for a lookup, with an unknown fee.
    fn finish_pending(&mut self) {
        for (_, (addr, summary)) in std::mem::take(&mut self.pending) {
            self.finish_tx(addr, summary, Some("the listener stopped".into()));
        }
    }

    /// Logs a fetched tx with its fee, and runs the rules on it.
    fn finish_tx(&mut self, addr: SocketAddr, summary: TxSummary, fee_error: Option<String>) {
        let t = Utc::now();
        let mut fields = serde_json::to_value(&summary).expect("a summary serializes");
        fields["peer"] = json!(addr);
        if let Some(e) = fee_error {
            fields["fee_error"] = json!(e);
        }
        self.emit("tx", fields);
        self.counts.fetched += 1;
        metrics::increment_counter!("mempool_txs_fetched_total", "pools" => summary.pools());
        if let Some(fee) = summary.fee {
            metrics::histogram!(
                "mempool_fee_per_action_zats",
                fee as f64 / f64::from(summary.logical_actions)
            );
        }

        let alerts = self.rules.on_tx(t, &summary);
        self.raise(alerts);
    }

    fn raise(&mut self, alerts: Vec<Alert>) {
        for alert in alerts {
            info!("alert: {}", alert.title);
            self.emit(
                "alert",
                serde_json::to_value(&alert).expect("an alert serializes"),
            );
            self.counts.alerts += 1;
            metrics::increment_counter!("mempool_alerts_total", "rule" => alert.rule);
        }
    }

    /// Asks the peer where its chain is, over the connection it already holds with us.
    fn ask_headers(&mut self, addr: SocketAddr, now: Instant) {
        let locator = self.chain.locator();
        let fresh = self
            .chain_moved
            .is_some_and(|moved| now.duration_since(moved) < CHAIN_FRESH);
        if locator.is_empty() || !fresh {
            return;
        }
        if let Some(peer) = self.connected.get_mut(&addr) {
            let hashes = locator.iter().map(|(_, hash)| *hash).collect();
            peer.last_headers = Some(now);
            peer.asked = Some((now, locator));
            let request = headers_request(hashes, peer.protocol_version);
            self.listener.send(addr, Message::GetHeaders(request));
        }
    }

    /// Logs the height read from a headers reply. Only a reply to a pending request is read.
    fn on_headers(&mut self, addr: SocketAddr, headers: Headers, now: Instant) {
        let Some(peer) = self.connected.get_mut(&addr) else {
            return;
        };
        let Some((sent, locator)) = peer.asked.take() else {
            return;
        };
        let found = chain::reply_height(&headers.headers, &locator);
        let (result, height) = match found {
            Height::At(height) => ("at", Some(height)),
            Height::AtMost(height) => ("at_most", Some(height)),
            Height::Unplaced => ("unplaced", None),
        };
        match found {
            Height::At(height) => (peer.height, peer.ceiling) = (Some((now, height)), None),
            Height::AtMost(height) => (peer.height, peer.ceiling) = (None, Some((now, height))),
            // An empty reply comes from a peer whose chain ends at a block we listed, so its
            // last position still holds and ages out by itself. Clearing it dropped the peer
            // from every count for a block, and the behind alert flapped.
            Height::Unplaced if headers.headers.is_empty() => {
                // Seen again now, so it stays fresh while the peer keeps answering.
                for position in [&mut peer.height, &mut peer.ceiling].into_iter().flatten() {
                    position.0 = now;
                }
            }
            // Unplaced headers may be another chain. The old height goes.
            Height::Unplaced => (peer.height, peer.ceiling) = (None, None),
        }
        metrics::increment_counter!("chain_headers_total", "result" => result);
        self.emit(
            "height",
            json!({
                "peer": addr,
                "height": height,
                "at_most": result == "at_most",
                "headers": headers.headers.len(),
                "ms": now.duration_since(sent).as_millis() as u64,
            }),
        );
    }

    fn check_headers(&mut self, now: Instant) {
        let every = Duration::from_secs(self.config.headers_poll_secs);
        let mut silent = Vec::new();
        let mut due = Vec::new();
        for (addr, peer) in self
            .connected
            .iter_mut()
            .filter(|(_, p)| p.ready_at.is_some())
        {
            if let Some((sent, _)) = &peer.asked {
                if now.duration_since(*sent) < HEADERS_REPLY {
                    continue;
                }
                // The position stays and ages out by itself. A Zebra peer exactly on a block
                // we listed may answer with silence, and clearing it here dropped a halted
                // peer from the counts each time the chain's distance hit a listed offset.
                peer.asked = None;
                silent.push(*addr);
            }
            if peer
                .last_headers
                .is_none_or(|last| now.duration_since(last) >= every)
            {
                due.push(*addr);
            }
        }
        for addr in silent {
            metrics::increment_counter!("chain_headers_total", "result" => "no_reply");
            self.emit("no_reply", json!({ "peer": addr }));
        }
        for addr in due {
            self.ask_headers(addr, now);
        }
    }

    fn poll(&mut self, addr: SocketAddr, now: Instant) {
        if let Some(peer) = self.connected.get_mut(&addr) {
            peer.last_poll = Some(now);
            peer.awaiting_snapshot = Some(now);
            self.listener.send(addr, Message::MemPool);
        }
    }

    /// Asks each ready fixed peer for its mempool. A fixed peer is the first to list the txs
    /// it sends, so its list comes often: Zebra gossips a new tx to a third of its peers and
    /// waits 7 s between batches, and a poll every 2 s is ahead of the gossip.
    fn poll_fixed(&mut self) {
        let now = Instant::now();
        let due: Vec<SocketAddr> = self
            .connected
            .iter()
            .filter(|(addr, p)| p.ready_at.is_some() && self.peers.is_fixed(**addr))
            .map(|(addr, _)| *addr)
            .collect();
        for addr in due {
            self.poll(addr, now);
        }
    }

    fn on_tick(&mut self) {
        let now = Instant::now();

        let listener = self.listener.clone();
        for addr in self.peers.due(now, |addr| listener.is_up(addr)) {
            self.listener.dial(addr);
        }

        let poll_every = Duration::from_secs(self.config.mempool_poll_secs);
        let due: Vec<SocketAddr> = self
            .connected
            .iter()
            .filter(|(addr, p)| p.ready_at.is_some() && !self.peers.is_fixed(**addr))
            .filter(|(_, p)| {
                p.last_poll
                    .is_none_or(|last| now.duration_since(last) >= poll_every)
            })
            .map(|(addr, _)| *addr)
            .collect();
        for addr in due {
            self.poll(addr, now);
        }

        self.check_headers(now);

        let timeout = Duration::from_secs(self.config.getdata_timeout_secs);
        let stale: Vec<String> = self
            .txs
            .iter()
            .filter(|(_, e)| {
                e.request
                    .is_some_and(|(_, at)| now.duration_since(at) >= timeout)
            })
            .map(|(wtxid, _)| wtxid.clone())
            .collect();
        for wtxid in stale {
            self.retry(&wtxid, now);
        }

        let peers = self.ready_peers();
        if peers > 0 {
            self.sweep_gone(now);
        }

        if now.duration_since(self.last_depth) >= DEPTH_INTERVAL {
            self.last_depth = now;
            self.sample_depth(now);
        }

        metrics::gauge!("mempool_peers_connected", peers as f64);
        // Set on every tick like the gauges beside it. A gauge idles out of the export after
        // five minutes, and news of the tip stops while the lookup servers are down. The last
        // tip stays up, so its halt is visible to the alert rules.
        if let Some(tip) = self.tip {
            metrics::gauge!("chain_tip_height", f64::from(tip));
        }
        self.export_peer_snapshots(now);
        // The thresholds, so the dashboard draws them from the config.
        let rules = self.rules.config();
        metrics::gauge!("mempool_under_floor_needed", rules.under_floor.count as f64);
        metrics::gauge!(
            "mempool_fee_floor_zats_per_action",
            rules.under_floor.zats_per_action as f64
        );
        metrics::gauge!(
            "mempool_large_tx_threshold_bytes",
            rules.large_tx.bytes as f64
        );
        let pressure = self.rules.pressure(Utc::now());
        metrics::gauge!("mempool_burst_top_count", pressure.burst_count as f64);
        // NaN leaves a gap in the dashboard while Burst can't fire yet.
        let needed = pressure.burst_needed.map_or(f64::NAN, |n| n as f64);
        metrics::gauge!("mempool_burst_top_needed", needed);
        metrics::gauge!(
            "mempool_under_floor_count",
            pressure.under_floor_count as f64
        );
        metrics::gauge!("mempool_largest_tx_bytes", pressure.largest_tx as f64);
        metrics::gauge!("mempool_txs_live", self.txs.len() as f64);
        if self
            .last_alive
            .is_none_or(|last| now.duration_since(last) >= ALIVE_INTERVAL)
        {
            self.last_alive = Some(now);
            self.alive("alive");
        }
    }

    fn sweep_gone(&mut self, now: Instant) {
        let gone_after = Duration::from_secs(self.config.gone_after_secs);
        let gone: Vec<String> = self
            .txs
            .iter()
            .filter(|(_, e)| now.duration_since(e.last_seen) >= gone_after)
            .map(|(wtxid, _)| wtxid.clone())
            .collect();
        self.recently_gone
            .retain(|_, (at, _)| now.duration_since(*at) < GONE_MEMORY);
        for wtxid in gone {
            let entry = self.txs.remove(&wtxid).expect("listed above");
            self.recently_gone.insert(wtxid.clone(), (now, entry.size));
            for peer in self.connected.values_mut() {
                peer.announced.remove(&wtxid);
                peer.fetches.settle(&wtxid);
            }
            self.emit(
                "gone",
                json!({
                    "txid": entry.ids.txid,
                    "wtxid": entry.ids.wtxid,
                    "secs": entry.last_seen.duration_since(entry.first_seen).as_secs(),
                    "peers": entry.announcers.len(),
                    "fetched": entry.size.is_some(),
                    "tip_height": self.tip,
                }),
            );
        }
    }

    /// Each ready peer's latest mempool count. A stale snapshot counts as empty, because
    /// Zebra doesn't answer `mempool` when its mempool is empty.
    fn export_peer_snapshots(&self, now: Instant) {
        let fresh = Duration::from_secs(self.config.mempool_poll_secs * 2);
        for (addr, peer) in self.connected.iter().filter(|(_, p)| p.ready_at.is_some()) {
            let count = peer
                .snapshot
                .filter(|s| now.duration_since(s.at) < fresh)
                .map_or(0, |s| s.count);
            metrics::gauge!(
                "mempool_peer_snapshot",
                count as f64,
                "peer" => addr.to_string(),
                "user_agent" => peer.user_agent.clone()
            );
            let fresh = POSITION_FRESH;
            // NaN leaves a gap while the peer's height is stale or unset.
            let height = peer
                .height
                .filter(|(at, _)| now.duration_since(*at) < fresh)
                .map_or(f64::NAN, |(_, height)| f64::from(height));
            metrics::gauge!(
                "chain_peer_height",
                height,
                "peer" => addr.to_string(),
                "user_agent" => peer.user_agent.clone()
            );
            // A full reply gives a ceiling in place of a height. A peer far behind answers
            // that way, so this gauge keeps it in the counts while it stays behind.
            let ceiling = peer
                .ceiling
                .filter(|(at, _)| now.duration_since(*at) < fresh)
                .map_or(f64::NAN, |(_, height)| f64::from(height));
            metrics::gauge!(
                "chain_peer_height_at_most",
                ceiling,
                "peer" => addr.to_string(),
                "user_agent" => peer.user_agent.clone()
            );
            metrics::gauge!(
                "chain_peer_start_height",
                f64::from(peer.start_height),
                "peer" => addr.to_string(),
                "user_agent" => peer.user_agent.clone()
            );
        }
    }

    /// Samples the median peer's mempool, and the bytes of all fetched live txs.
    fn sample_depth(&self, now: Instant) {
        let fresh = Duration::from_secs(self.config.mempool_poll_secs * 2);
        let (count, peer_bytes) = median_depth(
            self.connected.values().filter_map(|p| p.snapshot),
            now,
            fresh,
        );
        let bytes: u64 = self
            .txs
            .values()
            .filter_map(|e| e.size)
            .map(|s| s as u64)
            .sum();
        metrics::gauge!("mempool_snapshot_median", count as f64);
        metrics::gauge!("mempool_snapshot_median_bytes", peer_bytes as f64);
        metrics::gauge!("mempool_live_bytes", bytes as f64);
    }

    fn alive(&mut self, event: &'static str) {
        let fields = json!({
            "peers": self.ready_peers(),
            "targets": self.peers.targets().len(),
            "txs_live": self.txs.len(),
            "seen": self.counts.seen,
            "fetched": self.counts.fetched,
            "undecoded": self.counts.undecoded,
            "alerts": self.counts.alerts,
        });
        info!("{event}: {fields}");
        self.emit(event, fields);
    }
}

/// Zebra and Zakura drop a peer that asks with a version other than the negotiated one.
fn headers_request(hashes: Vec<Hash>, theirs: u32) -> LocatorHashes {
    LocatorHashes {
        version: ProtocolVersion(theirs.min(NU8_PROTOCOL_VERSION)),
        ..LocatorHashes::new(hashes, Hash::zeroed())
    }
}

#[cfg(test)]
mod tests {
    use pea2pea::protocols::Reading;
    use ziggurat_zcash::protocol::payload::{
        block::{Block, Header},
        VarStr, Version,
    };

    use super::*;

    #[test]
    fn one_backlog_moves_no_median() {
        let now = Instant::now();
        let at = |count, bytes| Snapshot {
            at: now,
            count,
            bytes,
        };
        let mut snapshots = vec![at(40, 1_000_000); 4];
        snapshots.push(at(1_300, 9_000_000));
        // A stale snapshot is left out.
        snapshots.push(Snapshot {
            at: now - Duration::from_secs(600),
            count: 5_000,
            bytes: 50_000_000,
        });
        let fresh = Duration::from_secs(120);
        assert_eq!(
            median_depth(snapshots.into_iter(), now, fresh),
            (40, 1_000_000)
        );
        assert_eq!(median_depth(std::iter::empty(), now, fresh), (0, 0));
    }

    #[tokio::test]
    async fn replay_800_zat_burst() {
        let fixture = include_str!("testdata/burst-800zat.ndjson");
        let lines = fixture.lines().map(|l| Ok(l.to_owned()));
        let alerts = replay_alerts(&Config::default(), lines, &Replay::default())
            .await
            .unwrap();
        let rules: Vec<_> = alerts.iter().map(|(_, a)| a.rule).collect();
        assert_eq!(rules, ["under_floor", "burst"]);
    }

    const A: &str = "192.0.2.1:8233";
    const B: &str = "192.0.2.2:8233";

    fn addr(peer: &str) -> SocketAddr {
        peer.parse().unwrap()
    }

    /// A core with an empty peer list, and the dir of the events it logs.
    fn core(name: &str) -> (Core, PathBuf) {
        core_with(name, Config::default())
    }

    fn core_with(name: &str, config: Config) -> (Core, PathBuf) {
        let dir = std::env::temp_dir().join(format!("mempool-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (events, _) = mpsc::unbounded_channel();
        let listener = Listener::new("/test/".into(), 1, events, wire::WireLog::off());
        let log = EventLog::open(&dir).unwrap();
        let seen = SeenToday::load(&dir, Utc::now()).unwrap();
        let rules = Rules::new(config.rules, Utc::now());
        let core = Core::new(config.listener, listener, Vec::new(), log, seen, rules);
        (core, dir)
    }

    fn tx_inv(core: &mut Core, peer: &str, id: u8) {
        let inv = Inv::new(vec![InvHash::Tx(Hash::new([id; 32]))]);
        core.on_node_event(NodeEvent::Message(addr(peer), Message::Inv(inv)));
    }

    #[tokio::test]
    async fn a_fixed_peer_logs_its_first_listing_of_each_tx() {
        let mut config = Config::default();
        config.listener.fixed_peers = vec![addr(A)];
        let (mut core, dir) = core_with("fixed", config);
        up(&mut core, A);
        up(&mut core, B);
        // B gossips two txs first. Then both peers answer a mempool poll with them.
        tx_inv(&mut core, B, 1);
        tx_inv(&mut core, B, 2);
        for peer in [A, B] {
            core.poll(addr(peer), Instant::now());
            let inv = Inv::new(vec![
                InvHash::Tx(Hash::new([1; 32])),
                InvHash::Tx(Hash::new([2; 32])),
            ]);
            core.on_node_event(NodeEvent::Message(addr(peer), Message::Inv(inv)));
        }
        // The fixed peer polls on its own clock, and its tick polls no other peer.
        core.poll_fixed();
        assert!(core.connected[&addr(A)].awaiting_snapshot.is_some());
        assert!(core.connected[&addr(B)].awaiting_snapshot.is_none());

        let seen = logged(&dir, "seen");
        let peers: Vec<&str> = seen.iter().map(|e| e["peer"].as_str().unwrap()).collect();
        assert_eq!(peers, [B, B, A, A]);
        assert!(seen[2..].iter().all(|e| e["src"] == "mempool"));
        // Only the other peer's snapshots log.
        let snapshots = logged(&dir, "snapshot");
        assert!(!snapshots.is_empty());
        assert!(snapshots.iter().all(|e| e["peer"] == B));
    }

    fn logged(dir: &Path, event: &str) -> Vec<Value> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "ndjson") {
                out.extend(
                    read_lines(&path)
                        .unwrap()
                        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap()),
                );
            }
        }
        out.retain(|line| line["event"] == event);
        out
    }

    fn version(start_height: i32) -> Version {
        let mut version = Version::new(addr(A), addr(B)).with_version(170_150);
        version.user_agent = VarStr("/Zebra:6.4.1/".into());
        version.start_height = start_height;
        version
    }

    fn up(core: &mut Core, peer: &str) {
        core.on_node_event(NodeEvent::Version(addr(peer), version(3_600_000)));
        core.on_node_event(NodeEvent::Ready(addr(peer)));
    }

    fn announce(core: &mut Core, peer: &str, blocks: &[u16]) {
        let hashes = blocks.iter().map(|n| {
            let mut hash = [0; 32];
            hash[..2].copy_from_slice(&n.to_be_bytes());
            InvHash::Block(Hash::new(hash))
        });
        let inv = Inv::new(hashes.collect());
        core.on_node_event(NodeEvent::Message(addr(peer), Message::Inv(inv)));
    }

    #[tokio::test]
    async fn one_inv_of_several_blocks_keeps_the_cap() {
        let (mut core, _dir) = core("block-cap");
        up(&mut core, A);
        // Up to one block short of the cap, then invs of several blocks past it.
        let mut next = 0u16;
        while core.connected[&addr(A)].blocks.len() < BLOCKS_KEPT - 1 {
            let room =
                (BLOCKS_KEPT - 1 - core.connected[&addr(A)].blocks.len()).min(BLOCKS_PER_INV);
            let blocks: Vec<u16> = (next..next + room as u16).collect();
            next += room as u16;
            announce(&mut core, A, &blocks);
        }
        for _ in 0..3 {
            let blocks: Vec<u16> = (next..next + 5).collect();
            next += 5;
            announce(&mut core, A, &blocks);
            assert_eq!(core.connected[&addr(A)].blocks.len(), BLOCKS_KEPT);
        }
    }

    #[tokio::test]
    async fn peer_up_says_what_the_handshake_said() {
        let (mut core, dir) = core("handshake");
        up(&mut core, A);
        let events = logged(&dir, "peer_up");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["user_agent"], "/Zebra:6.4.1/");
        assert_eq!(events[0]["start_height"], 3_600_000);
        assert_eq!(events[0]["protocol_version"], 170_150);
    }

    #[tokio::test]
    async fn a_failed_connect_is_an_event() {
        let (mut core, dir) = core("failed");
        core.on_node_event(NodeEvent::ConnectFailed(addr(A), "refused".into()));
        let events = logged(&dir, "connect_failed");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["peer"], A);
        assert_eq!(events[0]["reason"], "refused");
    }

    #[tokio::test]
    async fn a_failed_dial_and_a_drop_both_free_the_peer() {
        let (mut core, _dir) = core("freed");
        let wait = Duration::from_secs(300);
        core.peers = PeerSet::new(vec![addr(A), addr(B)], 2, wait, 9);
        let t0 = Instant::now();
        assert_eq!(core.peers.due(t0, |_| false), [addr(A), addr(B)]);
        let later = t0 + wait * 2;
        assert!(core.peers.due(later, |_| false).is_empty());
        core.on_node_event(NodeEvent::ConnectFailed(addr(A), "refused".into()));
        core.on_node_event(NodeEvent::Disconnected(addr(B)));
        assert!(core.peers.due(t0 + wait, |_| false).is_empty());
        assert_eq!(core.peers.due(later, |_| false), [addr(A), addr(B)]);
    }

    #[tokio::test]
    async fn a_drop_reported_twice_is_one_drop() {
        let (mut core, dir) = core("twice");
        let wait = Duration::from_secs(300);
        core.peers = PeerSet::new(vec![addr(A), addr(B)], 1, wait, 1);
        core.peers.due(Instant::now(), |_| false);
        up(&mut core, A);
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        assert_eq!(logged(&dir, "peer_down").len(), 1);
        assert!(logged(&dir, "turned_away").is_empty());
        core.peers.due(Instant::now(), |_| false);
        assert_eq!(core.peers.targets(), [addr(A)]);
    }

    #[tokio::test]
    async fn a_drop_before_verack_is_an_event() {
        let (mut core, dir) = core("early");
        core.on_node_event(NodeEvent::Version(addr(A), version(1)));
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        // This one took the connection and closed it before its version.
        core.peers = PeerSet::new(vec![addr(B)], 1, Duration::from_secs(300), 9);
        core.peers.due(Instant::now(), |_| false);
        core.on_node_event(NodeEvent::Disconnected(addr(B)));
        let events = logged(&dir, "turned_away");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["start_height"], 1);
        assert_eq!(events[1]["start_height"], Value::Null);
        assert!(logged(&dir, "peer_down").is_empty());
    }

    #[tokio::test]
    async fn a_block_logs_once_per_peer_in_display_order() {
        let (mut core, dir) = core("blocks");
        up(&mut core, A);
        up(&mut core, B);
        announce(&mut core, A, &[0xab]);
        tokio::time::sleep(Duration::from_millis(30)).await;
        announce(&mut core, B, &[0xab]);
        announce(&mut core, B, &[0xab]);
        let events = logged(&dir, "block");
        assert_eq!(events.len(), 2);
        assert!(events[0]["hash"].as_str().unwrap().ends_with("ab00"));
        assert_eq!(events[0]["peer"], A);
        assert_eq!(events[0]["after_ms"], 0);
        assert_eq!(events[1]["peer"], B);
        assert!(events[1]["after_ms"].as_u64().unwrap() >= 30);
        assert!(logged(&dir, "seen").is_empty());
    }

    #[tokio::test]
    async fn after_ms_counts_from_the_first_peer_of_that_block() {
        const C: &str = "192.0.2.3:8233";
        let (mut core, dir) = core("first");
        for peer in [A, B, C] {
            up(&mut core, peer);
        }
        announce(&mut core, A, &[1]);
        tokio::time::sleep(Duration::from_millis(30)).await;
        announce(&mut core, B, &[1]);
        tokio::time::sleep(Duration::from_millis(30)).await;
        announce(&mut core, C, &[1, 2]);
        let after: Vec<u64> = logged(&dir, "block")
            .iter()
            .map(|e| e["after_ms"].as_u64().unwrap())
            .collect();
        assert!(after[2] >= 60, "{after:?}");
        assert_eq!(after[3], 0);
    }

    /// This thread's value of a metric, by name and an optional `peer` label.
    fn metric(name: &str, peer: Option<&str>) -> Option<metrics_util::debugging::DebugValue> {
        use metrics_util::debugging::{DebuggingRecorder, Snapshotter};
        // Per-thread, so each test reads its own metrics. Only the first install in the binary succeeds.
        let _ = DebuggingRecorder::per_thread().install();
        Snapshotter::current_thread_snapshot()?
            .into_vec()
            .into_iter()
            .find(|(key, ..)| {
                let key = key.key();
                key.name() == name
                    && peer
                        .is_none_or(|p| key.labels().any(|l| l.key() == "peer" && l.value() == p))
            })
            .map(|(.., value)| value)
    }

    fn gauge(name: &str, peer: Option<&str>) -> Option<f64> {
        match metric(name, peer)? {
            metrics_util::debugging::DebugValue::Gauge(value) => Some(value.into_inner()),
            _ => None,
        }
    }

    fn counter(name: &str) -> u64 {
        match metric(name, None) {
            Some(metrics_util::debugging::DebugValue::Counter(value)) => value,
            _ => 0,
        }
    }

    #[tokio::test]
    async fn the_tip_is_exported_on_every_tick_so_a_dead_lookup_leaves_it_up() {
        metric("", None); // installs the recorder before the core's first record
        let (mut core, dir) = core("tip-gauge");
        // Gauges idle out of the export after five minutes, and news of the tip stops when
        // the lookup servers do. The tick keeps the last tip up for the alert rules.
        core.tip = Some(3_615_241);
        core.on_tick();
        assert_eq!(gauge("chain_tip_height", None), Some(3_615_241.0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_ceiling_is_exported_so_a_peer_far_behind_stays_counted() {
        metric("", None);
        let (mut core, dir) = core("ceiling-gauge");
        let headers = chain::full_reply();
        up(&mut core, A);
        core.on_chain(ChainNews::Blocks {
            blocks: vec![(900, Hash::zeroed()), (500, headers[0].prev_block)],
            reset: false,
        });
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers);
        core.on_tick();
        assert_eq!(gauge("chain_peer_height_at_most", Some(A)), Some(899.0));
        assert!(gauge("chain_peer_height", Some(A)).unwrap().is_nan());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_silent_peer_keeps_its_position_through_a_long_block_gap() {
        metric("", None);
        let (mut core, dir) = core("position-fresh");
        let headers = chain::full_reply();
        up(&mut core, A);
        core.on_chain(ChainNews::Blocks {
            blocks: vec![(900, Hash::zeroed()), (500, headers[0].prev_block)],
            reset: false,
        });
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers);
        let ceiling = &mut core.connected.get_mut(&addr(A)).unwrap().ceiling;
        ceiling.as_mut().unwrap().0 = Instant::now() - Duration::from_secs(250);
        core.on_tick();
        assert_eq!(gauge("chain_peer_height_at_most", Some(A)), Some(899.0));
        let ceiling = &mut core.connected.get_mut(&addr(A)).unwrap().ceiling;
        ceiling.as_mut().unwrap().0 = Instant::now() - POSITION_FRESH;
        core.on_tick();
        assert!(gauge("chain_peer_height_at_most", Some(A))
            .unwrap()
            .is_nan());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_block_counts_as_confirmed_once_when_a_second_peer_announces_it() {
        const C: &str = "192.0.2.3:8233";
        metric("", None);
        let (mut core, dir) = core("confirmed");
        for peer in [A, B, C] {
            up(&mut core, peer);
        }
        // The count stays at 0 for one peer alone, whatever it invents.
        announce(&mut core, A, &[0x01]);
        announce(&mut core, A, &[0x02]);
        announce(&mut core, A, &[0x03]);
        assert_eq!(counter("chain_blocks_confirmed_total"), 0);
        announce(&mut core, B, &[0x02]);
        assert_eq!(counter("chain_blocks_confirmed_total"), 1);
        announce(&mut core, C, &[0x02]);
        assert_eq!(counter("chain_blocks_confirmed_total"), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_second_version_or_verack_on_one_session_changes_nothing() {
        let (mut core, dir) = core("repeat-handshake");
        up(&mut core, A);
        announce(&mut core, A, &[0x01]);
        let ready_at = core.connected[&addr(A)].ready_at;
        // A peer could repeat its handshake to reset its block cap and log peer_up over and over.
        core.on_node_event(NodeEvent::Version(addr(A), version(1)));
        core.on_node_event(NodeEvent::Ready(addr(A)));
        let peer = &core.connected[&addr(A)];
        assert_eq!(peer.start_height, 3_600_000);
        assert_eq!(peer.blocks.len(), 1);
        assert_eq!(peer.ready_at, ready_at);
        assert_eq!(logged(&dir, "peer_up").len(), 1);
    }

    #[tokio::test]
    async fn two_ports_of_one_host_cannot_confirm_a_block() {
        const A2: &str = "192.0.2.1:8234";
        metric("", None);
        let (mut core, dir) = core("confirmed-hosts");
        for peer in [A, A2, B] {
            up(&mut core, peer);
        }
        let before = counter("chain_blocks_confirmed_total");
        announce(&mut core, A, &[0x07]);
        announce(&mut core, A2, &[0x07]);
        assert_eq!(counter("chain_blocks_confirmed_total"), before);
        announce(&mut core, B, &[0x07]);
        assert_eq!(counter("chain_blocks_confirmed_total"), before + 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn an_old_block_named_again_by_one_peer_confirms_nothing() {
        // A peer's own list holds 200 blocks, hours of them for a Zebra peer, and the confirmed
        // memory holds the last 200 confirmed. A block can leave the second and still sit in the
        // first, so one peer replaying it would move the counter and hide a stall.
        metric("", None);
        let (mut core, dir) = core("confirmed-fresh");
        for peer in [A, B] {
            up(&mut core, peer);
        }
        announce(&mut core, A, &[0x21, 0x22]);
        let old = Instant::now() - CONFIRM_WINDOW;
        core.connected.get_mut(&addr(A)).unwrap().blocks[0].1 = old;
        let before = counter("chain_blocks_confirmed_total");
        announce(&mut core, B, &[0x21]);
        assert_eq!(counter("chain_blocks_confirmed_total"), before); // first heard too long ago
        announce(&mut core, B, &[0x22]);
        assert_eq!(counter("chain_blocks_confirmed_total"), before + 1); // a fresh one still counts
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn an_empty_reply_keeps_the_last_position_and_refreshes_its_time() {
        let (mut core, _dir) = core("unplaced-keeps");
        let headers = sampled(&mut core);
        up(&mut core, A);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[1..2]);
        let placed = core.connected[&addr(A)].height;
        assert!(placed.is_some());
        // A peer whose tip is exactly a block we listed sends an empty reply. Clearing its
        // height there would take it out of every count for that one block, and the behind
        // alert would flap.
        core.ask_headers(addr(A), Instant::now());
        tokio::time::sleep(Duration::from_millis(5)).await;
        reply(&mut core, A, &[]);
        // The same height, seen again now. The peer answered, so it is still there.
        let kept = core.connected[&addr(A)].height.unwrap();
        assert_eq!(kept.1, placed.unwrap().1);
        assert!(kept.0 > placed.unwrap().0);
    }

    #[tokio::test]
    async fn a_version_that_arrives_after_its_drop_leaves_no_phantom_peer() {
        let (mut core, dir) = core("phantom");
        // pea2pea can report the drop before the messages the peer sent just ahead of it.
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        core.on_node_event(NodeEvent::Version(addr(A), version(3_600_000)));
        core.on_node_event(NodeEvent::Ready(addr(A)));
        assert!(core.connected.is_empty());
        assert!(logged(&dir, "peer_up").is_empty());
    }

    #[tokio::test]
    async fn a_user_agent_is_cut_to_a_sane_length() {
        let (mut core, dir) = core("long-agent");
        let mut long = version(3_600_000);
        long.user_agent = VarStr("x".repeat(100_000));
        core.on_node_event(NodeEvent::Version(addr(A), long));
        core.on_node_event(NodeEvent::Ready(addr(A)));
        assert_eq!(core.connected[&addr(A)].user_agent.len(), USER_AGENT_KEPT);
        assert_eq!(
            logged(&dir, "peer_up")[0]["user_agent"]
                .as_str()
                .unwrap()
                .len(),
            USER_AGENT_KEPT
        );
    }

    #[tokio::test]
    async fn a_block_is_confirmed_once_even_if_its_first_announcer_leaves() {
        const C: &str = "192.0.2.3:8233";
        metric("", None);
        let (mut core, dir) = core("confirmed-once");
        for peer in [A, B, C] {
            up(&mut core, peer);
        }
        let before = counter("chain_blocks_confirmed_total");
        announce(&mut core, A, &[0x09]);
        announce(&mut core, B, &[0x09]);
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        announce(&mut core, C, &[0x09]);
        assert_eq!(counter("chain_blocks_confirmed_total"), before + 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_dropped_peers_gauges_go_to_nan_at_once() {
        metric("", None);
        let (mut core, dir) = core("drop-gauges");
        let headers = sampled(&mut core);
        up(&mut core, A);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[1..2]);
        core.on_tick();
        assert_eq!(gauge("chain_peer_height", Some(A)), Some(101.0));
        // The export keeps a gauge's last value for five minutes, so a peer that has gone
        // is set to NaN and leaves the counts at once. An old ceiling would count it as
        // behind.
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        for name in [
            "chain_peer_height",
            "chain_peer_height_at_most",
            "chain_peer_start_height",
        ] {
            assert!(gauge(name, Some(A)).unwrap().is_nan(), "{name}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_peer_that_drops_with_a_request_pending_is_one_no_reply() {
        let (mut core, dir) = core("dropped-request");
        let headers = sampled(&mut core);
        up(&mut core, A);
        up(&mut core, B);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[1..2]);
        core.ask_headers(addr(B), Instant::now());
        // A answered and B's request is still pending. Both drop, and B's request alone
        // counts as a no_reply.
        core.on_node_event(NodeEvent::Disconnected(addr(A)));
        core.on_node_event(NodeEvent::Disconnected(addr(B)));
        let silent = logged(&dir, "no_reply");
        assert_eq!(silent.len(), 1);
        assert_eq!(silent[0]["peer"], B);
        assert_eq!(silent[0]["dropped"], true);
    }

    /// The first testnet headers, with the first one sampled at height 100.
    fn sampled(core: &mut Core) -> Vec<Header> {
        let headers: Vec<Header> = Block::initial_testnet_blocks()
            .into_iter()
            .map(|b| b.header)
            .collect();
        let blocks = vec![(100, headers[0].double_sha256().unwrap())];
        core.on_chain(ChainNews::Blocks {
            blocks,
            reset: false,
        });
        headers
    }

    fn reply(core: &mut Core, peer: &str, headers: &[Header]) {
        let message = Message::Headers(Headers::new(headers.to_vec()));
        core.on_node_event(NodeEvent::Message(addr(peer), message));
    }

    #[test]
    fn a_headers_request_carries_the_negotiated_version() {
        let version = |theirs| headers_request(Vec::new(), theirs).version.0;
        assert_eq!(version(NU8_PROTOCOL_VERSION), NU8_PROTOCOL_VERSION);
        assert_eq!(version(170_190), 170_190);
        assert_eq!(version(170_160), 170_160);
        assert_eq!(version(NU8_PROTOCOL_VERSION + 10), NU8_PROTOCOL_VERSION);
    }

    #[tokio::test]
    async fn a_headers_reply_is_a_height_event_once() {
        let (mut core, dir) = core("headers");
        let headers = sampled(&mut core);
        up(&mut core, A);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[1..4]);
        reply(&mut core, A, &headers[1..3]);
        let events = logged(&dir, "height");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["peer"], A);
        assert_eq!(events[0]["height"], 103);
        assert_eq!(events[0]["at_most"], false);
        assert_eq!(core.connected[&addr(A)].height.unwrap().1, 103);
    }

    #[tokio::test]
    async fn a_reply_we_cannot_place_gives_no_height() {
        let (mut core, dir) = core("unplaced");
        let headers = sampled(&mut core);
        up(&mut core, A);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[1..4]);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[3..5]);
        let events = logged(&dir, "height");
        assert_eq!(events[1]["height"], Value::Null);
        assert_eq!(core.connected[&addr(A)].height, None);
    }

    #[tokio::test]
    async fn a_ready_peer_is_asked_every_interval() {
        let (mut core, _dir) = core("asked");
        up(&mut core, A);
        core.on_tick();
        // The locator is empty until the first sample comes.
        assert!(core.connected[&addr(A)].asked.is_none());
        let headers = sampled(&mut core);
        core.on_node_event(NodeEvent::Version(addr(B), version(1)));
        core.on_tick();
        assert!(core.connected[&addr(A)].asked.is_some());
        assert!(core.connected[&addr(B)].asked.is_none());
        reply(&mut core, A, &headers[1..2]);
        core.on_tick();
        assert!(core.connected[&addr(A)].asked.is_none());
        let interval = Duration::from_secs(core.config.headers_poll_secs);
        core.connected.get_mut(&addr(A)).unwrap().last_headers = Some(Instant::now() - interval);
        core.on_tick();
        assert!(core.connected[&addr(A)].asked.is_some());
    }

    #[tokio::test]
    async fn an_unanswered_request_is_one_event() {
        let (mut core, dir) = core("silent");
        let headers = sampled(&mut core);
        up(&mut core, A);
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers[1..2]);
        core.ask_headers(addr(A), Instant::now() - HEADERS_REPLY + TICK);
        core.on_tick();
        assert!(logged(&dir, "no_reply").is_empty());
        let peer = core.connected.get_mut(&addr(A)).unwrap();
        peer.asked.as_mut().unwrap().0 = Instant::now() - HEADERS_REPLY;
        core.on_tick();
        core.on_tick();
        assert_eq!(logged(&dir, "no_reply").len(), 1);
        // The last position stays through silence and ages out by itself after POSITION_FRESH.
        assert_eq!(core.connected[&addr(A)].height.map(|(_, h)| h), Some(101));
        // A reply that comes after that is ignored.
        reply(&mut core, A, &headers[1..2]);
        assert_eq!(logged(&dir, "height").len(), 1);
    }

    #[tokio::test]
    async fn blocks_come_all_or_none() {
        let block = |h: u32| async move {
            if h == 93 {
                Err("down".to_owned())
            } else {
                Ok(Hash::zeroed())
            }
        };
        assert_eq!(fetch_blocks(&[100, 93], block).await, None);
        let found = fetch_blocks(&[100, 98], block).await.unwrap();
        assert_eq!(found, [(100, Hash::zeroed()), (98, Hash::zeroed())]);
    }

    #[tokio::test]
    async fn a_poll_follows_only_an_agreed_tip() {
        let (news, mut received) = mpsc::unbounded_channel();
        let mut tips = Tips::default();
        let up = |_: u32| async { Ok(Hash::zeroed()) };
        let mut polled = |answers: &'static [u32], block_up: bool| {
            // Each poll ends at once, so `now_or_never` returns it.
            let poll = async {
                if block_up {
                    on_tips(&mut tips, answers, 3, &news, up).await;
                } else {
                    on_tips(&mut tips, answers, 3, &news, |_| async {
                        Err("down".to_owned())
                    })
                    .await;
                }
            };
            futures_util::FutureExt::now_or_never(poll).expect("the poll ends at once");
            let mut got = Vec::new();
            while let Ok(item) = received.try_recv() {
                got.push(match item {
                    ChainNews::Tip(tip) => (tip, None),
                    ChainNews::Blocks { blocks, reset } => (blocks[0].0, Some(reset)),
                });
            }
            got
        };
        assert_eq!(polled(&[], true), []);
        // They disagree, so the tip for `gone` is the only news.
        assert_eq!(polled(&[3_000_000, 3_600_000], true), [(3_000_000, None)]);
        let agree: &[u32] = &[3_600_000, 3_600_000, 3_000_000];
        assert_eq!(polled(agree, false), [(3_600_000, None)]);
        let first = [(3_600_000, None), (3_599_997, Some(true))];
        assert_eq!(polled(agree, true), first);
        let next = [(3_600_000, None), (3_599_997, Some(false))];
        assert_eq!(polled(agree, true), next);
    }

    fn news(core: &mut Core, heights: &[u32], reset: bool) {
        let blocks = heights
            .iter()
            .map(|h| (*h, Hash::new([*h as u8; 32])))
            .collect();
        core.on_chain(ChainNews::Blocks { blocks, reset });
    }

    #[tokio::test]
    async fn a_reset_drops_the_earlier_samples() {
        let (mut core, _dir) = core("reset");
        news(&mut core, &[100, 90], false);
        news(&mut core, &[50], true);
        let heights: Vec<u32> = core.chain.locator().iter().map(|b| b.0).collect();
        assert_eq!(heights, [50]);
    }

    #[tokio::test]
    async fn no_peer_is_asked_with_old_blocks() {
        let (mut core, _dir) = core("stale");
        up(&mut core, A);
        news(&mut core, &[100], false);
        let stale = Instant::now() + CHAIN_FRESH;
        core.ask_headers(addr(A), stale);
        assert!(core.connected[&addr(A)].asked.is_none());
        // The same block again, as from a stuck server, leaves `chain_moved` as it was.
        let before = core.chain_moved;
        news(&mut core, &[100], false);
        assert_eq!(core.chain_moved, before);
        news(&mut core, &[101], false);
        assert!(core.chain_moved > before);
        // A block under one that is too high is news.
        news(&mut core, &[200], false);
        let before = core.chain_moved;
        news(&mut core, &[102], false);
        assert!(core.chain_moved > before);
        // So is a jump to a lower tip.
        let before = core.chain_moved;
        news(&mut core, &[50], true);
        assert!(core.chain_moved > before);
        core.ask_headers(addr(A), Instant::now());
        assert!(core.connected[&addr(A)].asked.is_some());
    }

    #[tokio::test]
    async fn a_ceiling_is_marked_and_is_no_height() {
        let (mut core, dir) = core("ceiling");
        let headers = chain::full_reply();
        up(&mut core, A);
        core.on_chain(ChainNews::Blocks {
            blocks: vec![(900, Hash::zeroed()), (500, headers[0].prev_block)],
            reset: false,
        });
        core.ask_headers(addr(A), Instant::now());
        reply(&mut core, A, &headers);
        let events = logged(&dir, "height");
        assert_eq!(events[0]["height"], 899);
        assert_eq!(events[0]["at_most"], true);
        assert_eq!(events[0]["headers"], 160);
        assert_eq!(core.connected[&addr(A)].height, None);
    }

    #[tokio::test]
    async fn a_headers_message_reaches_the_core() {
        let (events, mut received) = mpsc::unbounded_channel();
        let listener = Listener::new("/test/".into(), 1, events, wire::WireLog::off());
        let message = Message::Headers(Headers::empty());
        Reading::process_message(&listener, addr(A), message)
            .await
            .unwrap();
        let event = received.try_recv().unwrap();
        assert!(matches!(event, NodeEvent::Message(_, Message::Headers(_))));
    }

    #[tokio::test]
    async fn a_peer_logs_its_fill_of_blocks_and_waits_a_minute() {
        let (mut core, dir) = core("fill");
        up(&mut core, A);
        let blocks: Vec<u16> = (0..BLOCKS_KEPT as u16 + 5).collect();
        for chunk in blocks.chunks(BLOCKS_PER_INV) {
            announce(&mut core, A, chunk);
        }
        assert_eq!(logged(&dir, "block").len(), BLOCKS_KEPT);
        let peer = core.connected.get_mut(&addr(A)).unwrap();
        peer.blocks[0].1 = Instant::now() - BLOCKS_WINDOW;
        announce(&mut core, A, &[9_000, 9_001]);
        assert_eq!(logged(&dir, "block").len(), BLOCKS_KEPT + 1);
        assert_eq!(core.connected[&addr(A)].blocks.len(), BLOCKS_KEPT);
    }

    #[tokio::test]
    async fn a_flood_of_blocks_costs_only_the_peer_that_sent_it() {
        let (mut core, dir) = core("flood");
        up(&mut core, A);
        up(&mut core, B);
        announce(&mut core, A, &[7]);
        let flood: Vec<u16> = (1_000..2_000).collect();
        for chunk in flood.chunks(BLOCKS_PER_INV + 10) {
            announce(&mut core, B, chunk);
        }
        announce(&mut core, B, &flood[..BLOCKS_PER_INV + 10]);
        assert_eq!(core.connected[&addr(B)].blocks.len(), BLOCKS_KEPT);
        // A's block is still known as A's.
        announce(&mut core, A, &[7]);
        let from_a = logged(&dir, "block")
            .iter()
            .filter(|e| e["peer"] == A)
            .count();
        assert_eq!(from_a, 1);
    }

    #[tokio::test]
    async fn an_inv_keeps_its_first_blocks_only() {
        let (mut core, dir) = core("cap");
        up(&mut core, A);
        announce(&mut core, A, &(0..500).collect::<Vec<u16>>());
        assert_eq!(logged(&dir, "block").len(), BLOCKS_PER_INV);
        // Blocks from a peer before its verack are ignored.
        core.on_node_event(NodeEvent::Version(addr(B), version(1)));
        announce(&mut core, B, &[9_999]);
        assert!(logged(&dir, "block").iter().all(|e| e["peer"] == A));
    }
}
