//! The two-week count of zero-indexer migrations, a check on the totals on shieldedlabs.net.
//!
//! The zero-indexer hub sends every batch member to Shielded Labs' hub indexer, and only the
//! hub reaches that indexer. So a tx whose first announcement came from the Zebra beside the
//! indexer (`[zero_indexer] hub_peer`), close to a flush block, is a hub member. The count
//! takes the members the chain mined and sorts them by the pool their value left.
//!
//! Only totals leave a run. The state file and the site's data file hold cumulative counts,
//! and no txid is written anywhere. Never add a per-day or per-batch figure: at today's batch
//! sizes it would say how many txs shared a batch.

use std::{
    collections::{HashMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
};

use chrono::{Datelike, Duration as Days, NaiveDate, NaiveTime, Weekday};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{info, warn};

use crate::{config::ZeroIndexerConfig, lookup::ChainBlock};

/// Blocks fetched before the first counted block, so a member mined there finds its flush.
pub const LOOKBACK: u32 = 120;
/// The last counted block must be this deep, so a reorg cannot change the count.
pub const CONFIRMATIONS: u32 = 10;
/// Blocks per GetBlockRange call.
pub const RANGE: u32 = 1_000;
/// Width of a bucket in the `--measure` histogram, and its span.
const LAG_BUCKET: i64 = 5;
const LAG_SPAN: i64 = 120;

/// The running totals, kept between runs on the metrics VPS.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct State {
    /// The first day counted.
    pub since: NaiveDate,
    /// The last day counted, a Sunday. `None` before the first run.
    pub as_of: Option<NaiveDate>,
    /// The last block counted.
    pub height: u32,
    pub sapling: u64,
    pub orchard: u64,
    /// Members with neither shape, or whose `tx` event is missing. Not published; the
    /// two-week check against the indexer's SendTransaction counter uses it.
    pub other: u64,
}

impl State {
    /// A state that starts counting at `start_height`, the first block of `since`.
    pub fn new(since: NaiveDate, start_height: u32) -> Self {
        Self {
            since,
            as_of: None,
            height: start_height.saturating_sub(1),
            sapling: 0,
            orchard: 0,
            other: 0,
        }
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        match fs::read_to_string(path) {
            Ok(text) => Ok(Some(serde_json::from_str(&text)?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Writes the file whole, by a rename, so a crash leaves the old one.
    pub fn save(&self, path: &Path) -> io::Result<()> {
        write_whole(path, &(serde_json::to_string_pretty(self)? + "\n"))
    }

    /// The site's `data/zero_indexer.yaml`, comments and all.
    pub fn site_yaml(&self) -> String {
        let as_of = self.as_of.map(|d| d.to_string()).unwrap_or_default();
        format!(
            "\
# Migrations protected by zero-indexer, shown on /zero/zero-indexer/ once the total reaches 100.
# One total since `since`, counted from Shielded Labs' hub-indexer: transactions the zero-indexer hub
# published that were mined and that moved value out of the Sapling or Orchard pool.
# Update every two weeks, for the two weeks that end Sunday 23:59 UTC. Change only `migrations`,
# `height` and `asOf`. Never add per-day, per-pool or per-batch figures: at today's batch sizes they
# would show how many transactions shared a batch.
since: \"{since}\"  # first day counted, YYYY-MM-DD
asOf: \"{as_of}\"  # last day counted (a Sunday), YYYY-MM-DD
height: {height}  # last block counted
migrations: {migrations}  # Sapling and Orchard migrations combined
",
            since = self.since,
            height = self.height,
            migrations = self.sapling + self.orchard,
        )
    }
}

pub fn write_whole(path: &Path, text: &str) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, text)?;
    fs::rename(tmp, path)
}

/// The last second of `day`, as unix seconds.
pub fn end_of_day(day: NaiveDate) -> i64 {
    day.and_time(NaiveTime::from_hms_opt(23, 59, 59).expect("a valid time"))
        .and_utc()
        .timestamp()
}

pub fn is_sunday(day: NaiveDate) -> bool {
    day.weekday() == Weekday::Sun
}

/// Days between counts. send-tap writes the site file on the same schedule.
pub const PERIOD_DAYS: i64 = 14;

/// The first period end: the Sunday a week after the first Sunday on or after `since`, as in
/// send-tap. A `since` on a Monday gives a first period of two full weeks.
pub fn first_period_end(since: NaiveDate) -> NaiveDate {
    let to_sunday = (7 - since.weekday().num_days_from_sunday()) % 7;
    since + Days::days(i64::from(to_sunday) + 7)
}

/// The last period end on or before `day` that is not yet counted, if any. Period ends fall a
/// multiple of two weeks after `as_of`, or after the first period end before the first count.
/// A run after a missed period end counts through that period end, so the schedule holds.
pub fn period_end_through(state: &State, day: NaiveDate) -> Option<NaiveDate> {
    let (base, first) = match state.as_of {
        Some(as_of) => (as_of, 1),
        None => (first_period_end(state.since), 0),
    };
    let periods = (day - base).num_days().div_euclid(PERIOD_DAYS);
    (periods >= first).then(|| base + Days::days(periods * PERIOD_DAYS))
}

/// A day is over, and can be counted through, once the UTC date is past it.
pub fn is_over(day: NaiveDate, today: NaiveDate) -> bool {
    day < today
}

/// The pool a member's value left. Sapling wins when both did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Pool {
    Sapling,
    Orchard,
    Other,
}

/// From a `tx` event: Sapling if it spends Sapling notes and more value leaves Sapling than
/// the fee, Orchard if more value leaves Orchard than the fee. A payment within one pool moves
/// only the fee out of it, so it is Other. A tx with transparent inputs is Other, as in
/// send-tap, which has no prevouts for its fee.
pub fn pool(tx: &Value) -> Pool {
    let n = |field: &str| tx[field].as_i64().unwrap_or(0);
    if n("transparent_inputs") > 0 {
        return Pool::Other;
    }
    let Some(fee) = tx["fee"].as_i64() else {
        return Pool::Other;
    };
    if n("sapling_spends") > 0 && n("sapling_value_balance") > fee {
        Pool::Sapling
    } else if n("orchard_value_balance") > fee {
        Pool::Orchard
    } else {
        Pool::Other
    }
}

/// What a run needs from the listener's events.
#[derive(Default)]
pub struct Events {
    hub_peer: String,
    /// Each tx's first announcement: unix seconds, and whether the hub peer made it.
    first: HashMap<String, (i64, bool)>,
    /// The txids the hub peer announced first, by wtxid, until their `tx` event comes.
    waiting: HashMap<String, String>,
    /// The pool of each tx the hub peer announced first.
    pools: HashMap<String, Pool>,
    /// Each block's first announcement, by hash.
    blocks: HashMap<String, i64>,
}

impl Events {
    pub fn new(hub_peer: String) -> Self {
        Self {
            hub_peer,
            ..Default::default()
        }
    }

    /// Reads one event. Events must come in file order, oldest day first.
    pub fn read(&mut self, event: &Value) {
        let Some(t) = event["t"].as_i64() else {
            return;
        };
        match event["event"].as_str() {
            Some("seen") => {
                let (Some(txid), Some(wtxid)) = (event["txid"].as_str(), event["wtxid"].as_str())
                else {
                    return;
                };
                if self.first.contains_key(txid) {
                    return;
                }
                let hub = event["peer"].as_str() == Some(self.hub_peer.as_str());
                self.first.insert(txid.to_owned(), (t, hub));
                if hub {
                    self.waiting.insert(wtxid.to_owned(), txid.to_owned());
                }
            }
            Some("tx") => {
                let Some(wtxid) = event["wtxid"].as_str() else {
                    return;
                };
                if let Some(txid) = self.waiting.remove(wtxid) {
                    self.pools.insert(txid, pool(event));
                }
            }
            Some("block") => {
                if let Some(hash) = event["hash"].as_str() {
                    self.blocks.entry(hash.to_owned()).or_insert(t);
                }
            }
            _ => {}
        }
    }
}

/// A run's result. Printed to stderr; only the totals go into the state.
#[derive(Debug, Default, PartialEq)]
pub struct Tally {
    pub sapling: u64,
    pub orchard: u64,
    pub other: u64,
    /// Flush blocks in the fetched range, and those no peer announced to the listener.
    pub flush_blocks: u64,
    pub flush_blocks_unseen: u64,
    /// Mined Sapling or Orchard txs the hub peer announced first, outside every window, and
    /// the share of the counted span the windows cover. Ordinary txs that the hub peer
    /// happens to announce first land in a window at that share, so
    /// `outside * share / (1 - share)` is the expected count of false members.
    pub outside: u64,
    pub window_share: f64,
    /// With `--measure`: mined txs the hub peer announced first, by seconds after the flush
    /// block before them, in `LAG_BUCKET` buckets.
    pub lags: Vec<u64>,
}

impl Tally {
    pub fn expected_false(&self) -> f64 {
        if self.window_share >= 1.0 {
            return f64::NAN;
        }
        self.outside as f64 * self.window_share / (1.0 - self.window_share)
    }
}

/// Counts the members mined in `(after, through]`. `chain` must hold every block of that
/// range and the flush blocks before it that a member could come from.
pub fn tally(
    events: &Events,
    chain: &[ChainBlock],
    after: u32,
    through: u32,
    config: &ZeroIndexerConfig,
    measure: bool,
) -> Tally {
    let mut tally = Tally {
        lags: if measure {
            vec![0; (LAG_SPAN / LAG_BUCKET) as usize]
        } else {
            Vec::new()
        },
        ..Default::default()
    };
    let interval = config.flush_interval.max(1);
    let mut flushes = Vec::new();
    for block in chain.iter().filter(|b| b.height % interval == 0) {
        tally.flush_blocks += 1;
        match events.blocks.get(&block.hash) {
            Some(t) => flushes.push(*t),
            None => tally.flush_blocks_unseen += 1,
        }
    }
    flushes.sort_unstable();
    let in_window = |t: i64| {
        flushes
            .iter()
            .any(|f| t >= f - config.early_secs && t <= f + config.window_secs)
    };

    let counted: Vec<&ChainBlock> = chain
        .iter()
        .filter(|b| b.height > after && b.height <= through)
        .collect();
    let mut done = HashSet::new();
    for block in &counted {
        for txid in &block.txids {
            let Some((t, true)) = events.first.get(txid) else {
                continue;
            };
            if !done.insert(txid) {
                continue;
            }
            let pool = events.pools.get(txid).copied().unwrap_or(Pool::Other);
            if measure {
                if let Some(f) = flushes.iter().rev().find(|f| **f <= *t) {
                    let lag = t - f;
                    if lag < LAG_SPAN {
                        tally.lags[(lag / LAG_BUCKET) as usize] += 1;
                    }
                }
            }
            if in_window(*t) {
                match pool {
                    Pool::Sapling => tally.sapling += 1,
                    Pool::Orchard => tally.orchard += 1,
                    Pool::Other => tally.other += 1,
                }
            } else if pool != Pool::Other {
                tally.outside += 1;
            }
        }
    }

    if let (Some(first), Some(last)) = (counted.first(), counted.last()) {
        let span = (last.time - first.time).max(1) as f64;
        let start = first.time;
        let windows = flushes
            .iter()
            .filter(|f| **f >= start && **f <= last.time)
            .count() as f64;
        let width = (config.window_secs + config.early_secs) as f64;
        tally.window_share = (windows * width / span).min(1.0);
    }
    tally
}

/// The event files for each day from `first` to `last`, and the days with no file.
pub fn day_files(dir: &Path, first: NaiveDate, last: NaiveDate) -> (Vec<PathBuf>, Vec<NaiveDate>) {
    let mut files = Vec::new();
    let mut missing = Vec::new();
    let mut day = first;
    while day <= last {
        let name = format!("mempool-{}.ndjson", day.format("%Y%m%d"));
        let found: Vec<PathBuf> = [dir.join(format!("{name}.gz")), dir.join(&name)]
            .into_iter()
            .filter(|p| p.exists())
            .collect();
        if found.is_empty() {
            missing.push(day);
        }
        files.extend(found);
        day += Days::days(1);
    }
    (files, missing)
}

/// Adds a period's tally to the state.
pub fn advance(state: &State, tally: &Tally, through_height: u32, as_of: NaiveDate) -> State {
    State {
        since: state.since,
        as_of: Some(as_of),
        height: through_height,
        sapling: state.sapling + tally.sapling,
        orchard: state.orchard + tally.orchard,
        other: state.other + tally.other,
    }
}

pub fn report(tally: &Tally, missing: &[NaiveDate]) {
    info!(
        "flush blocks: {}, {} of them unseen by the listener",
        tally.flush_blocks, tally.flush_blocks_unseen
    );
    info!(
        "expected false members this run: {:.2} ({} hub-first Sapling or Orchard txs outside \
         the windows, windows cover {:.2}% of the span)",
        tally.expected_false(),
        tally.outside,
        tally.window_share * 100.0
    );
    if !missing.is_empty() {
        warn!("no event file for {missing:?}: members announced then are missed");
    }
    if !tally.lags.is_empty() {
        for (i, n) in tally.lags.iter().enumerate() {
            let from = i as i64 * LAG_BUCKET;
            info!("lag {from:>3}-{:>3} s: {n}", from + LAG_BUCKET);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const HUB: &str = "198.18.0.7:8233";
    const OTHER: &str = "192.0.2.1:8233";
    // The known migration: flushed at 3,660,000, mined at 3,660,002.
    const MIGRATION: &str = "2f1beb9d342d0524268b44ec7ff0b46b9143be9489d53542e123b0923e464810";

    fn block(height: u32, time: i64, txids: &[&str]) -> ChainBlock {
        ChainBlock {
            height,
            hash: format!("{height:064x}"),
            prev_hash: format!("{:064x}", height - 1),
            time,
            txids: txids.iter().map(|t| t.to_string()).collect(),
        }
    }

    fn seen(t: i64, txid: &str, peer: &str) -> Value {
        json!({"t": t, "event": "seen", "txid": txid, "wtxid": format!("{txid}aa"), "peer": peer, "src": "mempool"})
    }

    fn tx(t: i64, txid: &str, sapling_spends: i64, sapling: i64, orchard: i64) -> Value {
        json!({"t": t, "event": "tx", "txid": txid, "wtxid": format!("{txid}aa"),
            "sapling_spends": sapling_spends, "sapling_value_balance": sapling,
            "orchard_value_balance": orchard, "transparent_inputs": 0, "fee": 1000})
    }

    fn announced(t: i64, height: u32, peer: &str) -> Value {
        json!({"t": t, "event": "block", "hash": format!("{height:064x}"), "peer": peer, "after_ms": 0})
    }

    fn config() -> ZeroIndexerConfig {
        ZeroIndexerConfig {
            hub_peer: Some(HUB.parse().unwrap()),
            ..Default::default()
        }
    }

    /// Blocks 3,659,990 to 3,660,010 at 25 s, the flush block at T.
    const T: i64 = 1_796_852_188;
    fn chain(mined: &[(u32, &str)]) -> Vec<ChainBlock> {
        (3_659_990..=3_660_010)
            .map(|h| {
                let txids: Vec<&str> = mined
                    .iter()
                    .filter(|(at, _)| *at == h)
                    .map(|(_, t)| *t)
                    .collect();
                block(h, T + (h as i64 - 3_660_000) * 25, &txids)
            })
            .collect()
    }

    fn run(lines: &[Value], chain: &[ChainBlock], measure: bool) -> Tally {
        let mut events = Events::new(HUB.into());
        for line in lines {
            events.read(line);
        }
        tally(&events, chain, 3_659_995, 3_660_010, &config(), measure)
    }

    #[test]
    fn pools_by_the_value_that_left() {
        // The fee is 1000.
        assert_eq!(pool(&tx(0, "a", 1, 5000, 0)), Pool::Sapling);
        // Value into Sapling is no Sapling migration.
        assert_eq!(pool(&tx(0, "a", 1, -5000, 0)), Pool::Other);
        assert_eq!(pool(&tx(0, "a", 0, 5000, 0)), Pool::Other);
        assert_eq!(pool(&tx(0, "a", 0, 0, 7000)), Pool::Orchard);
        assert_eq!(pool(&tx(0, "a", 2, 7000, 7000)), Pool::Sapling);
        // A payment within one pool moves only the fee out of it.
        assert_eq!(pool(&tx(0, "a", 1, 1000, 0)), Pool::Other);
        assert_eq!(pool(&tx(0, "a", 0, 0, 1000)), Pool::Other);
        assert_eq!(pool(&tx(0, "a", 1, 400, 600)), Pool::Other);
        // Transparent inputs, or no fee: Other.
        let mut t = tx(0, "a", 0, 0, 7000);
        t["transparent_inputs"] = json!(1);
        assert_eq!(pool(&t), Pool::Other);
        let mut t = tx(0, "a", 0, 0, 7000);
        t["fee"] = Value::Null;
        assert_eq!(pool(&t), Pool::Other);
        assert_eq!(pool(&json!({})), Pool::Other);
    }

    #[test]
    fn the_known_migration_counts_once_as_sapling() {
        let lines = [
            announced(T + 2, 3_660_000, OTHER),
            announced(T + 3, 3_660_000, HUB),
            seen(T + 14, MIGRATION, HUB),
            seen(T + 20, MIGRATION, OTHER),
            tx(T + 15, MIGRATION, 1, 100_000, 0),
        ];
        let tally = run(&lines, &chain(&[(3_660_002, MIGRATION)]), true);
        assert_eq!((tally.sapling, tally.orchard, tally.other), (1, 0, 0));
        assert_eq!(tally.flush_blocks, 1);
        assert_eq!(tally.flush_blocks_unseen, 0);
        assert_eq!(
            tally.lags[2], 1,
            "12 s after the flush block: {:?}",
            tally.lags
        );
    }

    #[test]
    fn what_does_not_count() {
        let late = "11".repeat(32);
        let not_hub = "22".repeat(32);
        let unmined = "33".repeat(32);
        let before = "44".repeat(32);
        let lines = [
            announced(T, 3_660_000, OTHER),
            // Past the window.
            seen(T + 46, &late, HUB),
            tx(T + 46, &late, 1, 100_000, 0),
            // Another peer was first.
            seen(T + 10, &not_hub, OTHER),
            seen(T + 11, &not_hub, HUB),
            // Never mined.
            seen(T + 10, &unmined, HUB),
            // Mined at or before the last counted block.
            seen(T + 10, &before, HUB),
        ];
        let chain = chain(&[
            (3_660_001, &late),
            (3_660_001, &not_hub),
            (3_659_995, &before),
        ]);
        let tally = run(&lines, &chain, false);
        assert_eq!((tally.sapling, tally.orchard, tally.other), (0, 0, 0));
        // The late Sapling tx is background.
        assert_eq!(tally.outside, 1);
        assert!(tally.lags.is_empty());
    }

    #[test]
    fn a_member_without_its_tx_event_is_other() {
        let lines = [announced(T, 3_660_000, OTHER), seen(T - 3, MIGRATION, HUB)];
        let tally = run(&lines, &chain(&[(3_660_003, MIGRATION)]), false);
        assert_eq!((tally.sapling, tally.orchard, tally.other), (0, 0, 1));
    }

    #[test]
    fn an_unseen_flush_block_is_reported() {
        let lines = [seen(T + 10, MIGRATION, HUB)];
        let tally = run(&lines, &chain(&[(3_660_002, MIGRATION)]), false);
        assert_eq!(tally.flush_blocks_unseen, 1);
        assert_eq!(tally.other + tally.sapling, 0);
    }

    #[test]
    fn the_window_share_scales_the_background() {
        let tally = Tally {
            outside: 99,
            window_share: 0.01,
            ..Default::default()
        };
        assert!((tally.expected_false() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn state_round_trip_and_site_file() {
        let since = NaiveDate::from_ymd_opt(2026, 12, 14).unwrap();
        let state = State::new(since, 3_678_000);
        assert_eq!(state.height, 3_677_999);
        let tally = Tally {
            sapling: 3,
            orchard: 2,
            other: 1,
            ..Default::default()
        };
        let sunday = NaiveDate::from_ymd_opt(2026, 12, 20).unwrap();
        assert!(is_sunday(sunday) && !is_sunday(since));
        let next = advance(&state, &tally, 3_701_000, sunday);
        let yaml = next.site_yaml();
        assert!(yaml.contains("since: \"2026-12-14\""));
        assert!(yaml.contains("asOf: \"2026-12-20\""));
        assert!(yaml.contains("height: 3701000"));
        assert!(yaml.contains("migrations: 5  #"));
        assert!(!yaml.contains("sapling:"));
        assert!(!yaml.contains("orchard:"));
        assert!(!yaml.contains("other"));
        let dir = std::env::temp_dir().join(format!("zi-state-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        next.save(&path).unwrap();
        assert_eq!(State::load(&path).unwrap(), Some(next));
        assert_eq!(State::load(&dir.join("none.json")).unwrap(), None);
        fs::remove_dir_all(dir).unwrap();
        assert_eq!(end_of_day(sunday) % 86_400, 86_399);
    }

    #[test]
    fn period_ends_every_second_sunday() {
        let day = |m, d| NaiveDate::from_ymd_opt(2026, m, d).unwrap();
        let next = |d| NaiveDate::from_ymd_opt(2027, 1, d).unwrap();
        let mut state = State::new(day(12, 14), 3_678_000);
        assert_eq!(first_period_end(day(12, 14)), day(12, 27));
        assert_eq!(first_period_end(day(12, 20)), day(12, 27));
        assert_eq!(period_end_through(&state, day(12, 20)), None);
        assert_eq!(period_end_through(&state, day(12, 27)), Some(day(12, 27)));
        // A missed run: the next Sunday counts through the period end before it.
        assert_eq!(period_end_through(&state, next(3)), Some(day(12, 27)));
        state.as_of = Some(day(12, 27));
        assert_eq!(period_end_through(&state, next(3)), None);
        assert_eq!(period_end_through(&state, next(10)), Some(next(10)));
        assert_eq!(period_end_through(&state, next(17)), Some(next(10)));
        assert_eq!(period_end_through(&state, next(24)), Some(next(24)));
        // Two periods missed: one run counts both, through the later end.
        assert_eq!(period_end_through(&state, next(31)), Some(next(24)));
    }

    #[test]
    fn only_a_past_day_is_over() {
        let sunday = NaiveDate::from_ymd_opt(2026, 12, 20).unwrap();
        assert!(!is_over(sunday, sunday));
        assert!(!is_over(sunday, sunday.pred_opt().unwrap()));
        assert!(is_over(sunday, sunday.succ_opt().unwrap()));
    }
}
