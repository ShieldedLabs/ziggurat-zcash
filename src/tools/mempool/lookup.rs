//! Fees for txs with transparent inputs. The listener asks lightwalletd for each spent
//! output's parent tx, parses it with zebra-chain, and caches its output values on disk.
//! The same servers give the chain tip, so `gone` events can say whether a tx expired.

use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    future::Future,
    io::{self, BufRead, BufReader, Write},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Interval, MissedTickBehavior},
};
use tonic::{
    codegen::http::uri::PathAndQuery,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use tracing::debug;
use zebra_chain::{
    amount::{Amount, NonNegative},
    serialization::ZcashDeserialize,
    transaction::{self, Transaction},
    transparent,
};
use ziggurat_zcash::protocol::payload::Hash;

use crate::config::LookupConfig;

const GET_TRANSACTION: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTransaction";
const GET_LATEST_BLOCK: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock";
const GET_BLOCK: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlock";
const GET_BLOCK_RANGE: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange";
const CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// 3,000 compact blocks took 2.8 s from a public lightwalletd on 2026-12-09.
const RANGE_TIMEOUT: Duration = Duration::from_secs(300);

// The lightwalletd messages this module uses, from `service.proto`.
#[derive(Clone, PartialEq, prost::Message)]
struct TxFilter {
    /// The txid in internal byte order.
    #[prost(bytes = "vec", tag = "3")]
    hash: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawTransaction {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
    #[prost(uint64, tag = "2")]
    height: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ChainSpec {}

#[derive(Clone, PartialEq, prost::Message)]
struct BlockId {
    #[prost(uint64, tag = "1")]
    height: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct CompactBlock {
    #[prost(uint64, tag = "2")]
    height: u64,
    /// In the byte order peers use.
    #[prost(bytes = "vec", tag = "3")]
    hash: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct BlockRange {
    #[prost(message, optional, tag = "1")]
    start: Option<BlockId>,
    #[prost(message, optional, tag = "2")]
    end: Option<BlockId>,
}

/// A `CompactBlock` with the fields the two-week count reads.
#[derive(Clone, PartialEq, prost::Message)]
struct RangeBlock {
    #[prost(uint64, tag = "2")]
    height: u64,
    #[prost(bytes = "vec", tag = "3")]
    hash: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    prev_hash: Vec<u8>,
    #[prost(uint32, tag = "5")]
    time: u32,
    #[prost(message, repeated, tag = "7")]
    vtx: Vec<RangeTx>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RangeTx {
    /// In the byte order peers use.
    #[prost(bytes = "vec", tag = "2")]
    txid: Vec<u8>,
}

/// A mined block, its time from its header, and its txids. GetBlockRange lists the txs with
/// a Sapling or Orchard part, so a transparent-only tx is left out. Hashes and txids are in
/// the byte order explorers show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainBlock {
    pub height: u32,
    pub hash: String,
    pub prev_hash: String,
    pub time: i64,
    pub txids: Vec<String>,
}

/// Where a `tx` event's fee comes from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FeeSource {
    /// No transparent inputs, so the tx itself gives the fee.
    Shielded,
    /// The spent outputs' values came from lightwalletd or the cache.
    Lookup,
    /// Transparent inputs whose values are unknown. Old logs have no `fee_source`.
    #[default]
    Unknown,
}

#[derive(Clone)]
pub struct Lookup {
    servers: Arc<[Channel]>,
    next: Arc<AtomicUsize>,
    limiter: Arc<tokio::sync::Mutex<Interval>>,
    cache: Arc<Mutex<Cache>>,
    slots: Arc<Semaphore>,
    timeout: Duration,
}

impl Lookup {
    /// Returns `None` when the config lists no servers.
    pub fn new(config: &LookupConfig, cache_path: &Path) -> Result<Option<Self>, String> {
        if config.servers.is_empty() {
            return Ok(None);
        }
        let tls = ClientTlsConfig::new().with_webpki_roots();
        let servers = config
            .servers
            .iter()
            .map(|url| {
                let endpoint = Endpoint::from_shared(url.clone())
                    .map_err(|e| format!("{url}: {e}"))?
                    .connect_timeout(CALL_TIMEOUT)
                    .timeout(CALL_TIMEOUT);
                let endpoint = if url.starts_with("https") {
                    endpoint
                        .tls_config(tls.clone())
                        .map_err(|e| format!("{url}: {e}"))?
                } else {
                    endpoint
                };
                Ok(endpoint.connect_lazy())
            })
            .collect::<Result<Vec<_>, String>>()?;
        let mut interval = tokio::time::interval(Duration::from_secs_f64(1.0 / config.per_sec));
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let cache =
            Cache::open(cache_path).map_err(|e| format!("{}: {e}", cache_path.display()))?;

        Ok(Some(Self {
            servers: servers.into(),
            next: Arc::new(AtomicUsize::new(0)),
            limiter: Arc::new(tokio::sync::Mutex::new(interval)),
            cache: Arc::new(Mutex::new(cache)),
            slots: Arc::new(Semaphore::new(config.max_pending)),
            timeout: Duration::from_secs(config.timeout_secs),
        }))
    }

    /// The fee from cached parents alone, if all of them are cached.
    pub fn cached_fee(&self, tx: &Transaction) -> Option<Result<i64, String>> {
        let cache = self.cache.lock();
        tx.spent_outpoints()
            .all(|o| cache.values.contains_key(&o.hash))
            .then(|| fee(tx, &cache.values))
    }

    /// A slot for one tx's lookups, or `None` when `max_pending` txs already wait.
    pub fn slot(&self) -> Option<OwnedSemaphorePermit> {
        self.slots.clone().try_acquire_owned().ok()
    }

    /// Fetches the parents not in the cache, then computes the fee. Gives up after the
    /// configured timeout.
    pub async fn fee(&self, tx: &Transaction) -> Result<i64, String> {
        tokio::time::timeout(self.timeout, self.fetch_parents(tx))
            .await
            .map_err(|_| "lookup timed out".to_owned())??;
        self.cached_fee(tx).expect("all parents are cached")
    }

    async fn fetch_parents(&self, tx: &Transaction) -> Result<(), String> {
        let parents: HashSet<transaction::Hash> = tx.spent_outpoints().map(|o| o.hash).collect();
        for parent in parents {
            if self.cache.lock().values.contains_key(&parent) {
                continue;
            }
            let values = self.fetch(parent).await?;
            self.cache
                .lock()
                .insert(parent, values)
                .map_err(|e| format!("can't write the cache: {e}"))?;
        }
        Ok(())
    }

    /// The chain tip height, from each server that answers.
    pub async fn tips(&self) -> Vec<u32> {
        self.each_answer(get_latest_block).await
    }

    pub fn servers(&self) -> usize {
        self.servers.len()
    }

    /// The hash of the block at a height, on the server's best chain.
    pub async fn block(&self, height: u32) -> Result<Hash, String> {
        self.first_answer(|channel| within(CALL_TIMEOUT, get_block(channel, height)))
            .await
    }

    /// The blocks from `start` to `end`, both included, linked by their hashes.
    pub async fn blocks(&self, start: u32, end: u32) -> Result<Vec<ChainBlock>, String> {
        self.first_answer(|channel| within(RANGE_TIMEOUT, get_block_range(channel, start, end)))
            .await
    }

    async fn fetch(&self, txid: transaction::Hash) -> Result<Vec<i64>, String> {
        self.first_answer(|channel| async move {
            // Counted out here, so a lookup that runs past CALL_TIMEOUT counts as an error.
            let result = within(CALL_TIMEOUT, get_transaction(channel, txid)).await;
            metrics::increment_counter!(
                "mempool_fee_lookups_total",
                "result" => if result.is_ok() { "ok" } else { "error" }
            );
            result
        })
        .await
        .map_err(|e| format!("{txid}: {e}"))
    }

    /// Asks every server, and keeps the answers that come.
    async fn each_answer<T, F>(&self, call: impl Fn(Channel) -> F) -> Vec<T>
    where
        F: Future<Output = Result<T, String>>,
    {
        let mut answers = Vec::new();
        for server in self.servers.iter() {
            self.limiter.lock().await.tick().await;
            match within(CALL_TIMEOUT, call(server.clone())).await {
                Ok(answer) => answers.push(answer),
                Err(e) => debug!("{e}"),
            }
        }
        answers
    }

    /// Asks each server in turn until one answers.
    async fn first_answer<T, F>(&self, call: impl Fn(Channel) -> F) -> Result<T, String>
    where
        F: Future<Output = Result<T, String>>,
    {
        let mut errors = Vec::new();
        for _ in 0..self.servers.len() {
            self.limiter.lock().await.tick().await;
            let i = self.next.fetch_add(1, Ordering::Relaxed) % self.servers.len();
            match call(self.servers[i].clone()).await {
                Ok(answer) => return Ok(answer),
                Err(e) => errors.push(e),
            }
        }
        Err(errors.join("; "))
    }
}

/// Bounds a whole call. The endpoint's timeout covers the response head only, so a server
/// that sends headers and stalls the body would otherwise hold the call, and the tip poll
/// with it, for good.
async fn within<T>(
    limit: Duration,
    call: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::time::timeout(limit, call)
        .await
        .unwrap_or_else(|_| Err(format!("timed out after {limit:?}")))
}

async fn get_latest_block(channel: Channel) -> Result<u32, String> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.map_err(|e| e.to_string())?;
    let response: tonic::Response<BlockId> = grpc
        .unary(
            tonic::Request::new(ChainSpec {}),
            PathAndQuery::from_static(GET_LATEST_BLOCK),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map_err(|e| e.message().to_owned())?;
    tip_height(response.into_inner())
}

fn tip_height(block: BlockId) -> Result<u32, String> {
    u32::try_from(block.height).map_err(|e| e.to_string())
}

async fn get_block(channel: Channel, height: u32) -> Result<Hash, String> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.map_err(|e| e.to_string())?;
    let response: tonic::Response<CompactBlock> = grpc
        .unary(
            tonic::Request::new(BlockId {
                height: height.into(),
            }),
            PathAndQuery::from_static(GET_BLOCK),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map_err(|e| e.message().to_owned())?;
    block_hash(response.into_inner(), height)
}

/// The servers are public, so check that the block is the one we asked for.
fn block_hash(block: CompactBlock, height: u32) -> Result<Hash, String> {
    if block.height != u64::from(height) {
        return Err(format!("server sent block {} for {height}", block.height));
    }
    let hash = <[u8; 32]>::try_from(block.hash).map_err(|h| format!("a {} byte hash", h.len()))?;
    Ok(Hash::new(hash))
}

async fn get_block_range(
    channel: Channel,
    start: u32,
    end: u32,
) -> Result<Vec<ChainBlock>, String> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.map_err(|e| e.to_string())?;
    let request = BlockRange {
        start: Some(BlockId {
            height: start.into(),
        }),
        end: Some(BlockId { height: end.into() }),
    };
    let response = grpc
        .server_streaming::<_, RangeBlock, _>(
            tonic::Request::new(request),
            PathAndQuery::from_static(GET_BLOCK_RANGE),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map_err(|e| e.message().to_owned())?;
    let mut stream = response.into_inner();
    let mut blocks = Vec::new();
    while let Some(block) = stream.message().await.map_err(|e| e.message().to_owned())? {
        blocks.push(chain_block(block)?);
    }
    check_range(&blocks, start, end)?;
    Ok(blocks)
}

fn reversed_hex(bytes: &[u8]) -> String {
    let mut bytes = bytes.to_vec();
    bytes.reverse();
    hex::encode(bytes)
}

fn chain_block(block: RangeBlock) -> Result<ChainBlock, String> {
    let height = u32::try_from(block.height).map_err(|e| e.to_string())?;
    if block.hash.len() != 32 || block.prev_hash.len() != 32 {
        return Err(format!("block {height}: a hash is not 32 bytes"));
    }
    let txids = block
        .vtx
        .iter()
        .map(|tx| match tx.txid.len() {
            32 => Ok(reversed_hex(&tx.txid)),
            n => Err(format!("block {height}: a {n} byte txid")),
        })
        .collect::<Result<_, _>>()?;
    Ok(ChainBlock {
        height,
        hash: reversed_hex(&block.hash),
        prev_hash: reversed_hex(&block.prev_hash),
        time: block.time.into(),
        txids,
    })
}

/// The servers are public, so check that the range is whole and each block links to the one
/// before it.
fn check_range(blocks: &[ChainBlock], start: u32, end: u32) -> Result<(), String> {
    let heights: Vec<u32> = blocks.iter().map(|b| b.height).collect();
    if heights != (start..=end).collect::<Vec<_>>() {
        return Err(format!(
            "asked for blocks {start} to {end}, got {} blocks",
            blocks.len()
        ));
    }
    for pair in blocks.windows(2) {
        if pair[1].prev_hash != pair[0].hash {
            return Err(format!(
                "block {} does not link to the one before it",
                pair[1].height
            ));
        }
    }
    Ok(())
}

async fn get_transaction(channel: Channel, txid: transaction::Hash) -> Result<Vec<i64>, String> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.map_err(|e| e.to_string())?;
    let request = TxFilter {
        hash: txid.0.to_vec(),
    };
    let response: tonic::Response<RawTransaction> = grpc
        .unary(
            tonic::Request::new(request),
            PathAndQuery::from_static(GET_TRANSACTION),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map_err(|e| e.message().to_owned())?;
    let data = response.into_inner().data;
    let tx = Transaction::zcash_deserialize(&data[..]).map_err(|e| e.to_string())?;
    // The servers are public, so check that the bytes are the tx we asked for.
    if tx.hash() != txid {
        return Err(format!("server sent {} instead", tx.hash()));
    }
    Ok(output_values(&tx))
}

/// The value of each transparent output, by output index: the legacy outputs, then a V7
/// transaction's post-quantum outputs. Post-quantum output `j` has the index
/// `tx.outputs().len() + j`, and an outpoint names either kind by that index.
fn output_values(tx: &Transaction) -> Vec<i64> {
    tx.outputs()
        .iter()
        .map(|o| i64::from(o.value()))
        .chain(tx.pq_outputs().iter().map(|o| i64::from(o.value)))
        .collect()
}

/// The fee from the spent outputs' values. Every parent must be in `values`.
pub fn fee(tx: &Transaction, values: &HashMap<transaction::Hash, Vec<i64>>) -> Result<i64, String> {
    fee_with(tx, |outpoint| {
        values
            .get(&outpoint.hash)
            .and_then(|v| v.get(outpoint.index as usize))
            .copied()
    })
}

/// The fee, with `value_of` giving the value of each spent output, legacy or post-quantum.
fn fee_with(
    tx: &Transaction,
    value_of: impl Fn(&transparent::OutPoint) -> Option<i64>,
) -> Result<i64, String> {
    let mut outputs = HashMap::new();
    for outpoint in tx.spent_outpoints() {
        let value = value_of(&outpoint)
            .ok_or_else(|| format!("{} has no output {}", outpoint.hash, outpoint.index))?;
        let amount = Amount::<NonNegative>::try_from(value).map_err(|e| e.to_string())?;
        outputs.insert(
            outpoint,
            transparent::Output::new(amount, transparent::Script::new(&[])),
        );
    }
    let balance = (tx
        .transparent_value_balance_from_outputs(&outputs)
        .map_err(|e| e.to_string())?
        + tx.sprout_value_balance().map_err(|e| e.to_string())?
        + tx.sapling_value_balance()
        + tx.orchard_value_balance()
        + tx.ironwood_value_balance())
    .map_err(|e| e.to_string())?;
    balance
        .remaining_transaction_value()
        .map(i64::from)
        .map_err(|e| e.to_string())
}

/// Parent txid to output values, appended to an NDJSON file as each parent arrives.
struct Cache {
    values: HashMap<transaction::Hash, Vec<i64>>,
    file: File,
}

#[derive(Serialize, Deserialize)]
struct CacheLine {
    txid: String,
    values: Vec<i64>,
}

impl Cache {
    fn open(path: &Path) -> io::Result<Self> {
        let mut values = HashMap::new();
        if let Ok(file) = File::open(path) {
            for line in BufReader::new(file).lines() {
                // A crash can cut the last line. Skip what doesn't parse.
                let Ok(line) = serde_json::from_str::<CacheLine>(&line?) else {
                    continue;
                };
                if let Ok(txid) = line.txid.parse() {
                    values.insert(txid, line.values);
                }
            }
        }
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self { values, file })
    }

    fn insert(&mut self, txid: transaction::Hash, values: Vec<i64>) -> io::Result<()> {
        let line = CacheLine {
            txid: txid.to_string(),
            values,
        };
        let mut text = serde_json::to_string(&line).expect("a cache line serializes");
        text.push('\n');
        self.file.write_all(text.as_bytes())?;
        self.values.insert(txid, line.values);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tx(hex_tx: &str) -> Transaction {
        Transaction::zcash_deserialize(&hex::decode(hex_tx).unwrap()[..]).unwrap()
    }

    // A mainnet V5 tx from the 2026-11-11 dust sweep: 50 transparent inputs, 1 output.
    const SWEEP_TX: &str = include_str!("testdata/sweep-tx.hex");

    #[test]
    fn fee_from_parent_values() {
        let tx = tx(SWEEP_TX.trim());
        let mut values = HashMap::new();
        for outpoint in tx.spent_outpoints() {
            let v: &mut Vec<i64> = values.entry(outpoint.hash).or_default();
            if v.len() <= outpoint.index as usize {
                v.resize(outpoint.index as usize + 1, 0);
            }
            v[outpoint.index as usize] = 200;
        }
        let out: i64 = tx.outputs().iter().map(|o| i64::from(o.value())).sum();
        let inputs = tx.inputs().len() as i64;
        assert_eq!(fee(&tx, &values), Ok(200 * inputs - out));

        let first = tx.spent_outpoints().next().unwrap();
        values.remove(&first.hash);
        assert!(fee(&tx, &values).is_err());
    }

    // The `pq_mixed` V7 transaction (ZIP 248, NU8) from zcash/zcash-test-vectors,
    // `zip_0248_tx.py` at commit dcd4c78e: 2 legacy and 3 post-quantum inputs, 1 legacy and
    // 2 post-quantum outputs.
    const PQ_MIXED_TX: &str = include_str!("testdata/v7-pq-mixed-tx.hex");
    // The values of the coins it spends, in input order: the vector's `amounts`, then the
    // values of its `pq_spent_coins`.
    const PQ_MIXED_SPENT: [i64; 5] = [
        980_503_740_269,
        3_084_861_985_813,
        22_471_336_129_308,
        58_869_362_473_683,
        10_657_174_367_483,
    ];

    #[test]
    fn output_values_list_post_quantum_outputs_after_legacy_ones() {
        let tx = tx(PQ_MIXED_TX.trim());
        assert_eq!((tx.outputs().len(), tx.pq_output_count()), (1, 2));
        assert_eq!(
            output_values(&tx),
            [4_806_216_689_157, 18_343_120_504_341, 72_913_901_493_058]
        );
    }

    #[test]
    fn fee_with_post_quantum_inputs_and_outputs() {
        let tx = tx(PQ_MIXED_TX.trim());
        assert_eq!((tx.inputs().len(), tx.pq_spent_outpoints().count()), (2, 3));
        let spent: HashMap<transparent::OutPoint, i64> =
            tx.spent_outpoints().zip(PQ_MIXED_SPENT).collect();
        // The fee the transaction declares in its header.
        assert_eq!(fee_with(&tx, |o| spent.get(o).copied()), Ok(10_000));

        // A parent known by its legacy outputs alone has no value for a post-quantum coin.
        let pq_spend = tx.pq_spent_outpoints().next().unwrap();
        assert!(fee_with(&tx, |o| (*o != pq_spend).then(|| spent[o])).is_err());
    }

    #[test]
    fn tip_from_lightwalletd_bytes() {
        // zec.rocks' GetLatestBlock reply on 2026-11-12, encoded from lightwalletd's
        // service.proto: BlockID { uint64 height = 1; bytes hash = 2; }.
        let bytes = hex::decode(
            "08f7dcd9011220d814b63fe9402df62d63b0963c0552e6ccd85014da1486434e39550100000000",
        )
        .unwrap();
        let block = <BlockId as prost::Message>::decode(&bytes[..]).unwrap();
        assert_eq!(tip_height(block), Ok(3_567_223));
        assert!(tip_height(BlockId { height: 1 << 32 }).is_err());
    }

    #[test]
    fn block_hash_from_lightwalletd_bytes() {
        // zec.rocks' GetBlock reply for 3,600,000 on 2026-11-25. ZecBlock shows the same hash.
        let bytes = hex::decode(include_str!("testdata/block-3600000.hex").trim()).unwrap();
        let block = <CompactBlock as prost::Message>::decode(&bytes[..]).unwrap();
        assert_eq!(
            crate::events::display_hex(&block_hash(block.clone(), 3_600_000).unwrap()),
            "0000000000a994068a1704148a8af42c4878c53f5de3be870b4a465b6cffd842"
        );
        assert!(block_hash(block.clone(), 3_600_001).is_err());
        let hash = vec![1; 31];
        assert!(block_hash(CompactBlock { hash, ..block }, 3_600_000).is_err());
    }

    #[test]
    fn range_block_reads_vtx_from_tag_7() {
        // The same reply: `vtx` is field 7 of CompactBlock (6 is `header`), and a txid is
        // field 2 of CompactTx.
        let bytes = hex::decode(include_str!("testdata/block-3600000.hex").trim()).unwrap();
        let block = <RangeBlock as prost::Message>::decode(&bytes[..]).unwrap();
        assert_eq!(block.height, 3_600_000);
        assert_eq!(block.vtx.len(), 1);
        assert!(block.vtx.iter().all(|tx| tx.txid.len() == 32));
    }

    #[test]
    fn a_range_must_be_whole_and_linked() {
        let block = |height: u32, txid: u8| RangeBlock {
            height: height.into(),
            hash: vec![height as u8; 32],
            prev_hash: vec![height as u8 - 1; 32],
            time: 1_796_852_182 + height,
            vtx: vec![RangeTx {
                txid: (0..32).map(|i| if i == 31 { txid } else { 0 }).collect(),
            }],
        };
        let blocks: Vec<ChainBlock> = [block(10, 0x2f), block(11, 0x30)]
            .into_iter()
            .map(|b| chain_block(b).unwrap())
            .collect();
        // Display order: the last byte on the wire comes first.
        assert!(blocks[0].txids[0].starts_with("2f00"));
        assert_eq!(check_range(&blocks, 10, 11), Ok(()));
        assert!(check_range(&blocks, 10, 12).is_err());
        assert!(check_range(&blocks[1..], 10, 11).is_err());
        let mut forked = blocks.clone();
        forked[1].prev_hash = "00".repeat(32);
        assert!(check_range(&forked, 10, 11).is_err());
        let short = RangeBlock {
            hash: vec![1; 31],
            ..block(12, 0)
        };
        assert!(chain_block(short).is_err());
    }

    #[tokio::test]
    async fn a_call_that_never_finishes_is_cut_off() {
        // The endpoint's own timeout ends at the response head, so a server can send the
        // head and then stall the body.
        let stalled = within(
            Duration::from_millis(20),
            std::future::pending::<Result<u32, String>>(),
        );
        assert!(stalled.await.unwrap_err().contains("timed out"));
        assert_eq!(
            within(Duration::from_millis(20), async { Ok::<_, String>(7) }).await,
            Ok(7)
        );
    }

    #[tokio::test]
    async fn a_failed_server_passes_to_the_next() {
        let dir = std::env::temp_dir().join(format!("mempool-turns-{}", std::process::id()));
        let config = LookupConfig {
            servers: vec!["http://127.0.0.1:1".into(), "http://127.0.0.1:2".into()],
            per_sec: 1000.0,
            ..Default::default()
        };
        let lookup = Lookup::new(&config, &dir.join("prevouts.ndjson"))
            .unwrap()
            .unwrap();
        let calls = AtomicUsize::new(0);
        let answer = lookup
            .first_answer(|_| async {
                match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => Err("down".to_owned()),
                    _ => Ok(7),
                }
            })
            .await;
        assert_eq!(answer, Ok(7));
        let calls = AtomicUsize::new(0);
        let answers = lookup
            .each_answer(|_| async {
                match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => Err("down".to_owned()),
                    n => Ok(n),
                }
            })
            .await;
        assert_eq!(answers, [1]);
        assert_eq!(calls.into_inner(), 2);
        let answers = lookup.each_answer(|_| async { Ok(5) }).await;
        assert_eq!(answers, [5, 5]);
        let errors = lookup
            .first_answer(|_| async { Err::<u32, _>("down".to_owned()) })
            .await;
        assert_eq!(errors, Err("down; down".to_owned()));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cache_survives_reopen_and_a_cut_line() {
        let dir = std::env::temp_dir().join(format!("mempool-lookup-{}", std::process::id()));
        let path = dir.join("prevouts.ndjson");
        let txid = transaction::Hash([7; 32]);
        Cache::open(&path)
            .unwrap()
            .insert(txid, vec![1, 2])
            .unwrap();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"txid\":\"ab")
            .unwrap();
        let cache = Cache::open(&path).unwrap();
        assert_eq!(cache.values[&txid], [1, 2]);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
