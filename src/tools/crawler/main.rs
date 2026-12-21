use std::{
    collections::HashSet,
    fs::OpenOptions,
    io::Write,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use clap::Parser;
use dns_lookup::lookup_host;
use parking_lot::Mutex;
use pea2pea::{
    protocols::{Disconnect, Handshake, Reading, Writing},
    Pea2Pea,
};
use rand::seq::SliceRandom;
use tokio::{
    signal,
    time::{sleep, sleep_until},
};
use tracing::{debug, error, info, warn};
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use ziggurat_core_crawler::summary::NetworkSummary;
use ziggurat_zcash::wait_until;

use crate::{
    census::{write_gossip, Census},
    metrics::{NetworkMetrics, ZCASH_P2P_DEFAULT_MAINNET_PORT},
    network::{ConnectionState, KnownNode, RECONNECT_INTERVAL},
    protocol::{
        Crawler, MAIN_LOOP_INTERVAL_SECS, MAX_WAIT_FOR_ADDR_SECS, NUM_CONN_ATTEMPTS_PERIODIC,
    },
    rpc::{initialize_rpc_server, RpcContext},
};

mod census;
/// The mempool listener's reading of a headers reply. Its tip polling stays unused here.
#[allow(dead_code)]
#[path = "../mempool/chain.rs"]
mod chain;
mod heights;
mod metrics;
mod network;
mod protocol;
mod rpc;

const SEED_WAIT_LOOP_INTERVAL_MS: u64 = 500;
const SEED_RESPONSE_TIMEOUT_MS: u64 = 120_000;
const SUMMARY_LOOP_INTERVAL: u64 = 60;
const LOG_PATH: &str = "crawler-log.txt";
/// A silence this long between Versions means the crawl stopped hearing for a while. With
/// over a hundred nodes answering every five minutes, a healthy crawl never goes this quiet.
const HEARING_GAP: chrono::Duration = chrono::Duration::minutes(10);

#[derive(Parser)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// A list of initial standalone IP addresses and/or DNS servers to connect to
    #[clap(short, long, value_parser, num_args(1..), required = true)]
    seed_addrs: Vec<String>,

    /// The main crawling loop interval in seconds
    #[clap(short, long, value_parser, default_value_t = MAIN_LOOP_INTERVAL_SECS)]
    crawl_interval: u64,

    /// If present, start an RPC server at the specified address
    #[clap(short, long, value_parser)]
    rpc_addr: Option<SocketAddr>,

    /// Default port used for connecting to the nodes
    #[clap(short, long, value_parser, default_value_t = ZCASH_P2P_DEFAULT_MAINNET_PORT)]
    node_listening_port: u16,

    /// The user agent the crawler sends in its Version message
    #[clap(long, value_parser, default_value = "/zero-census:0.1.0/")]
    user_agent: String,

    /// If present, write census-<UTC start>.ndjson.gz (one line per node that sent its
    /// Version message) and unanswered-<UTC start>.ndjson.gz (one line per attempted address
    /// that sent none) to this directory after each crawl interval and on exit, and
    /// gossip-<UTC start>.ndjson.gz (who told us about whom) on exit
    #[clap(long, value_parser)]
    export_dir: Option<PathBuf>,

    /// The Zcash tip height that tells Zcash nodes from Flux nodes
    /// [default: median start height of Zebra and Zakura peers]
    #[clap(long, value_parser)]
    zcash_tip: Option<i32>,

    /// If present, crawl for this many seconds, write the census, and exit
    #[clap(long, value_parser)]
    duration_secs: Option<u64>,

    /// For a crawl that keeps running. Every this many seconds, write the census of the nodes
    /// heard inside the window to its own folder, <export-dir>/<UTC>/, with a complete run
    /// record. The first one is written once the crawl has heard steadily for a whole window.
    /// Such a crawl waits five minutes before its first dial, so a restart keeps to one
    /// contact per host per five minutes. Needs --export-dir.
    #[clap(long, value_parser, requires = "export_dir")]
    snapshot_secs: Option<u64>,

    /// Stay connected to every node that lets us in, and read its height every five minutes. It
    /// takes one of the node's inbound slots for as long as it lasts.
    #[clap(long)]
    hold: bool,

    /// The window a snapshot covers, in seconds: a node whose last Version is older is left
    /// out. A node with full inbound slots answers about one try in 25, so at one try per
    /// five minutes the default of 2.5 hours holds most of the network.
    #[clap(long, value_parser, default_value_t = 9_000)]
    window_secs: u64,
    // TODO
    // #[clap(short, long, value_parser, default_value = "testnet")]
    // network: String,
}

fn start_logger(default_level: LevelFilter) {
    let filter = match EnvFilter::try_from_default_env() {
        Ok(filter) => filter
            .add_directive("tokio_util=off".parse().unwrap())
            .add_directive("mio=off".parse().unwrap()),
        _ => EnvFilter::default()
            .add_directive(default_level.into())
            .add_directive("tokio_util=off".parse().unwrap())
            .add_directive("mio=off".parse().unwrap()),
    };

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();
}

/// Parses and converts `String` values found in a `Vec` to valid `SocketAddr`.
///
/// # Input
///
/// Valid inputs can be in the following forms:
/// - IP + port (both IPv4 and IPv6 are valid)
/// - IP (can be DNS seeder, default_port will be appended)
/// - Hostname + port
/// - Hostname (can be DNS seeder, default_port will be appended)
fn parse_addrs(seed_addrs: Vec<String>, node_listening_port: u16) -> Vec<SocketAddr> {
    let mut parsed_addrs = Vec::with_capacity(seed_addrs.len());

    for seed_addr in seed_addrs {
        // First, try parsing as a `SocketAddr`.
        if let Ok(addr) = seed_addr.parse::<SocketAddr>() {
            parsed_addrs.push(addr);
            continue;
        }
        // User may supply an IP address without a port,
        // append default_port in that case.
        if let Ok(addr) = seed_addr.parse::<IpAddr>() {
            parsed_addrs.push(SocketAddr::new(addr, node_listening_port));
            println!(
                "no port specified for address: {}, using default: {}",
                seed_addr, node_listening_port
            );
            continue;
        }
        // If above failed, try to do a DNS lookup instead.
        //
        // We make sure to remove remove the port, and store it for later use, if it exists.
        // This is safe to do since we catch all IPv6 addresses above.
        let mut clean_addrs = seed_addr.clone();
        let mut addr_split: Vec<_> = seed_addr.split(":").collect();
        let mut port = node_listening_port; // DNS addresses use this port.
        if addr_split.len() > 1 {
            // Port should be the last item, remove it from addrs.
            if let Some(p) = addr_split.pop() {
                port = p.parse().unwrap();
            }
            clean_addrs = addr_split.into_iter().collect();
        }
        // Do the lookup on the clean address.
        let response = lookup_host(&clean_addrs);
        if let Ok(response) = response {
            for address in response.iter() {
                parsed_addrs.push(SocketAddr::new(*address, port));
                println!("DNS seed {} address added: {}", seed_addr, address);
            }
        } else {
            error!("failed to resolve address: {}", seed_addr);
        }
    }

    return parsed_addrs;
}

/// Writes the census export and its run record, and logs the outcome. The run is complete only
/// when `finished`, which is true only when a bounded run reached its duration.
fn write_census(census: &Census, dir: &Path, run_start: DateTime<Utc>, finished: bool) {
    match census.export(dir, run_start, Utc::now(), finished) {
        Ok(path) => info!("census written to {}", path.display()),
        Err(e) => error!("couldn't write census to {}: {}", dir.display(), e),
    }
}

/// How a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Interrupt,
    Duration,
}

impl Ended {
    /// Only a run that reached its duration is a finished census. Ctrl-C leaves it partial.
    fn finished(self) -> bool {
        self == Ended::Duration
    }
}

#[cfg(test)]
mod ended_tests {
    use super::Ended;

    #[test]
    fn only_a_run_that_reached_its_duration_is_finished() {
        assert!(Ended::Duration.finished());
        assert!(!Ended::Interrupt.finished());
    }
}

#[tokio::main]
async fn main() {
    start_logger(LevelFilter::INFO);
    let args = Args::parse();
    if args.snapshot_secs.is_some() {
        info!("waiting {RECONNECT_INTERVAL:?} before the first dial, in case this is a restart");
        sleep(RECONNECT_INTERVAL).await;
    }
    let run_start = Utc::now();
    let run_start_instant = tokio::time::Instant::now();
    let seed_addrs = parse_addrs(args.seed_addrs, args.node_listening_port);
    let crawl_interval = Duration::from_secs(args.crawl_interval);
    let export_dir = args.export_dir;
    let zcash_tip = args.zcash_tip;
    let duration_secs = args.duration_secs;
    let snapshot_every = args.snapshot_secs.map(Duration::from_secs);
    let window = chrono::Duration::seconds(args.window_secs as i64);

    // Create the crawler with the given listener address.
    let mut crawler = Crawler::new(args.user_agent).await;
    crawler.hold = args.hold;

    let mut network_metrics = NetworkMetrics::default();
    let summary_snapshot = Arc::new(Mutex::new(NetworkSummary::default()));

    // Initialize the RPC server if address is specified.
    let _rpc_handle = if let Some(addr) = args.rpc_addr {
        let rpc_context = RpcContext::new(Arc::clone(&summary_snapshot));
        let rpc_handle = initialize_rpc_server(addr, rpc_context).await;
        Some(rpc_handle)
    } else {
        None
    };

    crawler.enable_handshake().await;
    crawler.enable_reading().await;
    crawler.enable_writing().await;
    crawler.enable_disconnect().await;

    // Two seeders can name one node, and that is one contact.
    let mut seeded = HashSet::new();
    let seed_addrs: Vec<_> = seed_addrs
        .into_iter()
        .filter(|a| seeded.insert(network::host(a)))
        .collect();
    for addr in &seed_addrs {
        let crawler_clone = crawler.clone();
        let addr = *addr;

        tokio::spawn(async move {
            crawler_clone
                .known_network
                .nodes
                .write()
                .insert(addr, KnownNode::default());

            // Once the Version message is received in the process_message function,
            // GetAddr will be requested from the peer
            let _ = crawler_clone.connect(addr).await;
        });
    }

    // Wait for a single successful connection before proceeding.
    wait_until!(Duration::from_secs(30), crawler.node().num_connected() >= 1);

    // Wait for one of the seed nodes to respond with a list of addrs.
    let initial_node_count = crawler.known_network.num_nodes();
    wait_until!(
        Duration::from_millis(SEED_RESPONSE_TIMEOUT_MS),
        crawler.known_network.num_nodes() > initial_node_count,
        Duration::from_millis(SEED_WAIT_LOOP_INTERVAL_MS)
    );

    let crawler_clone = crawler.clone();
    let loop_export_dir = export_dir.clone();
    let crawling_loop_task = tokio::spawn(async move {
        let crawler = crawler_clone;
        let mut last_snapshot = Instant::now();
        let (mut steady, mut last_heard) = (run_start, None);
        loop {
            info!(parent: crawler.node().span(), "asking peers for their peers (connected to {})", crawler.node().num_connected());
            info!(parent: crawler.node().span(), "known addrs: {}", crawler.known_network.num_nodes());

            // Filter nodes that stuck in connected state for longer than 3 minutes
            for (addr, _) in crawler
                .known_network
                .nodes()
                .into_iter()
                .filter(|(_, node)| {
                    if crawler.hold && node.is_held() {
                        false
                    } else if node.state == ConnectionState::Connected {
                        if let Some(i) = node.last_connected {
                            i.elapsed().as_secs() >= MAX_WAIT_FOR_ADDR_SECS
                        } else {
                            true
                        }
                    } else {
                        false
                    }
                })
            {
                warn!(parent: crawler.node().span(), "disconnecting from node {} because it didn't send us proper addr message", addr);
                crawler.node().disconnect(addr).await;
                if let Some(node) = crawler.known_network.nodes.write().get_mut(&addr) {
                    node.state = ConnectionState::Disconnected;
                    node.last_disconnected = Some(Instant::now());
                    if !node.answered_dial() {
                        node.last_failure = Some("no Version within 3 min".into());
                    }
                }
            }

            // Random order within each retry class, then the most urgent class first.
            let now = Instant::now();
            let mut due: Vec<_> = crawler
                .known_network
                .nodes()
                .into_iter()
                .filter_map(|(addr, node)| Some((node.retry(now)?, addr)))
                .collect();
            due.shuffle(&mut rand::thread_rng());
            due.sort_by_key(|(retry, _)| *retry);

            let due = network::due_politely(
                &crawler.known_network.nodes(),
                &crawler.known_network.named_by(),
                &crawler.known_network.dials.read(),
                due,
                now,
            );
            for addr in due.into_iter().take(NUM_CONN_ATTEMPTS_PERIODIC) {
                if crawler.should_connect(addr) {
                    let crawler_clone = crawler.clone();
                    tokio::spawn(async move {
                        // Once the Version message is received in the process_message function,
                        // GetAddr will be requested from the peer
                        let _ = crawler_clone.connect(addr).await;
                    });
                }
            }

            sleep(crawl_interval).await;
            if crawler.hold {
                crawler.read_held_nodes().await;
            }
            if snapshot_every.is_some() {
                let window = window.to_std().unwrap_or_default();
                crawler.known_network.forget_unnamed(
                    Instant::now(),
                    window,
                    &crawler.held_once_named(),
                );
            }

            if let Some(dir) = &loop_export_dir {
                let nodes = crawler.known_network.nodes();
                let mut census = Census::new(&nodes, zcash_tip);
                census.gossip_full = crawler.known_network.gossip_full();
                write_census(&census, dir, run_start, false);

                let now = Utc::now();
                let newest = nodes
                    .values()
                    .filter_map(|n| n.readings.last())
                    .map(|r| r.at)
                    .max();
                steady = census::heard_steadily_since(steady, last_heard, newest, HEARING_GAP);
                last_heard = newest.or(last_heard);
                if snapshot_every.is_some_and(|every| {
                    census::snapshot_due(now - steady, window, last_snapshot.elapsed(), every)
                }) {
                    last_snapshot = Instant::now();
                    let gossip = crawler.known_network.gossip.read();
                    let full = crawler.known_network.gossip_full();
                    let since = now - window;
                    match census::write_snapshot(&nodes, &gossip, full, zcash_tip, dir, since, now)
                    {
                        Ok(folder) => info!("snapshot written to {}", folder.display()),
                        Err(e) => error!("couldn't write a snapshot to {}: {}", dir.display(), e),
                    }
                }
            }
        }
    });

    // Clone crawler and summary before we move them into a new thread.
    let crawler_clone = crawler.clone();
    let summary = Arc::clone(&summary_snapshot);

    thread::spawn(move || {
        loop {
            let start_time = Instant::now();

            if crawler.known_network.num_connections() > 0 {
                // Update graph, then create a summary and log it to a file. The graph drops an
                // old connection when it sees it, so the list lets go of it afterwards.
                network_metrics.update_graph(&crawler);
                crawler.known_network.remove_old_connections();
                let new_summary = network_metrics.request_summary(&crawler);

                // Aquire lock and replace old summary snapshot with the newly generated one.
                *summary_snapshot.lock() = new_summary;
            }

            let delta_time =
                Duration::from_secs(SUMMARY_LOOP_INTERVAL).saturating_sub(start_time.elapsed());

            if delta_time.is_zero() {
                warn!(parent: crawler.node().span(), "summary calculation took more time than the loop interval");
            }
            info!(parent: crawler.node().span(), "summary calculation took: {:?}", start_time.elapsed());

            thread::sleep(delta_time);
        }
    });

    // A bounded run ends after `duration_secs`, counted from process start.
    let run_end = async {
        match duration_secs {
            Some(secs) => sleep_until(run_start_instant + Duration::from_secs(secs)).await,
            None => std::future::pending().await,
        }
    };

    // Wait for Ctrl-c signal or the end of a bounded run, then abort crawling task.
    let ended = tokio::select! {
        _ = signal::ctrl_c() => {
            debug!(parent: crawler_clone.node().span(), "interrupt received, exiting process");
            Ended::Interrupt
        }
        _ = run_end => {
            info!(parent: crawler_clone.node().span(), "crawl duration reached, exiting process");
            Ended::Duration
        }
    };
    let finished = ended.finished();

    crawling_loop_task.abort();
    let _ = crawling_loop_task.await;
    // Taken before the shutdown: closing every open connection would mark each node still
    // in its handshake "closed before Version", and that would be our doing.
    let nodes = crawler_clone.known_network.nodes();
    crawler_clone.node().shut_down().await;

    let mut census = Census::new(&nodes, zcash_tip);
    census.gossip_full = crawler_clone.known_network.gossip_full();
    if let Some(dir) = &export_dir {
        // Gossip first, so a reader that waits for a complete run record finds every file.
        // shortcut: a killed run loses its gossip, write it each interval if that matters.
        let gossip = crawler_clone.known_network.gossip.read();
        let gossip_written = match write_gossip(&gossip, dir, run_start) {
            Ok(path) => {
                info!("gossip written to {}", path.display());
                true
            }
            Err(e) => {
                error!("couldn't write gossip to {}: {}", dir.display(), e);
                false
            }
        };
        drop(gossip);
        // A complete run record promises every file is there.
        write_census(&census, dir, run_start, finished && gossip_written);
    }

    // Print out summary of network metrics.
    let summary = summary.lock();
    info!(parent: crawler_clone.node().span(), "{}", summary);
    if let Err(e) = summary.log_to_file(LOG_PATH) {
        error!(parent: crawler_clone.node().span(), "couldn't write summary to file: {}", e);
    }

    // Print out the census summary and append it to the log file.
    println!("{census}");
    let appended = OpenOptions::new()
        .append(true)
        .create(true)
        .open(LOG_PATH)
        .and_then(|mut file| writeln!(file, "\n{census}"));
    if let Err(e) = appended {
        error!(parent: crawler_clone.node().span(), "couldn't write census summary to file: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[test]
    fn parse_addrs_test() {
        let addrs = vec![
            String::from("[::1]:12345"),
            String::from("2001:0db8:85a3:0000:0000:8a2e:0370:7334"),
            String::from("127.0.0.1"),
            String::from("192.0.2.235:54321"),
        ];
        let parsed_addrs = parse_addrs(addrs, ZCASH_P2P_DEFAULT_MAINNET_PORT);

        let correct_addrs = vec![
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 1)), 12345),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(
                    0x2001, 0x0db8, 0x85a3, 0x0000, 0x0000, 0x8a2e, 0x0370, 0x7334,
                )),
                ZCASH_P2P_DEFAULT_MAINNET_PORT,
            ),
            SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
                ZCASH_P2P_DEFAULT_MAINNET_PORT,
            ),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 235)), 54321),
        ];

        assert_eq!(parsed_addrs, correct_addrs)
    }
}
