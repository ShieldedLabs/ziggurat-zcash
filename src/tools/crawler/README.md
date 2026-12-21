# Network crawler

## Running

The network crawler uses optional features and dependencies, which **must** be enabled in order for the binary to compile. These can be enabled by supplying `--features crawler` when running the command. 

The following command will print the command line options for the crawler:

```fish
$ cargo run --release --features crawler --bin crawler -- --help

OPTIONS:
    -c, --crawl-interval <CRAWL_INTERVAL>
            The main crawling loop interval in seconds [default: 5]

    -h, --help
            Print help information

    -r, --rpc-addr <RPC_ADDR>
            If present, start an RPC server at the specified address

    -s, --seed-addrs <SEED_ADDRS>...
            A list of initial standalone IP addresses and/or DNS servers to connect to

    -n, --node-listening-port <NODE_LISTENING_PORT>
            Default port used for connecting to the nodes [default: 8233]

    -V, --version
            Print version information
```

`--seed-addrs` \ `--dns-seed` is the only required argument and needs at least one specified address for it to run.

## Census

The crawler advertises protocol version 170210 (NU8) and the user agent `/zero-census:0.1.0/` (change it with `--user-agent`).

- `--export-dir <dir>` writes `census-<UTC start>.ndjson.gz` after each crawl interval and on exit. Each write replaces the file of the same run. The file has one JSON line per node that sent its Version message: `ip`, `port`, `protocol_version`, `user_agent`, `services`, `start_height`, `relay`, `first_seen`, `last_seen`, `handshake_ms`, `chain`, `clock_offset_s`, `attempts`, `versions`, and `readings` (time, height and clock offset of the newest 64 readings, one per Version and, with `--hold`, one per height read over a held connection, which repeats the clock offset of the latest Version). `clock_offset_s` is the node's clock minus ours at its latest Version, including the message's travel time. Zebra rounds its time down to 5 minutes. `versions` of `attempts` is roughly how often the node let us in. `versions` counts Version messages, capped at `attempts`, because a peer can send two on one connection. `attempts` also counts dials the crawler refused itself, at its connection limit or while already connecting, so that share can read low.
- With `--export-dir`, `unanswered-<UTC start>.ndjson.gz` has one line per attempted address that sent no Version: `ip`, `port`, `attempts`, `tcp_connected` (on any attempt, or in a snapshot, on any inside its window), `reason` (of the latest attempt). It is written with the census.
- With `--export-dir`, `run-<UTC start>.ndjson.gz` has one line about the run: `run_start`, `written_at`, `complete` (true only when a `--duration-secs` run reached its end and its census and gossip were written, so a run stopped with Ctrl-C or SIGTERM, or one without `--duration-secs`, stays false), `gossip_full` (true when gossiped addresses were turned away at the total cap, which is first come, first kept), the funnel counts `known`, `attempted`, `connected`, `sent_version`, the newest `last_seen` of any node as `newest_version`, and `tip`. A reader should treat a census whose run has `complete` false, or whose `newest_version` is far behind `written_at`, as partial.
- With `--export-dir`, `gossip-<UTC start>.ndjson.gz` has one line per address a node told us about: `from`, `addr`, `services`, `last_seen` (Unix seconds, as `from` says). It shows that `from` heard of `addr`. Whether the two are connected is unknown. It keeps up to 5,000 addresses per node, 20,000 per IPv4 address or IPv6 /48 and 500,000 in all, and is written on exit.
- These files hold node addresses. Keep them private.
- `chain` is `flux` when the port is 16125, the user agent contains "flux", or `start_height` is more than 100,000 blocks from the Zcash tip. Otherwise it is `zcash`. The height rule skips Zebra and Zakura, because Flux forked zcashd.
- `--zcash-tip <height>` sets the tip. Without it, the tip is the median start height of Zebra and Zakura peers.
- `--snapshot-secs <n>` is for a crawl that keeps running. Every n seconds it writes the census of the last `--window-secs` (2.5 hours by default) to `<export-dir>/<UTC>/`, once the crawl has heard steadily for a whole window. A node silent for the whole window is in the unanswered file, and `still_running` is true in the run record. The crawl waits 5 minutes before its first dial, so a restart keeps to the 5 minutes above. It forgets an address that no peer has named and that took no connection inside the window, so `known` and the gossip file cover the window. `attempts` and `versions` count from the start of the crawl.
- `--duration-secs <n>` crawls for n seconds (after the 5 minute wait, when `--snapshot-secs` is given), writes the census, and exits 0.
- On exit, the crawler prints a census summary without Flux nodes (counts by implementation and version, the share ready for NU8 at protocol 170210 or higher, and the user agents behind it) and appends it to `crawler-log.txt`. The summary starts with the crawl funnel (known, attempted, TCP connected, sent Version) and the top reasons nodes sent no Version.
- Many listening nodes have full inbound slots. They accept TCP and close the connection before they send a Version. The crawler contacts a host (an IPv4 address or an IPv6 /64) at most once in 5 minutes, counted from the end of the last contact, whatever the outcome. Zebra and Zakura drop a reconnect from the same IP within 119 seconds. Addresses that fail at the TCP level back off for up to 32 minutes.
- Each IP is dialed on one port at a time: 8233 first when a peer names it, then the one that the most peers name, with one vote per IPv4 address or IPv6 /48. A port that takes a connection is held for a day, and for as long after as it sends Versions. Until a port connects, the votes can move the next dial, since the first one comes when few peers have named the host, up to 3 ports a day. Peers name up to dozens of ports for one IP, and trying them all would be a port scan. A second node behind the same IP is missed.
- An Addr message of over 1,000 addresses is ignored, and so are private addresses. A user agent is cut at 256 characters, and a message over 64 KB is refused, except one up to 256 KB for each open headers request. The crawler knows at most 100,000 addresses, 1,000 of them in one IPv4 address or IPv6 /48. A `known` near 100,000 in the run record means it is full and turns new ones away.
- `--hold` keeps the connection to every Zcash node that sends its Version, for as long as the node keeps it, up to 8 nodes in one IPv4 address or IPv6 /48 and 1,000 in all, which leaves 200 connections for dials. Flux nodes, by the port and user agent rule above, are let go as before. A held node is asked for addresses every 10 minutes, when Zebra renews its answer, and a held zcashd node's address list stays for as long as it is held, since zcashd answers only one request a connection. It is asked for its height 5 minutes after each reply. A request with no reply stays open for 15 minutes, and a reply is read only against the request it answers. A held node with no reading for 30 minutes is let go, and its next Version says where it is. A reading needs 3 votes, which come from Versions, so early in a run held nodes cycle this way until the votes are in. Each reading renews its port's hold.
- Heights: the crawler asks for the headers after blocks that 3 operators have shown it and counts the reply, and the offset to real heights is the median of the Version heights, with one vote per operator. Once 3 operators have voted, each height read updates `start_height`, `last_seen` and `readings`. Only Zebra and Zakura nodes shape those blocks and votes, since Flux can pass as zcashd. zcashd nodes are held and read all the same. Replies from 3 operators confirm the first block. Until then, if 3 operators know none of our blocks and outnumber those that confirm it, as after a reorg, the blocks and votes start again. A node whose reply ends under a newer block it was asked with, or under all of them, is behind by more than one reply. It is let go, and its next Version says where it is. A full reply from our newest block extends the blocks to ask with, so they catch up after a pause. The crawler says it serves no blocks, so Zebra asks other peers for them. A held node gives up one of its inbound slots for as long as it lasts.
- A crawler only sees listening nodes with a free inbound slot. Coverage grows with run time, so prefer long runs. On a Mac, run under `caffeinate -i`: the run clock stops while the Mac sleeps.

## Metrics

The crawler collects some data for each node it visits, then aggregates it and compiles related metrics. By default, it will only print and log these on exit (`Ctrl-C`) to a file called `crawler-log.txt`, unless the `--rpc-addr` argument is supplied, in which case these metrics will also be made available to RPC requests.

Fetching metrics from the RPC via `cURL` (piping through [`jq`](https://github.com/stedolan/jq) for prettier output):

```fish
$ curl --data-binary '{"jsonrpc": "2.0", "id":0, "method": "ge
tmetrics", "params": [] }' -H 'content-type: application/json'
 http://127.0.0.1:54321/ | jq .result
```

A sample of the data we collect and metrics we compute (obtained via RPC):

```json
{
  "num_known_nodes": 13654,
  "num_good_nodes": 2066,
  "num_known_connections": 1888893,
  "num_versions": 2019,
  "protocol_versions": {
    "170017": 10,
    "170018": 1958,
    "170016": 1,
    "170100": 50
  },
  "user_agents": {
    "/MagicBean:4.0.1/": 1,
    "/MagicBean:5.1.0-rc1/": 2,
    "/MagicBean:5.1.0/": 28,
    "/MagicBean:5.0.2/": 7,
    "/MagicBean:5.2.0/": 2,
    "/MagicBean:6.0.0/": 1957,
    "/MagicBean:5.1.1/": 1,
    "/Zebra:1.0.0-beta.10/": 1,
    "/MagicBean:6.0.0(bitcore)/": 1,
    "/MagicBean:5.0.0/": 19
  },
  "crawler_runtime": {
    "secs": 145,
    "nanos": 298240944
  },
  "density": 0.020101430617415265,
  "degree_centrality_delta": 1178,
  "avg_degree_centrality": 274
}
```
