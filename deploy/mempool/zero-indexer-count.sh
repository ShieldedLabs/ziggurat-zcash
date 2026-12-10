#!/bin/sh
# Adds the last two weeks' zero-indexer migrations to the totals, and writes the site's data
# file to data/zero-indexer/zero_indexer.yaml. Cron runs it each Monday (see README); a run
# counts through the last period end not yet counted, or nothing. A period ends every second
# Sunday 23:59:59 UTC, on send-tap's schedule. Only totals are kept; the run writes no txid.
set -eu
cd "$(dirname "$0")"
mkdir -p data/zero-indexer

# Last Sunday, UTC. On a Monday that is yesterday.
sunday=$(date -u -d "last sunday" +%F)

# A container of its own, so the count's memory stays out of the listener's cap.
docker compose run --rm --no-deps listener mempool-listener \
  --config /etc/mempool/mempool.toml \
  --zero-indexer-count /data/zero-indexer/state.json \
  --through "$sunday" \
  --site-file /data/zero-indexer/zero_indexer.yaml \
  "$@"
