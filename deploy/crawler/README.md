# Census crawler deployment

The crawler runs all the time as a systemd service, on a host whose address it shares with no other Zcash peer. Zebra counts connections per address, so a second peer there would break the crawler's rule of one contact per host per five minutes. It runs outside Docker, since Docker's default bridge has no IPv6 route.

## Release

Push a tag `crawler-v<version>`. The `crawler release` workflow runs the crawler's tests, builds the x86_64 Linux binary, and attaches it to a release with its SHA-256.

## Install or update

On the host, as root, with the unit file from the same tag:

```sh
V=crawler-v0.1.0
cd "$(mktemp -d)"
curl -fsSLO "https://github.com/ShieldedLabs/ziggurat-zcash/releases/download/$V/crawler-x86_64-linux"
curl -fsSLO "https://github.com/ShieldedLabs/ziggurat-zcash/releases/download/$V/crawler-x86_64-linux.sha256"
curl -fsSLO "https://raw.githubusercontent.com/ShieldedLabs/ziggurat-zcash/$V/deploy/crawler/zcash-crawler.service"
sha256sum -c crawler-x86_64-linux.sha256 &&
  install -m 755 crawler-x86_64-linux /usr/local/bin/crawler &&
  install -m 644 zcash-crawler.service /etc/systemd/system/ &&
  systemctl daemon-reload && systemctl enable zcash-crawler && systemctl restart zcash-crawler
```

Stop every other crawl of ours first, and wait five minutes, since two crawlers do not know of each other's contacts.

## Check

```sh
systemctl status zcash-crawler          # active, with its memory use
journalctl -u zcash-crawler -n 20       # the first dial comes after five minutes
ls /var/lib/zcash-crawler/census        # a folder per snapshot, the first after about 2.5 hours
```

## Data

A snapshot is written every half hour to `/var/lib/zcash-crawler/census/<UTC>/`. The files hold node addresses, so keep them private. They are the only copy until they are copied elsewhere:

```sh
rsync -a --exclude '.*' root@<host>:/var/lib/zcash-crawler/census/ <folder>/
```

Nothing deletes old snapshots. At 1 to 2 MB each, a year comes to about 18 to 35 GB.
