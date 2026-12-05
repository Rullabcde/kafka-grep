# kg

Find Kafka messages by ID or text. `kg` answers ID lookups from a local index and scans the
broker, newest first, for everything else.

It never joins a consumer group and never commits offsets. It reads committed data only:
aborted and still-open transactions are not shown.

```bash
kg news-raw 3f9c2a1b7d4e48f6
```

## Install

Requires Go 1.27 or newer.

```bash
go build -o kg ./cmd/kg
```

## Commands

```text
kg <topic> <id>             find messages by ID
kg <topic> <text> -t        text, /regex/, or value.x == "y"
kg serve                    web UI and indexer
kg status                   index progress, lag and size

  -f field        ID field (default: from config, else "id")
  -s 6h           only messages since: 1d, 12h, 30m, RFC3339, unix seconds
  -n count        maximum results (default 1 for ID, 50 with -t)
  -i              ignore case (with -t)
  --from-offset n start at this offset
  --json          NDJSON (automatic when piped)
  --config path   config file
```

`<topic>` may be a comma separated list or a `/regex/` (a regex always scans). Use `--` for a
topic named `serve` or `status`, or an ID starting with `-`.

Exit codes: 0 found, 1 not found, 2 error, 130 interrupted (results are partial).

```bash
kg news-raw 3f9c2a1b --json | jq -r '.value | fromjson | .title'
```

## Config

`~/.config/kg/config.json`:

```json
{
  "brokers": ["localhost:9092"],
  "server": "http://127.0.0.1:8080",
  "listen": "127.0.0.1:8080",
  "data_dir": "~/.local/share/kg",
  "index": [{ "topic": "news-raw", "field": "id" }]
}
```

`allowed_hosts` (list) adds host names the web server answers to; IP addresses, `localhost` and
the `listen` host are always accepted, other names get 403.

`KG_BROKERS`, `KG_SERVER` and `KG_LISTEN` override the file. `field` is a dotted path into a
JSON value (`data.article.id`); only strings and numbers are indexed.

## How the index works

`kg serve` reads each configured topic from its earliest offset, then follows it, storing
`id -> partition, offset` in `data_dir/index.db`.

- The first pass reads the whole topic once. It resumes where it stopped after a restart.
- A lookup checks messages not yet indexed first when there are at most 10,000, so a newer
  version wins. Further behind, an indexed answer returns at once with a "may have newer" note.
- Entries removed by retention or compaction are dropped. A recreated topic or a changed
  `field` rebuilds the index.
- Messages that are not JSON, or lack the field, are counted as skipped (see `kg status`).
- Only one `kg serve` can use a data directory.

When the server cannot be reached, `kg` says so and scans the broker directly. Every ID answer
names its source and what was actually read.

## Web UI

`kg serve`, then open <http://127.0.0.1:8080>. Results are listed newest first beside the
message detail. Keys: `/` focus search, `Enter` search, `Esc` stop (keeps partial results),
arrows move between results. The address bar holds the search, so it can be shared.

The server has **no authentication** and listens on loopback only. To use it on a remote
host, forward the port:

```bash
ssh -L 8080:127.0.0.1:8080 user@server
```

Run `kg serve` close to the brokers: scans and the first index pass are limited by bandwidth.

## Docker

Edit `kg.example.json` to list your topics, then:

```bash
KAFKA_BROKERS=kafka.example.com:9092 docker compose up -d --build
```

```bash
docker compose exec kg kg news-raw 3f9c2a1b
```

## HTTP API

| Endpoint | Returns |
|---|---|
| `GET /api/lookup?topic=&id=&field=&limit=&since=&from=` | JSON: `matches, source, checked, may_have_newer, indexed` |
| `GET /api/search?topics=&regex=&q=&since=&from=&limit=&ci=` | server-sent events: `match, progress, done, error` |
| `GET /api/search?topics=<one>&id=` | the same events for an ID lookup |
| `GET /api/topics` | topics, with index status where indexed |

## Performance

See [docs/benchmarks.md](docs/benchmarks.md). Only measured against an in-memory fake broker
so far. Scanning reads newest first: recent messages are found quickly, while an old message in
an unindexed topic means reading almost everything.

## Limitations

- No TLS or SASL.
- Index and field lookup need JSON values; no Avro or Protobuf.
- Ordering across partitions follows the scan rounds; it is not a strict global order.
- If a broker stops delivering before a scan reaches its end (30 s), the scan reports an
  incomplete result instead of success.

## Development

```bash
go test -race ./...
```

Tests use an in-memory broker; no Kafka needed. `cmd/seed` writes sample data to a real one:

```bash
go run ./cmd/seed -brokers=localhost:9092 -topics=news-raw -n=100000 -size=30000
```

```text
cmd/kg            arguments, output, serve and status
cmd/seed          sample data
internal/scan     matching and the parallel newest-first scan
internal/index    index store, indexer, lookup
internal/server   HTTP API and embedded web UI
internal/config   config file and environment
```
