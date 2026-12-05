# kg: ID Index, Faster Scan, Short Commands, New UI - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `kg <topic> <id>` answers in under 1 second on an indexed topic, with a parallel newest-first scan as fallback and a redesigned web UI.

**Architecture:** One Go binary. `kg serve` runs the web UI, HTTP API, and one indexer per configured topic writing `id -> partition, offset` into bbolt. The CLI asks the server over HTTP and scans the broker directly when the server is unreachable.

**Tech Stack:** Go 1.27, franz-go (`kgo`, `kadm`, `kfake` for tests), `go.etcd.io/bbolt` v1.5.0, stdlib `net/http`, plain HTML/CSS/JS embedded with `embed`.

**Spec:** `docs/superpowers/specs/2026-12-05-kafkagrep-id-index-design.md`

## Global Constraints

- Work on branch `feat/kg-id-index`, not `main`.
- Never join a consumer group or commit offsets.
- A fetch error or truncated scan is never reported as success.
- One binary, assets embedded, no CDN, no frontend framework or build step.
- Default listen `127.0.0.1:8080`; default server `http://127.0.0.1:8080`; default data dir `~/.local/share/kg`; default config `~/.config/kg/config.json`; env `KG_BROKERS`, `KG_SERVER`, `KG_LISTEN` override it.
- Default ID field `id`; default limit 1 for lookup, 50 for scan.
- Fetch size options change only if a benchmark shows a gain.
- CLI and UI copy is Indonesian, as in the spec.

## Review Focus

1. ID containing characters JSON may escape (`/`, `"`, non-ASCII): still found (Task 2).
2. Numeric ID above 2^53 (`9007199254740993`): exact match, no rounding (Task 2).
3. Empty topic returns "not found" at once; unknown topic returns an error naming it (Task 3).
4. Second `kg serve` on the same data dir: fails within seconds with a clear message, no hang (Task 5).
5. Scripts: exit 0 found, 1 not found, 2 error, 130 interrupted with a "hasil sebagian" note (Task 4).

## File Structure

| Path | Responsibility |
|---|---|
| `internal/scan/{filter,query,field}.go` | Matchers and JSON field lookup (moved from `cmd/kafkagrep`) |
| `internal/scan/{engine,plan,progress}.go` | Range planning, parallel newest-first consumption, progress |
| `internal/config/config.go` | Config file and env |
| `internal/index/{store,indexer,lookup}.go` | bbolt store, tailing indexer, lookup flow |
| `internal/server/{api,sse,ui}.go`, `internal/server/web/` | HTTP API and embedded UI (fonts move here) |
| `cmd/kg/{main,args,output}.go` | Argument parsing, subcommands, output |
| `cmd/seed/main.go` | Test data with `id` and record size |

`cmd/kafkagrep` is deleted in Task 4; its tests move with the code they cover.

---

### Task 1: Seed data and baseline

**Files:** Modify `cmd/seed/main.go`; create `cmd/seed/main_test.go`, `docs/benchmarks.md`.

**Interfaces:** Produces `buildRecord(i, size int, rng *rand.Rand) []byte` and flags `-size` (bytes, default 1024), `-partitions` (default 4). Record has `"id": "id-<i, 10 digits zero padded>"`.

- [ ] Create the branch: `git switch -c feat/kg-id-index`; commit the spec and this plan.
- [ ] Failing test `TestBuildRecord`: `buildRecord(7, 30000, rng)` is valid JSON, `id == "id-0000000007"`, `len >= 30000`.
- [ ] Implement; batch with asynchronous `Produce` and `Flush` so gigabytes seed in reasonable time. `go test ./cmd/seed` passes.
- [ ] Baseline needs a running broker. None is running here: ask the user before pulling or starting a Kafka image. Seed about 2 GB, time the current `kafkagrep` for an old ID, a recent ID, and a missing ID (`-mode=from-start -limit=1`), and record the numbers and machine in `docs/benchmarks.md`. If declined, write "baseline not measured".
- [ ] Commit `feat(seed): id field, record size, baseline`.

### Task 2: Matchers in `internal/scan`

**Files:** Move `filter.go`, `query.go` and their tests to `internal/scan/`; create `internal/scan/field.go`, `field_test.go`. `cmd/kafkagrep` imports the package so it keeps building.

**Interfaces:** Produces
- `type Matcher interface { Match(key, value []byte, headers []kgo.RecordHeader) (field, target string, ok bool) }` (safe for concurrent use)
- `func NewQueryMatcher(query string, caseInsensitive bool) (Matcher, error)` (invalid `/regex/` is an error)
- `func NewIDMatcher(field, id string) Matcher`
- `func LookupField(value []byte, path string) (string, bool)` (strings and numbers only; `json.Decoder.UseNumber`)

- [ ] Failing tests:
  - `TestLookupFieldBigNumber`: `{"id":9007199254740993}` gives `"9007199254740993", true`.
  - `TestLookupFieldRejects`: non-JSON, missing path, object value, `null`, bool all give `false`.
  - `TestIDMatcherEscaped`: values `{"id":"a\/b"}`, `{"id":"éx"}`, `{"id":"q\"z"}` (raw bytes) match ids `a/b`, `éx`, `q"z`.
  - `TestIDMatcherNotSubstring`: id `abc` does not match `{"id":"abcd"}` or `{"ref":"abc"}`.
  - `TestQueryMatcherBadRegex`: `/(/` returns an error.
- [ ] Run `go test ./internal/scan`: FAIL (undefined).
- [ ] Implement. The raw-bytes prefilter in the ID matcher applies only when the id is entirely `[A-Za-z0-9_.:-]`; otherwise always parse. Case-insensitive substring must not call `bytes.ToLower` on the value per record. Headers become a map only for matches.
- [ ] `go test ./...` passes. Commit `refactor: matchers into internal/scan with id matcher`.

### Task 3: Parallel newest-first engine

**Files:** Create `internal/scan/engine.go`, `plan.go`, `progress.go`, `engine_test.go`; move `parseSince`, dedupe, topic listing here with their tests.

**Interfaces:** Produces
```go
type Range struct { Topic string; Partition int32; Start, End int64 } // [Start, End)
type Options struct {
    Brokers []string; Topics []string; Regex string
    Since time.Time; FromOffset int64
    Ranges []Range            // when set, overrides topic planning
    Limit int                 // <=0 unlimited
    Matcher Matcher
    ChunkRecords int64        // default 5000, doubles per round up to 200000
    Clients, Workers int      // defaults min(4, partitions), GOMAXPROCS
    IdleTimeout time.Duration // default 30s
    Progress *Progress
}
type Result struct { Matches int; Scanned, Bytes int64; Checked []Range }
func Run(ctx context.Context, o Options, emit func(Match)) (Result, error)
func PlanRanges(ctx context.Context, cl *kgo.Client, o Options) ([]Range, error)
func ParseSince(s string) (time.Time, error)
var ErrStalled error
func (p *Progress) Snapshot() ProgressSnapshot // Scanned, Total, Bytes, Partitions
```
`Match` keeps its current fields and JSON tags. `ParseSince` now returns an error on garbage instead of warning.

- [ ] Failing tests against `kfake` (helper `newCluster(t, partitions, topic) []string`, `produce(t, brokers, topic, values...)`):
  - `TestRunFindsAllAcrossPartitions`: 4 partitions, 20000 records, 4 known matches, unlimited: `Matches == 4`, `Scanned == 20000`.
  - `TestRunNewestFirstStopsEarly`: match is the last record, `Limit 1`, `ChunkRecords 100`: found and `Scanned <= 400`.
  - `TestRunLimitKeepsNewest`: 5 matches in one partition, `Limit 2`: the two highest offsets, newest emitted first.
  - `TestRunFetchError`: `ControlKey` on Fetch returns `TOPIC_AUTHORIZATION_FAILED`: error is non-nil.
  - `TestRunStalled`: `Ranges` with `End` 1000 on a 10-record partition, `IdleTimeout 500ms`: `errors.Is(err, ErrStalled)`.
  - `TestRunTransactionalTail`: partition ending in a commit marker completes without error.
  - `TestRunEmptyTopic` returns zero matches, nil error, under 2s; `TestRunUnknownTopic` error contains the topic name.
  - `TestRunCancel`: cancelled context gives `context.Canceled`.
- [ ] Run: FAIL.
- [ ] Implement. Each round takes `[max(Start, hi-chunk), hi)` from every partition; partitions are spread over `Clients` clients reused across rounds (`AddConsumePartitions` / `RemoveConsumePartitions`); fetched partition batches go to `Workers` goroutines. Use `kgo.KeepControlRecords()` so offsets reach the end past markers; a chunk is done at the first offset `>= chunkEnd-1`. After a round, sort its matches by timestamp descending, keep at most the remaining limit, emit, stop if the limit is reached. Any fetch error returns. Progress counters are atomics.
- [ ] `go test -race ./internal/scan` passes. Commit `feat(scan): parallel newest-first engine`.

### Task 4: Config and `kg` command (scan only)

**Files:** Create `internal/config/config.go` + test, `cmd/kg/{main,args,output}.go` + `args_test.go`; move the SSE handler, UI, and fonts to `internal/server/` using the new engine; delete `cmd/kafkagrep`; update `.gitignore`.

**Interfaces:** Produces
```go
type IndexTopic struct { Topic, Field string }
type Config struct { Brokers []string; Server, Listen, DataDir string; Index []IndexTopic } // json: brokers, server, listen, data_dir, index[].topic|field
func Load(path string, getenv func(string) string) (Config, error) // missing file = defaults; brokers default localhost:9092

type Command struct { Name string /* "serve"|"status"|"search" */; Topic, Term, Field, Since, ConfigPath string; Text, IgnoreCase, JSON bool; Limit int; FromOffset int64 }
func parseArgs(args []string) (Command, error)
func server.New(cfg config.Config) (http.Handler, error)
```
Flags: `-t`, `-f`, `-s`, `-n`, `-i`, `--from-offset`, `--json`, `--config`. A topic argument of `/re/` is a regex; commas make a list. `--` ends subcommand detection so a topic named `serve` is reachable.

- [ ] Failing tests: `TestParseArgsFlagsAnywhere` (`news-raw abc -s 6h` equals `-s 6h news-raw abc`), `TestParseArgsDefaults` (limit 1 lookup, 50 with `-t`; field empty means "from config, else id"), `TestParseArgsMissingTerm` (error showing usage), `TestParseArgsDashDash`, `TestLoadDefaults`, `TestLoadEnvOverrides`, `TestLoadExpandsTilde`, `TestLoadBadJSON` (error names the file), `TestExitCode` (found 0, none 1, error 2, cancelled 130).
- [ ] Run: FAIL. Implement. Output: aligned table with value preview on a terminal; NDJSON when stdout is not a character device or `--json`; logs on stderr. An interrupted run prints "hasil sebagian". `ID` search uses `NewIDMatcher` with `scan.Run`.
- [ ] `go test ./...` and `go build ./cmd/kg` pass. Commit `feat!: replace kafkagrep flags with kg command`.

### Task 5: Index store and indexer

**Files:** Create `internal/index/{store,indexer}.go` + tests.

**Interfaces:** Produces
```go
type Position struct { Partition int32; Offset, Timestamp int64 }
type Entry struct { ID string; Position }
type Meta struct { TopicID, Field string; Indexed, Skipped int64 }
func Open(dir string) (*Store, error)          // file dir/index.db, 2s lock timeout
func (s *Store) Close() error
func (s *Store) Put(topic string, partition int32, next int64, entries []Entry, skipped int) error // one transaction
func (s *Store) Lookup(topic, id string) ([]Position, error) // newest first by timestamp, then offset
func (s *Store) Next(topic string) (map[int32]int64, error)
func (s *Store) Delete(topic, id string, p Position) error
func (s *Store) Prune(topic string, logStart map[int32]int64) (int, error)
func (s *Store) Meta(topic string) (Meta, error)
func (s *Store) Reset(topic string, m Meta) error

type Status struct { Topic, Field string; Indexed, Skipped, Lag int64; Percent float64; SizeBytes int64; Error string }
func NewIndexer(s *Store, brokers []string, t config.IndexTopic) *Indexer
func (ix *Indexer) Run(ctx context.Context) error
func (ix *Indexer) Status() Status
```
Key: `id | 0x00 | partition (BE32) | offset (BE64)`, value timestamp (BE64); match only keys of length `len(id)+13`.

- [ ] Failing tests: `TestStoreRoundTrip` (two versions, newest first; `a` does not return `ab`), `TestStorePutPersistsNext` (reopen keeps entries and offsets), `TestStorePrune`, `TestOpenLocked` (second `Open` errors within 5s, message mentions "kg serve"), `TestIndexerBackfillAndTail`, `TestIndexerResume` (stop midway, restart: `Indexed` equals record count, no duplicates), `TestIndexerRetention` (`DeleteRecords` then restart: starts at log start, pruned), `TestIndexerTopicRecreated`, `TestIndexerFieldChanged`, `TestIndexerSkipsNonJSON` (`Skipped` counted).
- [ ] Run: FAIL. Implement. Start at saved offset, else earliest; reset the topic when topic ID or field differs or saved offset exceeds the end offset. Refresh partitions every 30s, prune hourly (both intervals unexported fields so tests shorten them). Errors go to `Status.Error` and retry with backoff capped at 30s.
- [ ] `go test -race ./internal/index` passes. Commit `feat(index): bbolt store and indexer`.

### Task 6: Lookup, API, `serve` and `status`

**Files:** Create `internal/index/lookup.go` + test, `internal/server/api.go` + test; modify `internal/server/sse.go`, `cmd/kg/main.go`.

**Interfaces:** Produces
```go
const TailThreshold = 10000 // unindexed records below which the tail is checked before answering
type LookupRequest struct { Topic, Field, ID string; Limit int; Since time.Time }
type LookupResult struct { Matches []scan.Match; Source string /* "index"|"scan"|"index+scan" */; Checked []scan.Range; MayHaveNewer, Indexed bool; ElapsedMS int64 } // json snake_case
func Lookup(ctx context.Context, s *Store /* may be nil */, brokers []string, r LookupRequest) (LookupResult, error)
```
HTTP: `GET /api/lookup?topic=&id=&field=&limit=&since=`; `GET /api/topics` returns `[{name, index: Status|null}]`; `GET /api/search` keeps its events, `progress` gains `total, bytes, rate_bps, eta_ms`, `done` gains `bytes, source`.

- [ ] Failing tests: `TestLookupIndexHit` (`Source "index"`), `TestLookupNewerInTailWins`, `TestLookupBackfillingReportsMayHaveNewer`, `TestLookupMissScansOnlyUnindexed` (`Checked` starts at saved offset), `TestLookupStaleEntry` (record deleted: entry dropped, falls back), `TestLookupUnindexedTopic` (`Indexed false`), `TestLookupFieldDiffersFromIndex` (index ignored), `TestAPILookup`, `TestAPITopics`, `TestSSEError` (fetch failure emits `error`, never `done`).
- [ ] Run: FAIL. Implement the spec's six-step flow. A fetched record is valid only if its offset equals the position and the ID matcher still matches. With `index+scan`, merge newest first and dedupe by partition and offset.
- [ ] `kg serve` opens the store, starts indexers, serves, and shuts down cleanly on SIGINT. `kg <topic> <id>` calls `/api/lookup`; connection refused prints "server tidak terjangkau, scan langsung" on stderr and calls `Lookup` with a nil store; other server errors exit 2. Output names the source; an unindexed topic suggests adding it to config. `kg status` prints per-topic percent, lag, skipped, size.
- [ ] `go test -race ./...` passes. Commit `feat: id lookup through kg serve`.

### Task 7: New UI

**Files:** Create `internal/server/web/{index.html,app.css,app.js}`; modify `internal/server/ui.go` (embed and serve `web/`); delete the HTML string.

**Interfaces:** Consumes the Task 6 HTTP API.

- [ ] Failing test `TestUIAssets`: `/`, `/app.css`, `/app.js`, a font all return 200 with matching content types; no `http://` or `https://` asset URL in the HTML or CSS.
- [ ] Implement the spec's UI section: header index status; topic autocomplete; `ID|Teks` toggle defaulting to ID for indexed topics; ranges `1h 6h 1d all`; progress line with percent, bytes read, estimated total (bytes per record times total records), MB/s, ETA, Stop; list newest first beside a detail pane (below the row under 800px) with highlight, key, headers, timestamp, Copy; light and dark from `prefers-color-scheme`; `/`, `Enter`, `Esc`, arrows; search state in the URL; distinct states for empty, not found (with checked range), may-have-newer, stopped (partial), and error. Record values are untrusted: escape before any `innerHTML`.
- [ ] `go test ./...` passes. Verify in the built-in browser against seeded data: each state above, both themes, narrow width, a value containing `<img src=x onerror=alert(1)>` renders as text, console has no errors.
- [ ] Commit `feat(ui): list and detail layout with index status`.

### Task 8: Docker, README, benchmark

**Files:** Modify `Dockerfile`, `compose.yml`, `README.md`, `docs/benchmarks.md`.

- [ ] Image builds `/app/kg`; compose runs `serve` with `KG_BROKERS`, `KG_LISTEN=0.0.0.0:8080`, port published as `127.0.0.1:8080:8080`, a volume for the data dir, and a mounted config file example.
- [ ] README: commands, config, index behaviour, SSH tunnel for remote use, limitations. Remove claims that were not re-measured.
- [ ] Repeat the Task 1 measurements plus: backfill time, index size, indexed lookup latency. Record actual numbers; if lookup is not under 1s, say so. Try fetch size options and adopt only a measured gain.
- [ ] `go vet ./... && go test -race ./...` and `docker build -t kg:local .` pass. Commit `docs: kg usage and benchmarks`.
