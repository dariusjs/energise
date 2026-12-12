# Changelog — energise

Newest version first. Each version records what shipped, why, and how it
was verified. Completed [plan.md](../plan.md) items are documented here and
removed from the plan; version numbers increment per shipped batch of work.

## 0.5.0

Worked on branch `feature/phase3-stability`, 2026-12-12 — Phase 3 of the
reliability plan ([plan.md](../plan.md)).

### Added (plan phase 3)

#### HTTP health endpoint reporting serial freshness and InfluxDB state (Phase 3.10)

- New module `src/health.rs` (declared in both the lib and the binary,
  like the other shared modules): a dependency-free HTTP server on a raw
  `tokio::net::TcpListener` — the plan's suggested alternative to pulling
  in a web framework — serving `GET /health`. The JSON body is
  hand-rolled with `format!`: every value is a number or boolean, so no
  serialiser is needed.
- Response: HTTP 200 while the last received frame is younger than
  `HEALTH_MAX_AGE_SECS` (default 15s), 503 otherwise — a watchdog can
  just probe the status code. The body reports `last_frame_age_secs`
  (now − the `last_frame_ms` atomic the reader already stamps),
  `influxdb_ok`, and the loss counters (`frames_received`,
  `frames_skipped`, `store_errors`, `parse_errors`). Anything other than
  `GET /health` gets a 404.
- This closes the gap the heartbeat *file* leaves: the file stays fresh
  whenever the reader thread runs, even when the process is
  alive-but-useless (stuck retrying InfluxDB at boot, or a meter that
  never enumerates). The endpoint distinguishes "alive" from "actually
  collecting and storing". The heartbeat file writer is unchanged for
  existing deployments; if a watchdog migrates to probing the endpoint,
  `HEARTBEAT_FILE` becomes optional — keep the file until all deployments
  have moved.
- New `INFLUXDB_OK: AtomicBool` in `src/dsmrlib/worker.rs`, set `true`
  after a successful write and `false` once a write exhausts its retries
  (intermediate retry failures leave it unchanged — it reflects the last
  settled outcome). It starts `false`, so a process stuck before its
  first successful write reports the store as down.
- Configuration in `main.rs`: `HEALTH_ADDR` (default `127.0.0.1:8080` —
  loopback only by default) and `HEALTH_MAX_AGE_SECS` (default 15). A
  bind failure or an unparseable max-age is logged and the endpoint
  skipped or defaulted — collection never depends on the health endpoint.
- Test: `health_endpoint_reports_fresh_then_stale` in `tests/pipeline.rs`
  — binds an ephemeral port (`0`), probes with `reqwest` (already a
  dependency): 200 with all body fields while the stamp is fresh, then
  503 after the stamp is rolled back past the threshold. Counter
  *values* are not asserted (process-global, parallel tests); the status
  codes are the contract.

### Fixed (plan phase 3)

#### Bounded InfluxDB startup retry (Phase 3.1)

- `InfluxDbClient::setup_database` (`src/influx_wrapper/influx.rs`) retried
  `ensure_database` **forever** with exponential backoff. If InfluxDB was down
  at boot, the process stayed alive but collected nothing — and because the
  heartbeat writer is only spawned after `setup_database` succeeds, the
  heartbeat file was never seeded, leaving an external watchdog nothing to
  observe. Retrying forever also defeated the systemd restart backstop.
- Added `SETUP_RETRY_BUDGET = 10 minutes`, tracked across loop iterations with
  a start `Instant` and an attempts counter. Each failure still logs an
  `error!` line (per-attempt retry history stays visible), but once the
  elapsed time passes the budget the loop returns `Err` with a message naming
  the address, attempt count, elapsed seconds, and last error — and the
  process exits so systemd's `Restart=on-failure` can start a fresh one.
- **Deviation from the plan**: plan.md item 1 claimed "`main` already
  propagates this, so the process exits non-zero." Reading `main.rs` showed
  the `Err` arm only logged the error and returned normally — exit code 0,
  which `Restart=on-failure` does **not** act on. Fixed in `src/main.rs`: the
  arm now logs the error and calls `std::process::exit(1)`, matching the
  existing fail-fast arms for missing env vars.
- Testability: as the plan anticipated, the budget-exhaustion path is hard to
  exercise without injecting a clock or a fake client, so the check was
  extracted into a small pure helper `retry_budget_exhausted(elapsed, budget)`
  and unit-tested at the boundary (`retry_budget_trips_once_exhausted`):
  below the budget is false, exactly at and past it is true.

#### Rate-limit parse-error logging (Phase 3.3)

- A meter firmware change or a flaky cable produces one `error!` line per
  frame, forever — ~86k lines/day on the Pi. The `PARSE_ERRORS` counter
  already tracked the rate of lost frames; the log volume itself was the
  remaining failure mode on an embedded target.
- `read_frames` (`src/dsmrlib/serial.rs`) now logs the **first 5** parse
  errors in full, then **every 100th** one, each noting the running total.
  The counter still increments on every error and the reader-exit summary
  still reports the full total, so the data-loss rate stays fully visible —
  only the per-frame log is sampled.
- The gating rule is a pure helper, `should_log_parse_error(total)`,
  unit-tested at its boundaries (the first-5 window, the silent gap between
  it and the 100th, the every-100th hits) — the same testability approach
  as the 3.1 retry-budget helper.
- No new dependencies; a counter check keeps it in the spirit of the
  existing code. Small deviation from the plan's wording: clippy's
  `manual_is_multiple_of` lint (Rust 1.100) prefers
  `total.is_multiple_of(100)` over the plan's `total % 100 == 0`.
- Plan item 2's checksum-mismatch logging should follow this same pattern
  when implemented (cross-referenced in plan.md before removing item 3
  from the plan).

#### Degrade gracefully on missing optional P1 records (Phase 3.4)

- **Decision (the judgment call the plan asked to write down): degrade
  gracefully.** `deserialise_p1_message` used to be all-or-nothing — one
  missing or malformed record discarded the whole frame, so if the gas
  record `0-1:24.2.1` stopped appearing, *all* electricity data was lost
  with it. Staying strict is defensible for a metering product, but the
  failure mode here is silent data loss on a feed that is otherwise
  healthy; the counter-example the plan named (gas record disappears)
  decided it.
- The required/optional split, per record:
  - **Required** (missing or malformed → `DeserialiseError`, frame dropped
    as a parse error exactly as before): the electricity timestamp
    `0-0:1.0.0` and both power readings `1-0:1.7.0` / `1-0:2.7.0` — the
    core electricity data every point needs.
  - **Optional** (missing → `None`, counted, frame still stored): the four
    tariff readings `1-0:1.8.1` / `1-0:1.8.2` / `1-0:2.8.1` / `1-0:2.8.2`,
    the gas record `0-1:24.2.1` and its timestamp, voltage `1-0:32.7.0`,
    and current `1-0:31.7.0`. `UsageData` fields are now `Option<Reading>`.
- Partial data loss is visible, not silent: a new `MISSING_RECORDS`
  counter (`src/dsmrlib/parser.rs`) tracks every missing optional record,
  logged at `warn!` under the Phase 3.3 rate limit (first 5 in full, then
  every 100th, each noting the running total) and summarised at `warn!`
  when the reader thread exits next to the parse-error total. Only the
  record name is logged — frames carry device identifiers (plan item 11).
- The `serde_json` round-trip is gone: `deserialise_p1_message` now builds
  `UsageData` directly from the parsed `HashMap` (required records via
  `ok_or(DeserialiseError)?`, optionals via a small `optional_record`
  helper), removing the per-frame serialise→deserialise pass. The
  `serde`/`serde_json` dependencies and chrono's `serde` feature were
  dropped from `Cargo.toml` — nothing else used them.
- `usage_to_points` (`src/dsmrlib/points.rs`) skips missing optional
  records instead of fabricating values: a missing record contributes no
  point (never a zero the meter never sent). The gas point is emitted only
  when the gas reading is present; `create_point` now takes
  `Option<&Reading>` for its timestamp, so a partial gas record degrades
  to a point without an explicit timestamp rather than failing.
- Refactor of the 3.3 helper: `should_log_parse_error` became
  `should_log_repeated_error(total)` in `src/dsmrlib/mod.rs`
  (`ERROR_LOG_FIRST`/`ERROR_LOG_EVERY`), shared by the parse-error log in
  `serial.rs` and the new missing-record notes in `parser.rs`; its
  boundary test moved with it.
- Tests: `test_missing_optional_records_degrade_to_none` (required-only
  frame deserialises, all 8 optionals `None`, counter delta exactly 8),
  `test_missing_required_record_fails` (power without timestamp →
  `Err(DeserialiseError("0-0:1.0.0"))`),
  `test_usage_to_points_skips_missing_optional_records` (6 points, no gas,
  power intact), and the integration test
  `frame_missing_optional_records_still_reaches_store` (gas line stripped
  from a real frame: still stored, `gas_reading == None`, power intact,
  counter rose). Existing parser/points/worker/pipeline fixtures updated
  for the `Option` fields.

#### Move the initial serial port open off the main async context (Phase 3.9)

- `DsmrClient::stream` (`src/dsmrlib/mod.rs`) called `serial::open_port` on
  the main async context before spawning the reader thread. `open_port` can
  block up to its 1s timeout on a wedged USB device, stalling startup — and
  a failed initial open returned `Err` from `stream()`, which `main.rs`
  logged ("Streaming stopped") but exited **0** on: systemd's
  `Restart=on-failure` ignores exit 0, so a Pi that boots before the USB
  meter enumerates died silently and never collected (the same exit-0
  shape as the Phase 3.1 deviation).
- Plan item 9's option (a): the reader thread now opens the port itself.
  `get_meter_data` (`src/dsmrlib/serial.rs`) takes the device name instead
  of a pre-opened reader and runs the initial open on the reader thread,
  retrying on the existing `REOPEN_DELAY` loop — the same machinery the
  reopen closure already uses after a read error — so a boot-race Pi starts
  collecting as soon as the meter enumerates. The shutdown flag is checked
  between attempts, so `systemctl stop` during the boot race still works.
  The fail-fast property that remains is `open_port`'s bounded timeout:
  the open attempt never hangs the runtime, it just moves off it.
- `stream()` therefore has no error path: it returns `()` instead of
  `Result`, encoding the contract in the type system (the same treatment as
  `worker::run` in Phase 3.7). `main.rs` drops the now-unreachable
  "Streaming stopped" arm — the exit-0 silent-failure path — and logs
  "Streaming ended" when the worker loop finishes.
- The heartbeat/watchdog backstop still applies: if the device *never*
  appears, the reader keeps retrying (one error log per failed attempt,
  like the existing reopen-failure path), the process stays alive but
  collects nothing, and the heartbeat file goes stale for the external
  watchdog to act on.
- Test: `test_initial_open_failure_retries_until_shutdown` — a device path
  that never exists (every open fails immediately) and a thread that sets
  the shutdown flag half a `REOPEN_DELAY` in: the reader logs, sleeps
  `REOPEN_DELAY`, retries, and stops on the flag instead of exiting or
  propagating; the elapsed-time assertion pins that it retried rather than
  giving up on the first failure.

### Changed (plan phase 3)

#### Comment the DST ambiguity handling in `parse_date` (Phase 3.5)

- Plan item 5, comment-only with no behaviour change: `parse_date`'s
  `.single()` on the `YYMMDDHHMMSS` + S/W suffix looked like it "picked
  one of the two instants" during the autumn fall-back hour, and a future
  maintainer might "fix" that into a panic or into `.earliest()`/`.latest()`.
- The new comment above the `.single()` call in `src/dsmrlib/parser.rs`
  explains the actual mechanism: the meter's `S`/`W` suffix pins the offset
  (summer CEST +2h, winter CET +1h), so the local time is interpreted
  against a **fixed** offset, never against a DST-observing time zone.
  With a fixed offset the local→instant mapping is one-to-one — no local
  time is ambiguous or nonexistent, not even during the fall-back hour —
  so `.single()` resolves to exactly one instant for every timestamp the
  function accepts. (This refines the plan's framing: `.single()` never
  faced two candidates here.) And if the code ever moved to a real
  DST-observing zone, `.single()` would remain the right call: it refuses
  ambiguous and nonexistent local times with `None` → `InvalidInput`
  (logged and skipped) instead of silently guessing one of the two
  instants.
- The claim is pinned by a new test,
  `test_fall_back_hour_is_unambiguous_with_the_suffix`: 2010-10-31 02:30
  — the EU autumn fall-back hour — parses under both suffixes and
  resolves to two distinct instants an hour apart (`+01:00` vs `+02:00`).

#### Hoist the points conversion out of the InfluxDB write retry loop (Phase 3.6)

- `InfluxDbStore::store` (`src/dsmrlib/worker.rs`) rebuilt the frame's
  points via `usage_to_points` on **every** retry attempt inside the
  exponential-backoff loop. The conversion is deterministic, so rebuilding
  it per attempt was wasted work, and a conversion failure sat inside the
  loop where it could be mistaken for something a retry might fix.
- The conversion now happens **once**, before the retry loop. A conversion
  failure skips the frame immediately — counting `FRAMES_SKIPPED`, logging,
  and returning without consuming any retry attempt — because it will never
  succeed on retry. The retries then only re-issue the network call, which
  is the only step that can transiently fail.
- The old code carried the comment "Points are rebuilt each attempt because
  `write_points` consumes them." That is not true of `influx_db_client`
  0.7.0: `write_points` takes the points by value only to serialise them
  eagerly into the line protocol, and the crate provides
  `impl IntoIterator for &Points`, so the loop passes `&points` and re-sends
  the same converted points on every attempt — no clone, no rebuild. The
  stale comment is replaced.
- Externally observable behaviour is unchanged: the skip counter, the log
  messages, and the backoff/give-up logic are identical — this only removes
  the redundant per-attempt conversion. No new test: `usage_to_points` never
  returns `Err` in practice (its `Result` is defensive), and the existing
  tests exercise the `MockStore` path rather than `InfluxDbStore`'s network
  path, so there is no new behaviour to pin.

#### Make the worker-loop error contract explicit (Phase 3.7)

- `worker::run` (`src/dsmrlib/worker.rs`) did `store(&data).await?`, so any
  `Storage` error propagated out of the loop and ended collection. For the
  real `InfluxDbStore` this never fired — it retries write failures and skips
  frames it cannot convert, always returning `Ok` — but the contract was
  implicit and fragile: a future `Storage` impl returning `Err` would end
  collection *silently*, because `stream()`'s `Err` reaches `main.rs`'s
  "Streaming stopped" arm, which logs but exits **0** (the same exit-0 shape
  as the Phase 3.1 deviation), so systemd's `Restart=on-failure` never fires.
- **Decision (the contract the plan asked to choose): (a) log-and-continue,
  counting store errors.** Option (b) (fatal, exit loudly) matches the "no
  silent failure" goal, but it would contradict the storage layer's own
  skip-and-count philosophy (Phase 1.2), the deliberate "heartbeat reflects
  reading, not storing" design, and the system's keep-collecting-through-
  outages behaviour. The plan's test sketch — a store that "errors once,
  then succeeds" — also only makes sense under (a).
- The contract is now encoded in the type system: `run` returns `()` instead
  of `Result<(), Box<dyn Error>>`, so the bare `?` cannot come back and the
  loop genuinely has no error path — it returns only when the reader
  disconnects. `stream()` correspondingly ends with `Ok(())` (its only error
  remains the initial `open_port`, which propagates to `main`'s exit-1 path).
- Store failures are visible, not silent: a new `STORE_ERRORS` counter
  increments on every failed `store()` call, logged at `error!` under the
  Phase 3.3 rate limit (`should_log_repeated_error`), and summarised at
  worker exit next to the write/conversion skips — the exit summary now
  reports total frames "not stored" (skips + store errors), so a misbehaving
  store leaves a trail rather than failing quietly.
- Test: `store_error_is_counted_and_collection_continues` — a `FailingStore`
  errors on the first frame then succeeds; the worker counts the error
  (`STORE_ERRORS` delta exactly 1), keeps going, and stores the second
  frame. The existing `MockStore` loop test and the `tests/pipeline.rs`
  caller were updated for `run`'s new `()` return.

#### Widen the worker's internal channel (Phase 3.8)

- `worker::run` (`src/dsmrlib/worker.rs`) bridged the reader's std channel
  to the async store loop through a `tokio::sync::mpsc::channel(1)`, so the
  drain task parked against the store loop on every frame. Fine at
  1 frame/sec, but the capacity serialised reader and writer more tightly
  than the pipeline needs.
- The capacity is now the named constant `INTERNAL_CHANNEL_CAPACITY = 8`
  (the top of the plan's 4–8 range): the drain task can run a few frames
  ahead of the store loop, decoupling reader from writer cheaply if frames
  are ever batched or the meter rate increases. `UsageData` is a few
  hundred bytes, so the memory cost is a few kilobytes on the Pi.
- Back-pressure is unchanged in kind: the total pipeline depth stays
  bounded (the reader→worker `sync_channel(10)` plus this 8), so a
  prolonged InfluxDB outage still blocks the reader thread and reaches the
  serial port instead of growing without limit. Graceful shutdown still
  drains every queued frame before the worker exits — the wider buffer only
  means more frames can be in flight, and the Phase 1.2/1.3 drain
  guarantees hold.
- No new test: channel capacity is not observable through the public API
  without timing-dependent assertions, and the existing loop/pipeline tests
  exercise the bridge unchanged (they pass 1–2 frames, which any capacity
  ≥ 1 handles identically).

### Verification

- `cargo fmt` — clean
- `cargo clippy --all-targets --all-features -- -D warnings` — clean
- `cargo test` — 25 unit tests + 5 integration tests passed, 0 failed. The
  unit-test count rose from 22 to 23 with Phase 3.5's
  `test_fall_back_hour_is_unambiguous_with_the_suffix`, to 24 with Phase
  3.7's `store_error_is_counted_and_collection_continues`, and to 25 with
  Phase 3.9's `test_initial_open_failure_retries_until_shutdown`; Phase
  3.6 and 3.8 are structural/capacity changes and added no test. The
  integration-test count rose from 4 to 5 with Phase 3.10's
  `health_endpoint_reports_fresh_then_stale`.

## 0.4.1

Worked on branch `bugfix/correct-thread-handling`, 2026-12-10 and 2026-12-11.

This release hardens the collection pipeline against the silent-failure
mechanisms that could stop metric collection (tracked in
[plan.md](../plan.md)). It replaces the faulty 0.4.0 behaviour that stopped
collecting; the Raspberry Pi ran 0.3.2 until this landed.

### Fixed

#### Serial reader no longer dies on a transient read error (Phase 1.1)

- `collect_frame` now propagates a serial read error instead of silently
  returning a partial frame, so the caller can react to it.
- `get_meter_data` catches the error, logs it, and reopens the serial port
  (`serial::open_port`) with a short back-off, so a transient USB disconnect
  or timeout no longer ends collection permanently.
- Fixed a missing `>` in the `get_meter_data` reader type that broke the build.

#### InfluxDB write errors no longer end the worker (Phase 1.2)

- `InfluxDbStore::store` retries `write_points` with exponential backoff
  (1s → 2s → 4s → 8s → 16s, capped at 30s) and skips the frame after 5 failed
  attempts, so a transient network/DB hiccup doesn't stop the whole pipeline.
- Write retries are bounded (unlike connection re-establishment) because the
  program reads real-time serial data and can't block forever on a single
  frame. If the connection is lost, frames are skipped until the server comes
  back; HTTP requests resume automatically once the server is reachable.
- Point-conversion failures are still skipped immediately (they are
  deterministic, so retrying can't help).

#### Startup no longer exits when InfluxDB isn't up yet

- `setup_database` retries the ping/create-database with exponential backoff
  (1s, doubling, capped at 30s) and logs each failure, so a slow-starting
  InfluxDB on boot is waited out instead of ending the program. systemd's
  `Restart=always` remains the backstop for failures retry can't fix.

### Changed

#### Streaming end is now visible (Phase 1.3)

- `main` logs "Streaming ended" / "Streaming stopped: error" instead of
  silently returning.
- `DsmrClient::stream` keeps the reader thread's `JoinHandle`, joins it after
  the worker loop, and logs whether the reader finished or panicked.

#### Lints

- Resolved two clippy warnings (`single_match` in `points.rs`,
  `needless_question_mark` in `mod.rs`) so `cargo clippy` is clean.

### Fixed (2026-12-11, silent-failure risks)

#### The reader→writer channel is now bounded

- `DsmrClient::stream` uses `std::sync::mpsc::sync_channel(10)` instead of an
  unbounded `channel()`. When InfluxDB is down and frames pile up, the reader
  thread blocks on `send` once 10 frames are queued, applying back-pressure
  all the way to the serial port instead of growing the queue without limit
  (a Pi with limited RAM could OOM during a prolonged outage).
- `get_meter_data` now takes a `SyncSender<UsageData>` to match.

#### Frame loss is now counted and visible

- Added `FRAMES_RECEIVED` / `FRAMES_SKIPPED` atomic counters in
  `worker.rs`. Every frame handed to the worker loop is counted as received;
  every frame dropped after exhausted write retries or a failed point
  conversion is counted as skipped, with the running total logged at the
  moment of the skip.
- When the worker exits it logs a summary ("N of M received frames were
  skipped"), so an InfluxDB outage leaves a visible trail of how much data
  was lost instead of only repeated "Giving up on this frame" lines.

#### Health-check heartbeat file (liveness probe)

- New `src/heartbeat.rs`: the reader thread stamps a shared "last frame
  received" timestamp (ms since epoch) on every frame; a writer thread
  persists it to the file named by the `HEARTBEAT_FILE` env var every 5s
  (atomic temp-file + rename, so a watchdog never reads a half-written
  value). The file is seeded with the process start time so a fresh start
  never looks stale, and disabled with a log line when the env var is unset.
- This closes the "process alive but not collecting" blind spot systemd can't
  see: an external watchdog (systemd timer/cron) can compare the file's
  timestamp to now and restart the binary when it goes stale (stuck serial
  port, deadlocked reader). Chosen over the HTTP `/health` endpoint in the
  plan to avoid a web-framework dependency for a single number.
- Unit tests cover the atomic write and the writer thread refreshing the file.

#### Graceful shutdown on SIGTERM/SIGINT

- `main` spawns a watcher task that listens for SIGTERM/SIGINT (`tokio::signal`)
  and sets a shared `AtomicBool` shutdown flag.
- `DsmrClient::stream` passes the flag to the reader thread, which checks it
  between frames: the frame being collected still finishes, the reader stops
  sending and drops the sender, and the worker **drains the already-queued
  frames** into InfluxDB before exiting — so a systemd stop/restart no longer
  silently discards buffered data.
- If signal registration fails, the error is logged and the process behaves as
  before (runs until killed) rather than shutting down spuriously.

#### Single-threaded reader investigated (no code change needed)

- P1 is inherently serial (one frame per second); a second reader thread on
  the same port would interleave bytes and corrupt frames, so it would make
  reliability worse, not better. Redundancy for a stuck reader comes from the
  heartbeat file + external watchdog instead.

#### Performance issues investigated (no code change needed)

- **Blocking task per `stream()` call**: no accumulation is possible —
  `stream(self, ...)` consumes the client, and each blocking task always
  terminates on its own (reader drops the sender, or `run()` returns and the
  async sender drops). Documented in a code comment in `worker.rs`.
- **Async channel cap 1**: intentional back-pressure; the associated "std
  channel grows" risk was resolved by the bounded `sync_channel(10)`.

#### Parser errors are now counted

- Added a `PARSE_ERRORS` atomic counter in `serial.rs`. Each deserialisation
  failure logs the running total, and the reader thread summarises the count
  when it exits. If a meter firmware update changes the P1 format, the rising
  count makes the rate of data loss visible instead of anonymous error lines.

### Added (2026-12-11, integration test — plan phase 2)

#### End-to-end pipeline test with mocked serial data

- New `tests/pipeline.rs` integration test (runs automatically in CI's
  `cargo test` step on every push): realistic P1 frames feed the real
  pipeline seams — `serial::read_frames` → bounded channel → `worker::run`
  → a mock store — with no serial hardware and no InfluxDB.
- Three cases:
  - **Happy path**: two fake frames in, two valid `UsageData` records out
    (values, order, and the stamped `last_frame_ms` timestamp asserted).
  - **Read error**: a read error mid-stream reopens the "port" and
    collection resumes — the second frame still arrives.
  - **Malformed frame**: deserialisation failure is counted (`PARSE_ERRORS`)
    and skipped, and the valid frames behind it still reach the store.
- Supporting refactor: the reader core is now generic — `serial::read_frames`
  takes any line iterator plus a reopen callback, and `get_meter_data` is a
  thin wrapper over it — so the same loop runs against a real port and fake
  data (the `FakeReader` reports end-of-stream as a read error so the reopen
  path is exercised deterministically).
- `Cargo.toml`: the lib crate is named `energise` (was `dsmrlib`) so the
  integration tests can `use energise::dsmrlib::...`; `parser` and `serial`
  are `pub` for the test seams. The bin target compiles its own module copies
  and is unaffected.

#### Performance issues investigated (2026-12-11)

- **Blocking task spawns on every `stream()` call**: no accumulation possible —
  `stream(self, ...)` consumes the client, so each call owns exactly one
  reader thread and one blocking task, and the blocking task always
  terminates on its own (reader drops the sender → `recv()` errors, or
  `run()` returns → `blocking_send()` errors). Documented in a code comment.

- **Bounded async channel (cap 1)**: intentional back-pressure. The
  "std channel grows" concern was resolved by the bounded `sync_channel(10)`
  (silent-failure fix). The reader blocks while writes retry, which is the
  correct behaviour for real-time meter data.

### Added (2026-12-11, deployment)

#### Installation script for Raspberry Pi

- New `scripts/install.sh`: deploys the binary and systemd unit file to the
  Pi, reloads systemd, and enables the service. Supports `--dry-run` to
  preview changes without applying them.
- Chose a separate script over a `--startup` CLI flag inside the binary:
  standard practice keeps deployment separate from application runtime, avoids
  blurring the line between "run the app" and "configure the system," and makes
  the binary easier to test.
- The script writes the unit file (with `Requires=docker.service`, environment
  variables, and `Restart=on-failure`), copies the binary, and runs
  `systemctl daemon-reload` and `systemctl enable`.

#### CI improvements

- Updated GitHub Actions workflow:
  - Bumped `actions/checkout` and `actions/cache` from v3 to v4.
  - Added explicit Rust toolchain installation with `rustfmt` and `clippy`.
  - Added `cargo fmt --check` and `cargo clippy --all-targets --all-features -- -D warnings`
    steps so formatting and lints are enforced in CI.
  - Improved cache keys to include `Cargo.lock` hash for better invalidation.

### Verification

- `cargo build` — clean
- `cargo clippy --all-targets` — clean (no warnings)
- `cargo test` — 17 unit tests + 3 integration tests passed, 0 failed
