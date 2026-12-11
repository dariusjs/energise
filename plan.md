# Plan: reduce the probability of silent failures

The `energise` binary is shipped to a Raspberry Pi and sometimes fails silently
or stops collecting data. Phases 1–2 (pipeline hardening, integration tests,
heartbeat-based supervision) are complete; Phase 3 below is the remaining work
from the 2026-12-11 architectural review.

## Completed

All work through Phase 2 (pipeline hardening and integration test) is complete
and documented in [docs/changelog-energise.md](docs/changelog-energise.md):
bounded channel, frame-loss counters, graceful shutdown, heartbeat file, parser
error tracking, and end-to-end integration tests. See the changelog for details.

Phase 3 item 1 (bounded InfluxDB startup retry) is complete (2026-12-12) and
documented in the changelog under "plan phase 3". Completed items are removed
from the lists below; the changelog is the record.

## Phase 3: remaining stability and performance improvements

Identified in the 2026-12-11 architectural review. Ordered by impact; item 2
(checksum verification) would be the one that matters most — the remaining
path where the program can be silently wrong — but it is parked for now (see
the note under it).

### Stability

- [ ] **2. Verify the P1 frame checksum instead of skipping the `!` line.**

  > **✅ Status (2026-12-12, later): unblocked — algorithm verified against
  > real hardware.** Parked earlier because the checksum parameters could not
  > be pinned down (the plan equated "CRC16/IBM-3D65" with "CRC-16/USB",
  > which are different catalogue entries; the Netbeheer Nederland DSMR 5.0.2
  > companion standard PDF is unavailable). Resolution:
  > - Captured 12 real telegrams from the Pi (192.168.2.201, `/dev/ttyUSB0`,
  >   115200 8N1) via a brief stop-service → `cat` → restart cycle
  >   (~13 s data gap). Two readers on one UART split bytes between them, so
  >   capture requires stopping `energise.service` first.
  > - **Verified algorithm (12/12 frames match)**: CRC-16, reflected
  >   (poly 0xA001, init 0x0000, no final xor — i.e. CRC-16/BUYPASS in the
  >   catalogue), computed over the entire telegram from `/ISK...`
  >   **including the `!` character**, compared against the 4 uppercase-hex
  >   digits after it. Exact `\r\n` endings must be preserved (do not strip
  >   `\r` before CRC). The old IBM-3D65/USB naming in this item was wrong.
  > - Capture kept at `/tmp/p1_capture.txt` (local) for writing the Rust
  >   unit test against known-good frames.
  > - Suggested first step: *monitor-only* mode — count and `warn!` on
  >   mismatch but still forward the frame — then switch to the drop policy
  >   once confident.

  `collect_frame` (`src/dsmrlib/serial.rs:57-59`) breaks at the `!XXXX`
  checksum line without reading it, so a corrupt frame is forwarded to the
  parser and only caught if the content happens to fail deserialisation. A
  bit-flipped value that still parses is stored silently — the one path where
  silent data corruption can slip through today.
  - DSMR 5 (this meter, `/ISK5\...`) uses a reflected CRC-16 (poly 0xA001,
    init 0x0000) over the whole telegram *including* the `!` character
    (verified 12/12 against a real capture — see status above; the earlier
    "CRC16/IBM-3D65 (CRC-16/USB)" description was wrong). The checksum text
    is the 4 uppercase-hex digits after `!`.
  - Change `collect_frame` to return `(Vec<String>, Option<String>)` (the
    checksum line, if seen) or a small struct; keep the existing
    `Result<Vec<String>>` shape if a wrapper keeps the tests simpler.
  - Add a `verify_checksum` function; on mismatch, increment a new
    `CHECKSUM_ERRORS: AtomicU64` counter (mirroring `PARSE_ERRORS`), log at
    `warn!`, and *drop the frame* (do not forward it). Include the counter in
    the exit summary in `read_frames` and in the worker/reader exit logs.
  - Decide and document the policy for frames with no checksum line at all
    (DSMR 4 meters have none): accept them, or reject them — current meters
    always send one, so rejecting is the stricter choice.
  - Tests: unit-test CRC16 against a known-good frame (the `sample_frame()`
    fixture in `src/dsmrlib/parser.rs` — recompute its real checksum), a
    corrupted frame (flip a byte, expect mismatch), and an integration test
    that a corrupt frame is dropped while the frame behind it still reaches
    the store (mirror `malformed_frame_is_counted_and_skipped` in
    `tests/pipeline.rs`).

- [ ] **3. Rate-limit parse-error logging.**
  A meter firmware change or a flaky cable produces one `error!` line per
  frame, forever (~86k lines/day on the Pi). The `PARSE_ERRORS` counter is
  good; the log volume is a real failure mode on an embedded target.
  - In `read_frames` (`src/dsmrlib/serial.rs:136-143`), log the first 5 parse
    errors in full, then every 100th (`total % 100 == 0`), each noting the
    running total.
  - Same treatment for any other per-frame `error!` paths added above
    (checksum mismatches).
  - No new dependencies needed; a simple counter check keeps it in the
    spirit of the existing code.

- [ ] **4. Decide the partial-parsing policy (degrade gracefully vs. stay strict).**
  `deserialise_p1_message` (`src/dsmrlib/parser.rs`) is all-or-nothing: one
  missing or malformed record discards the whole frame. If the gas record
  `0-1:24.2.1` stops appearing, *all* electricity data is lost too.
  - Preferred direction: make required/optional explicit per record. Electricity
    timestamp + power readings are required; gas is optional (write electricity
    points only). Missing optional records are counted (`MISSING_RECORDS`
    counter or a log line at the existing rate-limit) but not fatal.
  - This is a judgment call — stricter parsing is defensible — so write the
    decision down in the changelog either way.
  - If implemented: replace the `serde_json` round-trip with direct struct
    construction from the `HashMap` (this also removes the current
    serialise→deserialise pass on every frame), since partial data no longer
    maps cleanly onto a fully-required struct; use `Option` fields or
    per-measurement point lists.

- [ ] **5. Comment the DST ambiguity handling in `parse_date`.**
  `parse_date` (`src/dsmrlib/parser.rs`) uses `.single()` for the
  `YYMMDDHHMMSS` + S/W suffix. During the autumn fall-back hour a local time
  is ambiguous and `.single()` picks one of the two instants. For a 1s-periodic
  feed this is fine (you get one or the other, never a gap), but it looks like
  a bug and a future maintainer might "fix" it into a panic.
  - Add a comment explaining the S/W suffix already disambiguates summer/winter
    in the DSMR format, and that `.single()` is the correct choice here.
  - No behaviour change.

### Performance (minor — at ~1 frame/sec none of this is urgent)

- [ ] **6. Hoist the points conversion out of the InfluxDB write retry loop.**
  `InfluxDbStore::store` (`src/dsmrlib/worker.rs`) rebuilds points via
  `usage_to_points` on every retry attempt. Conversion failures currently
  consume retry attempts and are counted as skips.
  - Convert once before the retry loop; a conversion failure skips the frame
    immediately without retrying (it will never succeed on retry).
  - Retries then only re-issue the network call, which is the only thing that
    can transiently fail.

- [ ] **7. Make the worker-loop error contract explicit.**
  `worker::run` does `store(&data).await?` (`src/dsmrlib/worker.rs`), which
  propagates any `Storage` error and ends the worker loop — currently masked
  because `InfluxDbStore::store` swallows its own errors after exhausting
  retries. Any future `Storage` impl that returns `Err` (the test `MockStore`
  never does) would silently end collection.
  - Choose one contract and encode it: either (a) log-and-continue on store
    error, counting it, or (b) treat it as fatal and exit the process loudly
    so the watchdog/systemd notices. Option (b) matches the "no silent
    failure" goal; option (a) matches the current de-facto behaviour.
  - Whatever is chosen, make `MockStore` in the tests exercise it (a
    `FailingStore` that errors once, then succeeds) so the contract is tested.

- [ ] **8. Widen the worker's internal channel.**
  The `tokio::sync::mpsc::channel(1)` in `worker::run` serialises `store()`
  calls. Fine at 1 frame/sec, but capacity 4–8 decouples reader from writer
  cheaply if frames are ever batched or the meter rate increases.
  - One-line change; memory cost is a few kilobytes.

- [ ] **9. Move the initial serial port open off the main async context.**
  `DsmrClient::stream` (`src/dsmrlib/mod.rs`) calls `serial::open_port` on the
  main context before spawning the reader thread. `open_port` can block up to
  its 1s timeout on a wedged USB device, stalling startup.
  - Spawn the reader thread first and open the port inside the thread (the
    reopen closure already does exactly this), or use
    `tokio::task::spawn_blocking` for the open.
  - Keep the fail-fast behaviour: if the *initial* open fails, the reader
    thread should retry on its existing `REOPEN_DELAY` loop rather than
    exiting, so a Pi that boots before the USB meter enumerates still
    collects.

### Health endpoint

- [ ] **10. Add an HTTP health endpoint reporting both serial freshness and InfluxDB state.**
  The heartbeat *file* only proves the reader thread is running — it stays
  fresh even when the process is alive-but-useless (e.g. stuck retrying
  InfluxDB at boot, item 1). An HTTP endpoint lets a watchdog distinguish
  "alive" from "actually collecting and storing".
  - Spawn a minimal HTTP server (e.g. `axum` or raw `tokio::net::TcpListener`
    to avoid a heavy dep) in `main`, bound to a configurable address
    (`HEALTH_ADDR`, default `127.0.0.1:8080`); serve `GET /health`.
  - Response body: JSON with (a) `last_frame_age_secs` (now − the
    `last_frame_ms` atomic the reader already stamps), (b) `influxdb_ok`
    (a boolean fed by the InfluxDB connect/store code — e.g. an
    `Arc<AtomicBool>` set true after a successful write), (c) the existing
    counters (`FRAMES_RECEIVED`, `FRAMES_SKIPPED`, `PARSE_ERRORS`).
  - Return HTTP 200 when the last frame is younger than a threshold
    (`HEALTH_MAX_AGE_SECS`, default 15s), 503 otherwise — a watchdog can
    then just probe the status code. The heartbeat file stays as-is for
    existing deployments; document both.
  - Wire it into the bounded-startup-retry fix (completed 2026-12-12): once
    startup retries are bounded, the endpoint is what makes the failure
    *observable* if the budget is ever raised instead of exiting.
  - Test: bind an ephemeral port (`0`), probe with `reqwest` against a mock
    store and a fake reader stamp, assert 200 → stale → 503; add the test
    to `tests/pipeline.rs`.
  - Note for the unit file on the Pi: if the watchdog switches to probing
    this endpoint, `HEARTBEAT_FILE` becomes optional, but keep the file
    writer until all deployments have migrated.

### Privacy

- [ ] **11. Audit all tests, fixtures, and docs for real device identifiers
  and anonymise them.**
  A P1 telegram carries unique equipment identifiers (OBIS `0-0:96.1.1`
  electricity meter serial, `0-1:96.1.0` gas meter serial — hex-encoded
  ASCII) plus consumption data that reveals household activity. None of
  this belongs in the repo if it is ever made public.
  - Grep the whole repo (tests, fixtures, docs, comments, example
  telegrams) for the real identifiers — both the decoded serials and their
  hex-ASCII forms (e.g. `4530303...`, `4730303...` from the 2026-12-12
  capture) — and replace any hits with obvious dummies.
  - Quick audit done 2026-12-12: current fixtures already use `123456`
    (`src/dsmrlib/parser.rs:181,200,302`, `tests/pipeline.rs:87`); re-verify
    whenever new frame fixtures are added (item 2's checksum work will add
    some — use synthetic serials there, not the real capture).
  - Check the captured telegrams themselves: `docs/` must never contain a
    raw capture; the 2026-12-12 capture lives in gitignored
    `.claude/captures/` (and `/tmp/p1_capture.txt` on the Pi) — keep it
    that way or redact serials before ever committing one.
  - Also worth a look: `energise.log` on the Pi may contain frames with
    real identifiers if frames are ever logged at info/debug level; decide
    whether log output should redact `0-0:96.1.1`/`0-1:96.1.0` values.
