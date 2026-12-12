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

Phase 3 items 1 (bounded InfluxDB startup retry), 3 (rate-limit
parse-error logging), 4 (partial-parsing policy: degrade gracefully),
5 (DST ambiguity comment in `parse_date`), 6 (hoist the points conversion
out of the InfluxDB write retry loop), 7 (make the worker-loop error
contract explicit), 8 (widen the worker's internal channel), 9 (move
the initial serial port open off the main async context), and 10 (HTTP
health endpoint) are complete (2026-12-12) and documented in the
changelog under "plan phase 3". Completed items are removed from the
lists below; the changelog is the record.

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
    `warn!` — rate-limited like parse errors (first 5 in full, then every
    100th; see the Phase 3.3 entry in the 0.5.0 changelog) — and *drop the
    frame* (do not forward it). Include the counter in the exit summary in
    `read_frames` and in the worker/reader exit logs.
  - Decide and document the policy for frames with no checksum line at all
    (DSMR 4 meters have none): accept them, or reject them — current meters
    always send one, so rejecting is the stricter choice.
  - Tests: unit-test CRC16 against a known-good frame (the `sample_frame()`
    fixture in `src/dsmrlib/parser.rs` — recompute its real checksum), a
    corrupted frame (flip a byte, expect mismatch), and an integration test
    that a corrupt frame is dropped while the frame behind it still reaches
    the store (mirror `malformed_frame_is_counted_and_skipped` in
    `tests/pipeline.rs`).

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
