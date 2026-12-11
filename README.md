# energise

A Rust utility for reading Dutch P1 smart meter data from a serial port and streaming it into InfluxDB.

P1 meters (the standard used by Dutch energy providers) emit one line per second from their serial output port. Each line carries a value — energy received/returned, cumulative kWh readings, gas consumption, voltage, current — wrapped in the P1 telegram format (`name(value)`). `energise` reads these lines continuously, parses each frame into a typed record, and writes the readings as InfluxDB points so you can visualize, alert, and analyze your household's energy usage over time.

Inspired by [dsmr-reader](https://github.com/sanderphilipse/dsmr-reader) by sanderphilipse.

## Architecture

The program runs as a pipeline with two stages (reader and worker), connected by a bounded std channel:

```text
┌─────────────┐
│ Serial Port │  115200 baud, 1s timeout
└──────┬──────┘
       │
       ▼
┌─────────────────┐
│ Reader Thread   │  Collects P1 frames (header / → checksum !)
│ (std::thread)   │  Deserialises to UsageData
└──────┬──────────┘  Stamps heartbeat timestamp on each frame
       │
       ▼ std::sync::mpsc (bounded, cap 10)
┌─────────────────┐
│ Worker Loop     │  Builds 9 InfluxDB points per frame (async)
│ (tokio)         │  Retries writes with exponential backoff (5 attempts)
└──────┬──────────┘  Counts frame loss, skips after 5 failures
       │
       ▼
┌─────────────────┐
│ InfluxDB        │  HTTP writes at second precision
└─────────────────┘
```

**Stage 1 — Serial read and parsing** ([src/dsmrlib/serial.rs](src/dsmrlib/serial.rs), [src/dsmrlib/parser.rs](src/dsmrlib/parser.rs))

A dedicated OS thread opens the serial device (`SERIAL_DEVICE`) at 115,200 baud
with a 1-second timeout. It collects one P1 frame at a time: lines from the
device header (`/`) up to — but not including — the checksum line (`!`). On a
transient read error (USB disconnect, timeout), the thread logs the error and
reopens the port with a short back-off, so collection continues instead of
ending permanently.

The frame's lines are turned into a `UsageData`:

- Electricity timestamp (`0-0:1.0.0`), parsed as `YYMMDDHHMMSS` with a `S`/`W`
  time-zone suffix (`S` = summer/CEST +2h, `W` = winter/CET +1h).
- Power received (`1-0:1.7.0`) and power returned (`1-0:2.7.0`) in kW.
- Cumulative electricity readings for the low tariff (`1-0:1.8.1`) and normal
  tariff (`1-0:1.8.2`), and their returned counterparts (`1-0:2.8.1` /
  `1-0:2.8.2`).
- Gas consumption (`0-1:24.2.1`) and its timestamp, packed into one line
  (`(timestamp)(reading*m3)`).
- Voltage (`1-0:32.7.0`) and current (`1-0:31.7.0`).

Unrecognized records are ignored; malformed values are logged, counted
(`PARSE_ERRORS`), and skipped.

**Stage 2 — Storage** ([src/dsmrlib/worker.rs](src/dsmrlib/worker.rs))

The worker loop receives `UsageData` over a bounded std channel and builds
nine InfluxDB points (8 electricity + 1 gas) via
[src/dsmrlib/points.rs](src/dsmrlib/points.rs). Each point is tagged with
`energy_type`, `reading`, and `unit`, plus a `value` field.

Writes are retried with exponential backoff (1s → 2s → 4s → 8s → 16s, capped at
30s). After 5 failed attempts, the frame is skipped and the worker continues,
so a transient InfluxDB/network blip doesn't stop the whole pipeline. Point-
conversion failures are skipped immediately (they're deterministic, so retrying
can't help). Frame loss is counted (`FRAMES_RECEIVED` / `FRAMES_SKIPPED`) and
summarised when the worker exits, so an outage leaves a visible trail.

Storage is abstracted behind a `Storage` trait, so the worker loop is generic
over the backend — tests exercise the loop with a `MockStore` without touching
a real InfluxDB or serial port.

## Failure handling

- **Serial read errors**: logged, port reopened with back-off, collection
  continues.
- **InfluxDB write errors**: retried up to 5 times with exponential backoff,
  then the frame is skipped and the worker continues. Frame loss is counted
  and summarised at exit.
- **InfluxDB connection lost at startup**: `setup_database` retries the
  ping/create-database with exponential backoff (1s, doubling, capped at 30s)
  until the server is reachable, logging each failure so it can be surfaced.
  systemd's `Restart=always` is the backstop for failures retry can't fix.
- **Reader thread panic**: the `JoinHandle` is joined after the worker loop
  ends, and the panic is logged.
- **Streaming end**: `main` logs "Streaming ended" or "Streaming stopped:
  error" so the stop is visible instead of silent.
- **Graceful shutdown**: SIGTERM/SIGINT sets a shared flag; the reader stops
  between frames, the worker drains queued frames, and the process exits
  cleanly.
- **Parser errors**: counted (`PARSE_ERRORS`) with the running total logged,
  so a meter firmware change shows up as a rising rate of lost frames.

## Configuration

The InfluxDB connection is configured entirely through environment variables:

| Variable | Purpose | Example |
| --- | --- | --- |
| `INFLUX_DB_ADDRESS` | Host of the InfluxDB server | `http://localhost` |
| `INFLUX_DB_PORT` | Port of the InfluxDB server | `8086` |
| `INFLUX_DB_NAME` | Name of the database to use | `energise` |
| `SERIAL_DEVICE` | Serial device the P1 meter is on | `/dev/ttyUSB0` |
| `HEARTBEAT_FILE` | Path to write the heartbeat timestamp (optional) | `/var/run/energise.heartbeat` |

The serial device is read from `SERIAL_DEVICE`; the program exits with a clear error if any variable is missing, so no defaults are silently applied. The port runs at 115,200 baud, the standard P1 rate.

When `HEARTBEAT_FILE` is set, the reader thread stamps a "last frame received" timestamp (ms since epoch) on every frame, and a writer thread persists it to the file every 5 seconds (atomic temp-file + rename). An external watchdog can compare the file's timestamp to now and restart the binary when it goes stale (stuck serial port, deadlocked reader).

## Build and run

```sh
cargo build
cargo run
```

Make sure the four environment variables (`INFLUX_DB_ADDRESS`, `INFLUX_DB_PORT`, `INFLUX_DB_NAME`, and `SERIAL_DEVICE`) are set and that the serial device exists (e.g. `/dev/ttyUSB0` connected to your P1 meter). Logging is initialized with `env_logger`; set `RUST_LOG=info` for verbose output.

### Deployment on Raspberry Pi

A convenience installer script deploys the binary and systemd unit file:

```sh
sudo ./scripts/install.sh --binary ./target/release/energise
```

Use `--dry-run` to preview what it would do without making changes. The script writes the unit file (with environment variables and `Restart=on-failure`), copies the binary to `/var/lib/energise/energise`, reloads systemd, and enables the service for auto-start on boot.

## Tests

The parser, serial reader, point builder, and worker loop all have unit tests that run without hardware — the parser tests use a realistic 25-line winter P1 frame fixture, the serial tests use a fake line iterator, and the worker tests use a `MockStore`:

```sh
cargo test
```

Integration tests in `tests/pipeline.rs` throw mocked serial frames at the real pipeline seams (reader → bounded channel → worker → mock store) and assert valid `UsageData` comes out — including failure paths (read error, malformed frame). CI runs these on every push.
