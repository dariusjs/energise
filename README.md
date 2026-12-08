# energise

A Rust utility for reading Dutch P1 smart meter data from a serial port and streaming it into InfluxDB.

P1 meters (the standard used by Dutch energy providers) emit one line per second from their serial output port. Each line carries a value — energy received/returned, cumulative kWh readings, gas consumption, voltage, current — wrapped in the P1 telegram format (`name(value)`). `energise` reads these lines continuously, parses each frame into a typed record, and writes the readings as InfluxDB points so you can visualize, alert, and analyze your household's energy usage over time.

Inspired by [dsmr-reader](https://github.com/sanderphilipse/dsmr-reader) by sanderphilipse.

## How it works

The program is split into three stages, mirroring the pipeline of a typical P1 reader:

1. **Serial read** — `src/dsmrlib/serial.rs` opens the serial device (default `/dev/ttyUSB0`) at 115,200 baud with a 1-second timeout. A dedicated OS thread collects one P1 frame at a time: lines from the device header (`/`) up to — but not including — the checksum line (`!`). Frames are deserialised with `src/dsmrlib/parser.rs` into a `UsageData` struct and sent over an `mpsc` channel to the worker loop.

2. **Parser** — `src/dsmrlib/parser.rs` turns each frame's lines into a `UsageData`:
   - Electricity timestamp (`0-0:1.0.0`), parsed as `YYMMDDHHMMSS` with a `S`/`W` time-zone suffix (`S` = summer/CEST +2h, `W` = winter/CET +1h).
   - Power received (`1-0:1.7.0`) and power returned (`1-0:2.7.0`) in kW.
   - Cumulative electricity readings for the low tariff (`1-0:1.8.1`) and normal tariff (`1-0:1.8.2`), and their returned counterparts (`1-0:2.8.1` / `1-0:2.8.2`).
   - Gas consumption (`0-1:24.2.1`) and its timestamp, which are packed into one line (`(timestamp)(reading*m3)`).
   - Voltage (`1-0:32.7.0`) and current (`1-0:31.7.0`).
   Unrecognized records (device ids, error counters) are ignored; malformed values are logged and skipped.

3. **Storage** — `src/dsmrlib/worker.rs` runs a worker loop over the channel: for every `UsageData` it builds nine InfluxDB points (8 electricity + 1 gas) via `src/dsmrlib/points.rs`, each tagged with `energy_type`, `reading`, and `unit`, plus a `value` field. Points are written at second precision through `src/influx_wrapper/influx.rs`, which constructs an `influx_db_client` from the `INFLUX_DB_ADDRESS`, `INFLUX_DB_PORT`, and `INFLUX_DB_NAME` environment variables, pings the server, and creates the database if missing.

Storage is abstracted behind a `Storage` trait, so the worker loop is generic over the backend — tests exercise the loop with a `MockStore` without touching a real InfluxDB or serial port.

## Configuration

The InfluxDB connection is configured entirely through environment variables:

| Variable | Purpose | Example |
| --- | --- | --- |
| `INFLUX_DB_ADDRESS` | Host of the InfluxDB server | `localhost` |
| `INFLUX_DB_PORT` | Port of the InfluxDB server | `8086` |
| `INFLUX_DB_NAME` | Name of the database to use | `energise` |

The serial device defaults to `/dev/ttyUSB0`; change it in `src/main.rs` (`serial_device`) if your meter is on a different port. The port runs at 115,200 baud, the standard P1 rate.

## Build and run

```sh
cargo build
cargo run
```

Make sure the three InfluxDB environment variables are set and that the serial device exists (e.g. `/dev/ttyUSB0` connected to your P1 meter). Logging is initialized with `env_logger`; set `RUST_LOG=info` for verbose output.

## Tests

The parser, serial reader, point builder, and worker loop all have unit tests that run without hardware — the parser tests use a realistic 25-line winter P1 frame fixture, the serial tests use a fake line iterator, and the worker tests use a `MockStore`:

```sh
cargo test
```