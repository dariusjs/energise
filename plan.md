# Plan: split dsmrlib into focused modules

## Done

- `src/dsmrlib/parser.rs`: types (`Reading`, `Measurement`, `Timestamp`, `UsageData`) and parser functions (`deserialise_p1_message`, `parse_date`) moved here, with 6 tests (winter frame, summer timestamp, missing suffix, missing unit, empty frame, unread records). All pass.
- `parse_date` fixed: `rsplit_once(['S', 'W'])` returned an empty suffix, so the offset was always +1h. Replaced with `chars().last()` + `split_last` approach.
- `src/dsmrlib/serial.rs`: serial port opening (`open_port`), frame collection (`collect_frame`), and reader thread (`get_meter_data`) moved here, with 4 tests (header skip, checksum stop, empty frame, read error). All pass.
- `src/dsmrlib/mod.rs`: imports serial functions, calls `serial::open_port`, `serial::lines_reader`, `serial::get_meter_data`.
- `Cargo.toml`: lib path changed to `src/lib.rs`.
- `src/lib.rs` created: declares `pub mod dsmrlib` and `pub mod parser`.
- Commit `f39ec57` on `bugfixes/improve-performance`: "Split dsmrlib into parser, serial modules" with git user dariusjs@gmail.com, no Claude attribution.
- `src/dsmrlib/points.rs`: `usage_to_points` and `create_point` moved here, with 2 tests (`UsageData` fixture checking `Points` fields against expected values, `Timestamp` reading yields 0.0 value / "Nothing" unit). All pass — 12 tests green in total.

## Remaining

### 3. `src/dsmrlib/worker.rs` — the `Storage` trait and worker loop

Split into small chunks, each verifiable with `cargo test`/`cargo clippy` before moving on:

1. **Declare the module** — create `src/dsmrlib/worker.rs`, add `mod worker;` to [src/dsmrlib/mod.rs](src/dsmrlib/mod.rs), and declare `pub mod dsmrlib` in lib.rs so the module compiles empty. Verify: `cargo build`.

2. **Define the `Storage` trait** — `async fn store(&self, data: &UsageData) -> Result<(), Box<dyn std::error::Error>>` on the trait, plus a mock implementation in the `#[cfg(test)]` module. Verify: trait compiles, mock test passes.

3. **Implement `InfluxDbStore`** — struct wrapping `influx_db_client::Client`, with `store()` calling `write_points(usage_to_points(&data).unwrap(), Some(Precision::Seconds), None).await`. Verify: compiles against the real client.

4. **Port the `recv()`/write loop** — move the mpsc `Receiver` loop from `send_to_influxdb` in mod.rs into `worker::run`, parameterised over `S: Storage` so the mock from chunk 2 can exercise the loop without a real InfluxDB or serial port. Verify: mock-loop test passes.

5. **Move the `thread::park`/`send` handshake** — keep `serial::get_meter_data` as the sender, wire it into `worker::run` via `thread::spawn` + `mpsc::channel`, matching the existing park-before-send logic in [src/dsmrlib/serial.rs](src/dsmrlib/serial.rs). Verify: `cargo clippy` clean, existing serial tests still pass.

6. **Remove `send_to_influxdb` from mod.rs** — delete the method and the imports it needed (`BufReader`, `mpsc`, `thread`, `Precision`). `DsmrClient` keeps `serial_device` and `influx_db`. Verify: `cargo build` with no dead imports.

7. **Update `main.rs`** — construct the `InfluxDbStore` from the `Client` returned by `setup_database()` and call `worker::run(&store)` instead of `send_to_influxdb`. Verify: `cargo build` and the 12 existing tests still pass.

### 4. Commit on `bugfixes/improve-performance`

- Commit the remaining split changes (worker.rs, mod.rs, main.rs) with the attribution line — parser.rs, serial.rs, points.rs, lib.rs and Cargo.toml were already committed in `f39ec57`.
