use super::parser::UsageData;
use super::should_log_repeated_error;
use log::info;
use serialport::SerialPort;
use std::io::BufRead;
use std::io::BufReader;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::Duration;

/// Counts P1 messages that failed to deserialise (silent-failure risk:
/// "parser errors are logged but not counted"). The running total is logged
/// with the first few failures and then sampled (see
/// `should_log_repeated_error`) and summarised when the reader thread exits,
/// so a meter firmware change that alters the P1 format shows up as a rising
/// rate of lost frames rather than anonymous error lines.
pub static PARSE_ERRORS: AtomicU64 = AtomicU64::new(0);

const BAUD_RATE: u32 = 115_200;
const TIMEOUT: u64 = 1000;
const REOPEN_DELAY: u64 = 500;

/// Open the serial device with the settings P1 meters expect.
///
/// A transient USB disconnect can surface here as an io::Error (e.g.
/// BrokenPipe or NotFound). get_meter_data calls this for the initial
/// open (on the reader thread, retrying on failure — plan phase 3,
/// item 9) and to reopen the port after a read error, so neither a late
/// enumerating meter nor a transient disconnect permanently ends
/// collection.
pub fn open_port(device: &str) -> Result<Box<dyn SerialPort>, std::io::Error> {
    let port = serialport::new(device, BAUD_RATE)
        .timeout(Duration::from_millis(TIMEOUT))
        .open()?;
    info!("Receiving data on {} at {} baud", device, BAUD_RATE);
    Ok(port)
}

/// Collect the lines of one P1 frame: from the device header line ('/')
/// up to (but not including) the checksum line ('!').
///
/// Generic over any reader, so tests can feed fake lines without a
/// real serial port. A read error is propagated to the caller, which
/// decides what to do next — see `get_meter_data`, which logs it and
/// reopens the port on transient disconnects.
pub fn collect_frame<B>(reader: B) -> Result<Vec<String>, std::io::Error>
where
    B: Iterator<Item = Result<String, std::io::Error>>,
{
    // Collect lines until the '/' header, then until the '!' checksum.
    let mut frame = Vec::new();
    let mut collecting = false;
    for line in reader {
        match line {
            Ok(line) => {
                // Start collecting at the '/' header line.
                if line.starts_with('/') {
                    collecting = true;
                }
                // Stop at the '!' checksum line (exclusive).
                if line.starts_with('!') {
                    break;
                }
                if collecting {
                    frame.push(line);
                }
            }
            Err(e) => {
                // Propagate the read error so the caller (get_meter_data)
                // can log it and reopen the port, rather than silently
                // returning a partial frame.
                log::error!("Serial read error: {}", e);
                return Err(e);
            }
        }
    }
    Ok(frame)
}

/// The reader core: keeps collecting frames and sends each deserialised
/// record to the writer, until the writer disconnects or shutdown is set.
///
/// Generic over the line iterator `R` and a `reopen` callback, so the same
/// loop runs against a real serial port (see `get_meter_data`) and against
/// fake data in integration tests (tests/pipeline.rs) — no serial hardware
/// needed. The bounded channel provides back-pressure: `send` blocks while
/// the buffer is full.
///
/// The graceful-shutdown flag is checked between frames, so the frame being
/// collected still finishes and queued frames are drained by the worker
/// before the process exits.
pub fn read_frames<R, F>(
    mut reader: R,
    sender: SyncSender<UsageData>,
    mut reopen: F,
    shutdown: std::sync::Arc<AtomicBool>,
    last_frame_ms: std::sync::Arc<AtomicU64>,
) -> Result<(), std::io::Error>
where
    R: Iterator<Item = Result<String, std::io::Error>>,
    F: FnMut() -> Result<R, std::io::Error>,
{
    loop {
        // Graceful shutdown: stop collecting so the worker can drain the
        // queue and the process can exit cleanly.
        if shutdown.load(Ordering::Relaxed) {
            info!("Shutdown requested: reader thread stopping after the current queue");
            break;
        }
        // Catch the read error rather than letting `?` unwind the thread.
        // A transient USB disconnect ends frame collection but not the loop.
        let message = match collect_frame(&mut reader) {
            Ok(message) => message,
            Err(e) => {
                // The read error ended this frame; log it and reopen the
                // port so a transient disconnect doesn't end collection.
                log::error!("Serial read error ended frame collection: {}", e);
                match reopen() {
                    Ok(new_reader) => {
                        // Reopen succeeded: the fresh reader replaces the
                        // old iterator, so collection resumes on the next frame.
                        reader = new_reader;
                    }
                    Err(reopen_err) => {
                        // The reopen failed — log it, then park briefly so
                        // the loop retries again instead of spinning.
                        log::error!("Serial port reopen failed: {}", reopen_err);
                        std::thread::sleep(Duration::from_millis(REOPEN_DELAY));
                    }
                }
                continue;
            }
        };
        // Stamp the health-check timestamp: a frame was received from the
        // meter, so the external heartbeat file stays fresh.
        last_frame_ms.store(crate::heartbeat::now_ms(), Ordering::Relaxed);
        let record = match super::parser::deserialise_p1_message(&message) {
            Ok(r) => r,
            Err(e) => {
                let total = PARSE_ERRORS.fetch_add(1, Ordering::Relaxed) + 1;
                // Rate-limited: first few in full, then every 100th, each
                // noting the running total (see `should_log_repeated_error`).
                if should_log_repeated_error(total) {
                    log::error!(
                        "Failure to deserialise p1 message ({} parse errors so far): {}",
                        total,
                        e
                    );
                }
                continue;
            }
        };
        match sender.send(record) {
            Ok(_) => {}
            Err(_) => {
                // The writer has ended (sender dropped). Nothing to send
                // any more, so leave the loop instead of retrying the port.
                log::error!("Reader thread stopping: the writer has disconnected the channel");
                break;
            }
        }
    }
    // Summarise the parse-error count so the rate of data loss is visible
    // at exit too.
    let parse_errors = PARSE_ERRORS.load(Ordering::Relaxed);
    if parse_errors > 0 {
        log::error!("Reader thread finished with {} parse errors", parse_errors);
    }
    // Missing optional records are partial data loss rather than frame
    // loss: warn, not error — but still summarise so the degradation is
    // visible at exit (plan phase 3, item 4).
    let missing_records = super::parser::MISSING_RECORDS.load(Ordering::Relaxed);
    if missing_records > 0 {
        log::warn!(
            "Reader thread finished with {} missing optional records",
            missing_records
        );
    }
    Ok(())
}

/// The reader thread: opens the serial port, then keeps collecting frames
/// and sends each deserialised record to the writer, reopening the port on
/// a transient read error so a USB disconnect doesn't permanently end
/// collection. Thin wrapper around the generic `read_frames` core.
///
/// The *initial* open happens here, on the reader thread — not on the
/// caller's async context (plan phase 3, item 9): `open_port` can block up
/// to its 1s timeout on a wedged USB device, and a failed initial open
/// used to propagate out of `stream()` to an exit-0 log line — a silent
/// failure. Now a failed open is retried on the `REOPEN_DELAY` loop, so a
/// Pi that boots before the USB meter enumerates still collects once the
/// device appears; the shutdown flag is checked between attempts so
/// `systemctl stop` during the boot race still works.
pub fn get_meter_data(
    device: &str,
    sender: SyncSender<UsageData>,
    shutdown: std::sync::Arc<AtomicBool>,
    last_frame_ms: std::sync::Arc<AtomicU64>,
) -> Result<(), std::io::Error> {
    info!("Reading meter data");
    // Initial open, retried on the REOPEN_DELAY loop (plan phase 3,
    // item 9) — the same machinery the reopen closure below uses after a
    // read error. Each failed attempt is logged and retried; the loop ends
    // at the first successful open or when shutdown is requested.
    let reader = loop {
        if shutdown.load(Ordering::Relaxed) {
            info!("Shutdown requested before the serial port opened: reader thread stopping");
            return Ok(());
        }
        match open_port(device) {
            Ok(port) => break lines_reader(BufReader::new(port)),
            Err(e) => {
                log::error!(
                    "Serial port open failed: {} — retrying in {}ms",
                    e,
                    REOPEN_DELAY
                );
                std::thread::sleep(Duration::from_millis(REOPEN_DELAY));
            }
        }
    };
    read_frames(
        reader,
        sender,
        || {
            log::info!(
                "Attempting to reopen serial port {} after a read error",
                device
            );
            open_port(device).map(|port| BufReader::new(port).lines())
        },
        shutdown,
        last_frame_ms,
    )
}

/// Build a std::io::Lines iterator over a BufReader on a serial port.
pub fn lines_reader(
    port: BufReader<Box<dyn SerialPort>>,
) -> std::io::Lines<BufReader<Box<dyn SerialPort>>> {
    port.lines()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fake reader: a Vec of Result<String> lines, wrapped like the
    /// iterator a real BufReader produces.
    fn fake_lines(lines: Vec<Result<String, std::io::Error>>) -> FakeReader {
        FakeReader { lines }
    }

    struct FakeReader {
        lines: Vec<Result<String, std::io::Error>>,
    }

    impl Iterator for FakeReader {
        type Item = Result<String, std::io::Error>;

        fn next(&mut self) -> Option<Self::Item> {
            if self.lines.is_empty() {
                None
            } else {
                Some(self.lines.remove(0))
            }
        }
    }

    #[test]
    fn test_collect_frame_skips_to_header() {
        // Lines before the '/' header are skipped.
        let reader = fake_lines(vec![
            Ok("before-header".to_string()),
            Ok("/ISK5\\TEST-METER-0001".to_string()),
            Ok("0-0:1.0.0(201221010833W)".to_string()),
            Ok("!checksum".to_string()),
        ]);
        let frame = collect_frame(reader).unwrap();
        assert_eq!(frame.len(), 2);
        assert_eq!(frame[0], "/ISK5\\TEST-METER-0001");
        assert_eq!(frame[1], "0-0:1.0.0(201221010833W)");
    }

    #[test]
    fn test_collect_frame_stops_at_checksum() {
        // The frame ends at (but excludes) the '!' checksum line.
        let reader = fake_lines(vec![
            Ok("/ISK5\\TEST-METER-0001".to_string()),
            Ok("1-0:1.7.0(00.229*kW)".to_string()),
            Ok("!1154".to_string()),
            Ok("/ISK5\\TEST-METER-0001".to_string()), // next frame header, not taken
        ]);
        let frame = collect_frame(reader).unwrap();
        assert_eq!(frame.len(), 2);
        assert_eq!(frame[1], "1-0:1.7.0(00.229*kW)");
    }

    #[test]
    fn test_collect_frame_empty_when_no_header() {
        // No '/' header line means no frame is collected.
        let reader = fake_lines(vec![
            Ok("no-header".to_string()),
            Ok("no-header-2".to_string()),
        ]);
        let frame = collect_frame(reader).unwrap();
        assert!(frame.is_empty());
    }

    #[test]
    fn test_read_error_stops_collection() {
        // A read error ends frame collection without unwinding the thread:
        // collect_frame logs it and propagates the error, so get_meter_data
        // can reopen the port on transient disconnects and collection resumes.
        let reader = fake_lines(vec![
            Ok("/ISK5\\TEST-METER-0001".to_string()),
            Err(std::io::Error::other("read failed")),
        ]);
        let result = collect_frame(reader);
        assert!(result.is_err());
    }

    #[test]
    fn test_initial_open_failure_retries_until_shutdown() {
        // Plan phase 3, item 9: a failed *initial* open — e.g. a Pi that
        // boots before the USB meter enumerates — must not end collection
        // or propagate: the reader thread retries on the REOPEN_DELAY loop
        // until the device appears or shutdown is requested.
        let (sender, _receiver) = std::sync::mpsc::sync_channel(1);
        let shutdown = std::sync::Arc::new(AtomicBool::new(false));
        let last_frame_ms = std::sync::Arc::new(AtomicU64::new(0));
        // Set the shutdown flag half a REOPEN_DELAY after the loop's first
        // failed attempt, so the retry loop observes it on its next
        // iteration rather than on the first check.
        let shutdown_for_thread = shutdown.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(REOPEN_DELAY / 2));
            shutdown_for_thread.store(true, Ordering::SeqCst);
        });
        let start = std::time::Instant::now();
        // A device path that never exists: every open attempt fails
        // immediately (NotFound), so the loop logs, sleeps REOPEN_DELAY,
        // and retries — then stops when it sees the shutdown flag.
        let result = get_meter_data(
            "/dev/nonexistent-energise-test",
            sender,
            shutdown,
            last_frame_ms,
        );
        assert!(
            result.is_ok(),
            "a failed initial open must not propagate — the reader retries"
        );
        // At least one retry cycle (a REOPEN_DELAY sleep) must have
        // elapsed: the loop gave the device another chance instead of
        // exiting on the first failure.
        assert!(
            start.elapsed() >= Duration::from_millis(REOPEN_DELAY),
            "the reader should have retried rather than exiting on the first failure"
        );
    }
}
