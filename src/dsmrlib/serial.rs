use super::parser::UsageData;
use log::info;
use serialport::SerialPort;
use std::io::BufRead;
use std::io::BufReader;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::Duration;

/// Counts P1 messages that failed to deserialise (silent-failure risk:
/// "parser errors are logged but not counted"). The running total is logged
/// with the first few failures and then sampled (see `should_log_parse_error`)
/// and summarised when the reader thread exits, so a meter firmware change
/// that alters the P1 format shows up as a rising rate of lost frames rather
/// than anonymous error lines.
pub static PARSE_ERRORS: AtomicU64 = AtomicU64::new(0);

const BAUD_RATE: u32 = 115_200;
const TIMEOUT: u64 = 1000;
const REOPEN_DELAY: u64 = 500;
/// Log the first `PARSE_ERROR_LOG_FIRST` parse errors in full, then every
/// `PARSE_ERROR_LOG_EVERY`th one after that. A persistent failure mode
/// (meter firmware change, flaky cable) would otherwise emit one `error!`
/// line per frame forever — ~86k lines/day on the Pi. Only the log is
/// sampled; the `PARSE_ERRORS` counter still tracks every error.
const PARSE_ERROR_LOG_FIRST: u64 = 5;
const PARSE_ERROR_LOG_EVERY: u64 = 100;

/// Open the serial device with the settings P1 meters expect.
///
/// A transient USB disconnect can surface here as an io::Error (e.g.
/// BrokenPipe or NotFound). get_meter_data calls this to reopen the port
/// after a read error, so a transient disconnect doesn't permanently end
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

/// Whether the `total`th parse error should be logged: the first
/// `PARSE_ERROR_LOG_FIRST` in full, then every `PARSE_ERROR_LOG_EVERY`th.
///
/// A persistent failure mode (meter firmware change, flaky cable) would
/// otherwise emit one `error!` line per frame forever. The `PARSE_ERRORS`
/// counter still increments on every error and the exit summary reports the
/// full total — only the per-frame log is sampled. Extracted as a pure
/// function so the gating rule is unit-testable at its boundaries, the same
/// approach as the retry-budget helper in the InfluxDB startup fix.
fn should_log_parse_error(total: u64) -> bool {
    total <= PARSE_ERROR_LOG_FIRST || total.is_multiple_of(PARSE_ERROR_LOG_EVERY)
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
                // noting the running total (see `should_log_parse_error`).
                if should_log_parse_error(total) {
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
    Ok(())
}

/// The reader thread: keeps collecting frames from the serial port and
/// sends each deserialised record to the writer, reopening the port on a
/// transient read error so a USB disconnect doesn't permanently end
/// collection. Thin wrapper around the generic `read_frames` core.
pub fn get_meter_data(
    reader: std::io::Lines<BufReader<Box<dyn SerialPort>>>,
    sender: SyncSender<UsageData>,
    device: &str,
    shutdown: std::sync::Arc<AtomicBool>,
    last_frame_ms: std::sync::Arc<AtomicU64>,
) -> Result<(), std::io::Error> {
    info!("Reading meter data");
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
            Ok("/ISK5\\2M550E-1012".to_string()),
            Ok("0-0:1.0.0(201221010833W)".to_string()),
            Ok("!checksum".to_string()),
        ]);
        let frame = collect_frame(reader).unwrap();
        assert_eq!(frame.len(), 2);
        assert_eq!(frame[0], "/ISK5\\2M550E-1012");
        assert_eq!(frame[1], "0-0:1.0.0(201221010833W)");
    }

    #[test]
    fn test_collect_frame_stops_at_checksum() {
        // The frame ends at (but excludes) the '!' checksum line.
        let reader = fake_lines(vec![
            Ok("/ISK5\\2M550E-1012".to_string()),
            Ok("1-0:1.7.0(00.229*kW)".to_string()),
            Ok("!1154".to_string()),
            Ok("/ISK5\\2M550E-1012".to_string()), // next frame header, not taken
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
    fn test_should_log_parse_error_rate_limits() {
        // The first five parse errors are logged in full ...
        for total in 1..=PARSE_ERROR_LOG_FIRST {
            assert!(
                should_log_parse_error(total),
                "error {} should be logged in full",
                total
            );
        }
        // ... errors in between are silent ...
        for total in (PARSE_ERROR_LOG_FIRST + 1)..PARSE_ERROR_LOG_EVERY {
            assert!(
                !should_log_parse_error(total),
                "error {} should be silent",
                total
            );
        }
        // ... then every 100th, each noting the running total.
        for multiple in (PARSE_ERROR_LOG_EVERY..=1000).step_by(PARSE_ERROR_LOG_EVERY as usize) {
            assert!(
                should_log_parse_error(multiple),
                "error {} should be logged",
                multiple
            );
            assert!(
                !should_log_parse_error(multiple + 1),
                "error {} should be silent",
                multiple + 1
            );
        }
    }

    #[test]
    fn test_read_error_stops_collection() {
        // A read error ends frame collection without unwinding the thread:
        // collect_frame logs it and propagates the error, so get_meter_data
        // can reopen the port on transient disconnects and collection resumes.
        let reader = fake_lines(vec![
            Ok("/ISK5\\2M550E-1012".to_string()),
            Err(std::io::Error::other("read failed")),
        ]);
        let result = collect_frame(reader);
        assert!(result.is_err());
    }
}
