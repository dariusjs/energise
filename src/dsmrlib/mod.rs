// parser and serial are public so integration tests (tests/) can drive the
// pipeline with fake data: `read_frames` is generic over the reader, and
// `UsageData` is what the mock store asserts on.
pub mod parser;
mod points;
pub mod serial;
pub mod worker;
use log::{error, info};

/// Capacity of the bounded reader→worker channel. When the channel is
/// full, `send` blocks the reader thread, applying back-pressure all the
/// way to the serial port instead of letting the queue grow without
/// limit during an InfluxDB outage (a Pi with limited RAM could OOM).
const CHANNEL_CAPACITY: usize = 10;

/// Rate-limit policy for recurring per-frame error logs (parse errors in
/// serial.rs, missing-optional-record notes in parser.rs): log the first
/// `ERROR_LOG_FIRST` in full, then every `ERROR_LOG_EVERY`th, each noting
/// the running total. A persistent failure mode (meter firmware change,
/// flaky cable, a record that stopped appearing) would otherwise emit one
/// log line per frame forever — ~86k lines/day on the Pi.
pub(crate) const ERROR_LOG_FIRST: u64 = 5;
pub(crate) const ERROR_LOG_EVERY: u64 = 100;

/// Whether the `total`th occurrence of a recurring per-frame error should
/// be logged: the first `ERROR_LOG_FIRST` in full, then every
/// `ERROR_LOG_EVERY`th. The counters still track every occurrence — only
/// the log is sampled. Pure function so the gating rule is unit-testable
/// at its boundaries.
pub(crate) fn should_log_repeated_error(total: u64) -> bool {
    total <= ERROR_LOG_FIRST || total.is_multiple_of(ERROR_LOG_EVERY)
}

#[derive(Debug)]
pub struct DsmrClient {
    pub serial_device: String,
    // Kept per the refactor plan: the worker loop writes frames through
    // the store passed to stream(), so this field is intentionally unused
    // for now.
    #[allow(dead_code)]
    pub influx_db: influx_db_client::Client,
}

impl DsmrClient {
    /// Stream P1 frames from the serial port into the worker loop:
    /// spawn the reader thread (serial::get_meter_data), then run
    /// worker::run over the channel with the InfluxDbStore. The bounded
    /// mpsc channel provides back-pressure between reader and writer.
    /// The reader thread's JoinHandle is kept so any reader failure can be
    /// reported; serial-port errors are handled by the reader itself.
    ///
    /// This function has **no error path** (plan phase 3, item 9): the
    /// initial serial open happens inside the reader thread, which retries
    /// a failed open on its `REOPEN_DELAY` loop, so a Pi that boots before
    /// the USB meter enumerates still collects once the device appears.
    ///
    /// `shutdown` is the graceful-shutdown flag set by main's signal
    /// watcher (SIGTERM/SIGINT): the reader checks it between frames and
    /// stops, which lets the worker drain the already-queued frames before
    /// exiting instead of losing them when the process is killed.
    ///
    /// `last_frame_ms` is the health-check timestamp (ms since epoch) the
    /// reader stamps on every received frame; main's heartbeat writer
    /// persists it to the file an external watchdog checks.
    pub async fn stream(
        self,
        store: &worker::InfluxDbStore,
        shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
        last_frame_ms: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(CHANNEL_CAPACITY);
        // The reader thread opens the serial port itself (plan phase 3,
        // item 9): open_port can block up to its 1s timeout on a wedged
        // USB device, and doing it here would stall the async context —
        // and a failed initial open used to propagate out of stream() to
        // main's exit-0 "Streaming stopped" arm, a silent failure. The
        // reader retries a failed open on its REOPEN_DELAY loop instead.
        let handle = std::thread::spawn(move || {
            serial::get_meter_data(&self.serial_device, sender, shutdown, last_frame_ms)
        });
        // Run the worker loop, then join the reader thread so its result is
        // reported instead of vanishing (per plan 1.3). The worker loop has
        // no error path (plan phase 3, item 7): store errors are logged,
        // counted, and skipped inside run(), so this always completes.
        worker::run(receiver, store).await;
        match handle.join() {
            Ok(_) => info!("Reader thread finished"),
            Err(_) => error!("Reader thread panicked"),
        }
    }
}

// Point-building lives in src/dsmrlib/points.rs.
// Parser tests live in src/dsmrlib/parser.rs.
// Serial tests live in src/dsmrlib/serial.rs.

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_should_log_repeated_error_rate_limits() {
        // The first ERROR_LOG_FIRST occurrences are logged in full ...
        for total in 1..=ERROR_LOG_FIRST {
            assert!(
                should_log_repeated_error(total),
                "occurrence {} should be logged in full",
                total
            );
        }
        // ... occurrences in between are silent ...
        for total in (ERROR_LOG_FIRST + 1)..ERROR_LOG_EVERY {
            assert!(
                !should_log_repeated_error(total),
                "occurrence {} should be silent",
                total
            );
        }
        // ... then every ERROR_LOG_EVERYth, each noting the running total.
        for multiple in (ERROR_LOG_EVERY..=1000).step_by(ERROR_LOG_EVERY as usize) {
            assert!(
                should_log_repeated_error(multiple),
                "occurrence {} should be logged",
                multiple
            );
            assert!(
                !should_log_repeated_error(multiple + 1),
                "occurrence {} should be silent",
                multiple + 1
            );
        }
    }
}
