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
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(CHANNEL_CAPACITY);
        // Opening errors propagate to main.rs.
        let port = serial::open_port(&self.serial_device)?;
        // Wrap it so std::io::Lines can read it.
        let reader = std::io::BufReader::new(port);
        let lines = serial::lines_reader(reader);
        // Pass the device name so the reader can reopen the port on a
        // transient read error instead of unwinding.
        let handle = std::thread::spawn(move || {
            serial::get_meter_data(lines, sender, &self.serial_device, shutdown, last_frame_ms)
        });
        // Run the worker loop, then join the reader thread so its result is
        // reported instead of vanishing (per plan 1.3).
        let result = worker::run(receiver, store).await;
        match handle.join() {
            Ok(_) => info!("Reader thread finished"),
            Err(_) => error!("Reader thread panicked"),
        }
        result
    }
}

// Point-building lives in src/dsmrlib/points.rs.
// Parser tests live in src/dsmrlib/parser.rs.
// Serial tests live in src/dsmrlib/serial.rs.
