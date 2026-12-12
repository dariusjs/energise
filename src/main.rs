mod dsmrlib;
mod heartbeat;
mod influx_wrapper;
use log::{error, info};
use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::signal::unix::{SignalKind, signal};

/// Wait for SIGTERM or SIGINT, then set the shutdown flag so the reader
/// thread stops and the worker drains queued frames before exiting. If
/// signal registration fails, log and return without setting the flag —
/// the process then runs until killed, as before.
async fn shutdown_signal(shutdown: Arc<AtomicBool>) {
    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(s) => s,
        Err(e) => {
            error!("Failed to listen for SIGTERM: {}", e);
            return;
        }
    };
    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(s) => s,
        Err(e) => {
            error!("Failed to listen for SIGINT: {}", e);
            return;
        }
    };
    tokio::select! {
        _ = sigterm.recv() => info!("Received SIGTERM"),
        _ = sigint.recv() => info!("Received SIGINT"),
    }
    info!("Shutdown requested: draining queued frames before exit");
    shutdown.store(true, Ordering::SeqCst);
}

/// Read configuration from the environment, exiting with a clear error when
/// a variable is missing, instead of silently defaulting.
#[tokio::main]
async fn main() {
    env_logger::init();
    let influxdb_client = influx_wrapper::from_env().unwrap_or_else(|e| {
        error!("{}", e);
        std::process::exit(1);
    });
    let influx_db = influxdb_client.setup_database().await;
    // The serial device is read from the environment, failing fast when
    // SERIAL_DEVICE is missing, instead of hardcoding /dev/ttyUSB0. The
    // error names the variable so the failure is obvious.
    let serial_device: String = env::var("SERIAL_DEVICE").unwrap_or_else(|_| {
        error!("SERIAL_DEVICE is not set");
        std::process::exit(1);
    });

    match influx_db {
        Ok(client) => {
            info!("influx_db: {:?}", client);
            let dsmr_client = dsmrlib::DsmrClient {
                serial_device,
                influx_db: client.clone(),
            };
            // The worker loop stores frames; serial-port and InfluxDB
            // errors are logged where they happen (the reader thread and
            // the store), not here.
            let store = dsmrlib::worker::InfluxDbStore::new(client);
            // Graceful shutdown: a watcher task waits for SIGTERM/SIGINT
            // and sets the flag; stream() lets the reader stop and the
            // worker drain queued frames before returning.
            let shutdown = Arc::new(AtomicBool::new(false));
            tokio::spawn(shutdown_signal(shutdown.clone()));
            // Health check: the reader stamps this timestamp on every
            // received frame; when HEARTBEAT_FILE is set, a writer thread
            // persists it so an external watchdog can detect "process alive
            // but no frames" and restart the binary. Seeded with the start
            // time so a fresh start never looks stale.
            let last_frame_ms = Arc::new(AtomicU64::new(heartbeat::now_ms()));
            if let Ok(path) = env::var("HEARTBEAT_FILE") {
                heartbeat::spawn_writer(
                    last_frame_ms.clone(),
                    path.into(),
                    heartbeat::WRITE_INTERVAL,
                );
            } else {
                info!("HEARTBEAT_FILE not set: health-check file disabled");
            }
            // stream() has no error path (plan phase 3, item 9): the
            // initial serial open happens on the reader thread, which
            // retries a failed open there, so streaming ends only when the
            // reader disconnects. Log the end so the stop is visible
            // instead of silent.
            dsmr_client.stream(&store, shutdown, last_frame_ms).await;
            info!("Streaming ended");
        }
        // Exit non-zero: systemd's `Restart=on-failure` only restarts on a
        // non-zero exit, so returning normally here would leave the service
        // "active" but doing nothing.
        Err(e) => {
            error!("{}", e);
            std::process::exit(1);
        }
    }
}
