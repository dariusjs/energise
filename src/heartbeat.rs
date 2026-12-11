//! External health signal for the collection pipeline (architectural gap:
//! "no health check / liveness probe"). systemd can tell whether the process
//! is alive, but not whether it is still *receiving frames*. The reader
//! thread stamps a shared "last frame received" timestamp; this module writes
//! it to a file every few seconds so an external watchdog (systemd timer,
//! cron, or a check script) can restart the binary when the timestamp goes
//! stale — catching a stuck serial port or deadlocked reader that keeps the
//! process alive but stops collecting data.
//!
//! Deliberately dependency-free: an HTTP endpoint would pull in a web
//! framework for a single number, while a file is readable by any watchdog
//! with `cat`.

use log::{error, info};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How often the heartbeat file is refreshed. Frames arrive ~1/sec, so a
/// watchdog threshold of 60–120s distinguishes "stuck" from "busy" with
/// plenty of margin.
pub const WRITE_INTERVAL: Duration = Duration::from_secs(5);

/// Current Unix time in milliseconds, saturating at 0 on clock skew.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Write `timestamp` to `path` atomically (temp file + rename), so a
/// watchdog reading the file never sees a half-written value.
fn write_atomic(path: &Path, timestamp: u64) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, timestamp.to_string())?;
    std::fs::rename(&tmp, path)
}

/// Spawn the heartbeat writer thread: every `interval`, write the current
/// value of `last_frame_ms` to `path`. The file is written once immediately
/// so a freshly started process never looks stale.
///
/// The thread is detached: on process exit (graceful shutdown or kill) it
/// dies with the process, and a stale file is exactly the signal the
/// watchdog should act on.
pub fn spawn_writer(last_frame_ms: Arc<AtomicU64>, path: PathBuf, interval: Duration) {
    thread::spawn(move || {
        info!(
            "Heartbeat: writing last-frame timestamp to {} every {}s",
            path.display(),
            interval.as_secs()
        );
        loop {
            let timestamp = last_frame_ms.load(Ordering::Relaxed);
            if let Err(e) = write_atomic(&path, timestamp) {
                error!("Heartbeat: failed to write {}: {}", path.display(), e);
            }
            thread::sleep(interval);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_atomic_replaces_content() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("energise-heartbeat-test-{}.txt", now_ms()));
        write_atomic(&path, 12345).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "12345");
        // Overwriting replaces the value (and leaves no temp file behind).
        write_atomic(&path, 67890).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "67890");
        assert!(!path.with_extension("tmp").exists());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn writer_thread_updates_file() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("energise-heartbeat-thread-test-{}.txt", now_ms()));
        let last = Arc::new(AtomicU64::new(42));
        let handle_ts = last.clone();
        spawn_writer(handle_ts, path.clone(), Duration::from_millis(50));
        // Give the writer a moment to run at least once.
        thread::sleep(Duration::from_millis(300));
        let content = std::fs::read_to_string(&path).unwrap();
        assert_eq!(content, "42");
        // Update the shared value; the next write must reflect it.
        last.store(43, Ordering::Relaxed);
        thread::sleep(Duration::from_millis(300));
        let content = std::fs::read_to_string(&path).unwrap();
        assert_eq!(content, "43");
        std::fs::remove_file(&path).unwrap();
    }
}
