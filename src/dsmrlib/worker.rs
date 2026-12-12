use super::parser::UsageData;
use super::points::usage_to_points;
use super::should_log_repeated_error;
use influx_db_client::Precision;
use std::error::Error;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Frame-loss counters (silent-failure risk: "no visibility into frame
/// loss"). FRAMES_RECEIVED counts every frame handed to the worker loop;
/// FRAMES_SKIPPED counts frames dropped after exhausted write retries or a
/// failed point conversion; STORE_ERRORS counts frames the `Storage` impl
/// returned `Err` for — a per-frame failure the worker logs, counts, and
/// skips rather than propagating (plan phase 3, item 7). All are summarised
/// when the worker exits, so an InfluxDB outage or a misbehaving store
/// leaves a visible trail instead of failing silently.
pub static FRAMES_RECEIVED: AtomicU64 = AtomicU64::new(0);
pub static FRAMES_SKIPPED: AtomicU64 = AtomicU64::new(0);
pub static STORE_ERRORS: AtomicU64 = AtomicU64::new(0);

/// Last known InfluxDB write state, for the health endpoint (plan phase
/// 3, item 10): `true` after a successful write, `false` once a write
/// exhausts its retries. Intermediate retry failures leave it unchanged —
/// it reflects the last *settled* outcome. Starts `false`, so a process
/// stuck before its first successful write reports the store as down.
/// Unlike the counters above it is a state flag, not a tally: the health
/// endpoint reads it directly rather than summarising it at exit.
pub static INFLUXDB_OK: AtomicBool = AtomicBool::new(false);

/// Exponential-backoff bounds for retrying an InfluxDB write. The delay
/// starts at `WRITE_RETRY_START` and doubles each failure, capped at
/// `WRITE_RETRY_MAX`. After `WRITE_MAX_ATTEMPTS` failed attempts the frame
/// is skipped so a transient blip doesn't end the worker. Write retries are
/// bounded (unlike connection re-establishment) because the program reads
/// real-time serial data and can't block forever on a single frame.
const WRITE_RETRY_START: Duration = Duration::from_secs(1);
const WRITE_RETRY_MAX: Duration = Duration::from_secs(30);
const WRITE_MAX_ATTEMPTS: u32 = 3;

/// Capacity of the internal std→tokio bridge channel inside `run` (plan
/// phase 3, item 8). It was 1, which parked the drain task against the
/// store loop on every frame: fine at 1 frame/sec, but a small buffer lets
/// the reader run a few frames ahead of the writer cheaply if frames are
/// ever batched or the meter rate increases. `UsageData` is a few hundred
/// bytes, so the memory cost is a few kilobytes, and the total pipeline
/// depth stays bounded (the reader→worker `sync_channel` plus this), so
/// back-pressure still reaches the serial port during an InfluxDB outage.
const INTERNAL_CHANNEL_CAPACITY: usize = 8;

/// Storage trait: writes one frame's UsageData to a storage backend.
// The trait is only used within this crate, so the async_fn_in_trait
// lint (auto-trait bounds on the Future) is intentionally suppressed.
#[allow(async_fn_in_trait)]
pub trait Storage {
    async fn store(&self, data: &UsageData) -> Result<(), Box<dyn Error>>;
}

/// Worker loop: receive frames from the serial reader and store each one.
/// Parameterised over `S: Storage` so tests can exercise the loop with the
/// mock, without a real InfluxDB or serial port.
///
/// This loop has **no error path**: a `store()` error is a per-frame failure
/// that is logged, counted (`STORE_ERRORS`), and skipped — never propagated
/// (plan phase 3, item 7). It returns only when the reader disconnects the
/// channel. Propagating store errors would end collection and exit 0, which
/// systemd's `Restart=on-failure` ignores, turning a storage problem into a
/// silent failure.
pub async fn run<S: Storage>(receiver: std::sync::mpsc::Receiver<UsageData>, store: &S) {
    // Loop until the reader thread disconnects the channel. The blocking
    // recv() is offloaded to a dedicated blocking task, so it doesn't stall
    // the async runtime; frames pass through a bounded async channel to the
    // worker loop, where each one is stored asynchronously.
    let (async_sender, mut async_receiver) = tokio::sync::mpsc::channel(INTERNAL_CHANNEL_CAPACITY);
    // The receiver is owned so it can be moved into the spawn_blocking
    // closure (a reference to it wouldn't be Send). The blocking task keeps
    // draining the std channel; blocking_send keeps back-pressure between
    // reader and writer, and when the reader disconnects the sender is
    // dropped, which ends the async loop.
    // Spawn the blocking task; the handle is discarded because the task
    // always terminates on its own: it ends when the reader drops the
    // sender (recv() errors) or when this function returns and the async
    // sender is dropped (blocking_send() errors). Since stream() consumes
    // the client, repeated calls can't accumulate blocking tasks.
    tokio::task::spawn_blocking(move || {
        // Drain the std channel; Err(_) means the reader thread
        // disconnected the channel and the loop ends.
        while let Ok(data) = receiver.recv() {
            // A failed send means the async loop ended and the sender was
            // dropped; break out of the blocking task too.
            if async_sender.blocking_send(data).is_err() {
                break;
            }
        }
    });
    // Async loop: await each frame from the bounded async channel and store it.
    loop {
        let data = async_receiver.recv().await;
        match data {
            Some(data) => {
                FRAMES_RECEIVED.fetch_add(1, Ordering::Relaxed);
                // Storage error contract (plan phase 3, item 7): a store()
                // error is a per-frame failure, not a fatal one. Log it
                // (rate-limited, like the parse-error and missing-record
                // logs), count it, and keep collecting — the same
                // degrade-gracefully philosophy as InfluxDbStore, which skips
                // frames it can't write rather than ending the worker.
                // Propagating the error would end collection and exit 0,
                // which Restart=on-failure ignores — a silent failure — so
                // run() has no error path at all.
                if let Err(e) = store.store(&data).await {
                    let total = STORE_ERRORS.fetch_add(1, Ordering::Relaxed) + 1;
                    if should_log_repeated_error(total) {
                        log::error!(
                            "Store failed for a frame ({} store errors so far): {} — continuing",
                            total,
                            e
                        );
                    }
                }
            }
            None => break, // sender dropped (reader disconnected).
        }
    }
    // Reached when the reader thread disconnects the channel. Summarise the
    // loss counters so frame loss is visible even if the logs scrolled by.
    let received = FRAMES_RECEIVED.load(Ordering::Relaxed);
    let skipped = FRAMES_SKIPPED.load(Ordering::Relaxed);
    let store_errors = STORE_ERRORS.load(Ordering::Relaxed);
    let lost = skipped + store_errors;
    if lost > 0 {
        log::error!(
            "Worker finished: {} of {} received frames were not stored ({} lost to write/conversion failures, {} to store errors)",
            lost,
            received,
            skipped,
            store_errors
        );
    } else {
        log::info!("Worker finished: {} frames received, none lost", received);
    }
}

/// Real implementation: writes frames to an InfluxDB client.
pub struct InfluxDbStore {
    client: influx_db_client::Client,
}

/// Construct a store from an existing InfluxDB client.
impl InfluxDbStore {
    pub fn new(client: influx_db_client::Client) -> Self {
        InfluxDbStore { client }
    }
}

impl Storage for InfluxDbStore {
    async fn store(&self, data: &UsageData) -> Result<(), Box<dyn Error>> {
        // Convert the frame to points once, before the retry loop. The
        // conversion is deterministic, so a failure can never succeed on
        // retry — the frame is skipped immediately instead of burning
        // attempts on work that will always fail the same way. Retries
        // below then only re-issue the network call, which is the only
        // step that can transiently fail (plan phase 3, item 6).
        let points = match usage_to_points(data) {
            Ok(points) => points,
            Err(e) => {
                // Count it so the loss is visible in the summary.
                let skipped = FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed) + 1;
                log::error!(
                    "Failed to convert usage data to points ({} frames skipped so far): {}",
                    skipped,
                    e
                );
                return Ok(());
            }
        };
        // Retry the write with exponential backoff; if it still fails, skip
        // this frame and continue so a transient InfluxDB/network blip
        // doesn't end the worker (plan 1.2). write_points takes the points
        // by value, but it only serialises them into the line protocol —
        // passing &points re-sends the same converted points on every
        // attempt, so the conversion above is never repeated.
        let mut delay = WRITE_RETRY_START;
        for attempt in 1..=WRITE_MAX_ATTEMPTS {
            match self
                .client
                .write_points(&points, Some(Precision::Nanoseconds), None)
                .await
            {
                Ok(()) => {
                    // The store is working: flip the health flag (plan
                    // phase 3, item 10) before returning.
                    INFLUXDB_OK.store(true, Ordering::Relaxed);
                    return Ok(());
                }
                Err(e) => {
                    if attempt == WRITE_MAX_ATTEMPTS {
                        // The write never settled: flip the health flag
                        // (plan phase 3, item 10) so the health endpoint
                        // reports the store as down.
                        INFLUXDB_OK.store(false, Ordering::Relaxed);
                        let skipped = FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed) + 1;
                        log::error!(
                            "Giving up on this frame after {} write attempts, skipping ({} frames skipped so far): {}",
                            WRITE_MAX_ATTEMPTS,
                            skipped,
                            e
                        );
                        return Ok(());
                    }
                    log::error!(
                        "InfluxDB write failed (attempt {}/{}): {} — retrying in {}s",
                        attempt,
                        WRITE_MAX_ATTEMPTS,
                        e,
                        delay.as_secs()
                    );
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(WRITE_RETRY_MAX);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::parser::{Measurement, Reading, Timestamp};
    use super::*;
    use chrono::TimeZone;
    use std::sync::Mutex;

    /// Mock implementation: records what was stored, stores nothing real.
    struct MockStore {
        stored: Mutex<Vec<UsageData>>,
    }

    impl Storage for MockStore {
        async fn store(&self, data: &UsageData) -> Result<(), Box<dyn Error>> {
            // store(&self) can't mutate, so use interior mutability.
            let mut guard = self.stored.lock().unwrap();
            guard.push(data.clone());
            Ok(())
        }
    }

    /// A Storage impl that fails the first `store()` call, then succeeds.
    /// Exercises the worker-loop error contract (plan phase 3, item 7): a
    /// store() error is a per-frame failure that must not end collection.
    struct FailingStore {
        calls: Mutex<usize>,
        stored: Mutex<Vec<UsageData>>,
    }

    impl Storage for FailingStore {
        async fn store(&self, data: &UsageData) -> Result<(), Box<dyn Error>> {
            let attempt = {
                let mut calls = self.calls.lock().unwrap();
                *calls += 1;
                *calls
            };
            if attempt == 1 {
                // Simulate a transient store failure on the first frame.
                return Err("simulated store failure".into());
            }
            self.stored.lock().unwrap().push(data.clone());
            Ok(())
        }
    }

    /// A UsageData fixture with one measurement and a timestamp.
    fn sample_usage_data() -> UsageData {
        UsageData {
            electricity_timestamp: Reading::Timestamp(Timestamp {
                timestamp: chrono::FixedOffset::east_opt(3600)
                    .unwrap()
                    .with_ymd_and_hms(2020, 12, 21, 1, 8, 33)
                    .unwrap(),
            }),
            power_receiving: Reading::Measurement(Measurement {
                value: 0.229,
                unit: "kW".to_string(),
            }),
            power_returning: Reading::Measurement(Measurement {
                value: 0.0,
                unit: "kW".to_string(),
            }),
            electricity_returned_reading_low_tariff: Some(Reading::Measurement(Measurement {
                value: 0.0,
                unit: "kWh".to_string(),
            })),
            electricity_returned_reading_normal_tariff: Some(Reading::Measurement(Measurement {
                value: 0.0,
                unit: "kWh".to_string(),
            })),
            electricity_reading_low_tariff: Some(Reading::Measurement(Measurement {
                value: 2134.177,
                unit: "kWh".to_string(),
            })),
            electricity_reading_normal_tariff: Some(Reading::Measurement(Measurement {
                value: 3448.211,
                unit: "kWh".to_string(),
            })),
            gas_reading: Some(Reading::Measurement(Measurement {
                value: 3799.479,
                unit: "m3".to_string(),
            })),
            gas_timestamp: Some(Reading::Timestamp(Timestamp {
                timestamp: chrono::FixedOffset::east_opt(3600)
                    .unwrap()
                    .with_ymd_and_hms(2010, 12, 21, 1, 5, 11)
                    .unwrap(),
            })),
            voltage: Some(Reading::Measurement(Measurement {
                value: 236.7,
                unit: "V".to_string(),
            })),
            current: Some(Reading::Measurement(Measurement {
                value: 1.0,
                unit: "A".to_string(),
            })),
        }
    }

    #[tokio::test]
    async fn mock_store_records_data() {
        let mock = MockStore {
            stored: Mutex::new(Vec::new()),
        };
        let data = sample_usage_data();
        mock.store(&data).await.unwrap();
        let stored = mock.stored.lock().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0], data);
    }

    #[tokio::test]
    async fn mock_worker_loop_stores_frames() {
        // Stand in for the serial reader: send one frame, then drop the sender
        // so the loop ends without a real InfluxDB or serial port.
        let (sender, receiver) = std::sync::mpsc::channel();
        let data = sample_usage_data();
        let value = data.clone();
        std::thread::spawn(move || {
            let _ = sender.send(value);
            // Dropping the sender disconnects the channel, ending the loop.
        });
        let mock = MockStore {
            stored: Mutex::new(Vec::new()),
        };
        run(receiver, &mock).await;
        let stored = mock.stored.lock().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0], data);
    }

    #[tokio::test]
    async fn store_error_is_counted_and_collection_continues() {
        // Plan phase 3, item 7: a store() error is a per-frame failure, not
        // a fatal one. FailingStore errors on the first frame then succeeds;
        // the worker must count the error, keep collecting, and store the
        // second frame. run() has no error path, so no `.unwrap()` is needed.
        let (sender, receiver) = std::sync::mpsc::channel();
        // A distinct second frame, so the test proves the *second* one was
        // stored (the first was dropped by the simulated error).
        let mut frame_two = sample_usage_data();
        frame_two.power_receiving = Reading::Measurement(Measurement {
            value: 9.999,
            unit: "kW".to_string(),
        });
        let second = frame_two.clone();
        std::thread::spawn(move || {
            // First frame: FailingStore errors on it. Second: stored.
            let _ = sender.send(sample_usage_data());
            let _ = sender.send(second);
            // Dropping the sender disconnects the channel, ending the loop.
        });
        let store = FailingStore {
            calls: Mutex::new(0),
            stored: Mutex::new(Vec::new()),
        };
        let before = STORE_ERRORS.load(Ordering::Relaxed);
        run(receiver, &store).await;
        let after = STORE_ERRORS.load(Ordering::Relaxed);
        // The first frame's store error was counted exactly once ...
        assert_eq!(after - before, 1, "the store error should be counted");
        // ... and collection continued: the second frame was stored.
        let stored = store.stored.lock().unwrap();
        assert_eq!(stored.len(), 1, "only the successful frame is stored");
        assert_eq!(stored[0], frame_two, "the second frame should be stored");
    }
}
