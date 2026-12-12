//! Integration test (plan phase 2): throw mocked serial data at the
//! pipeline and assert valid InfluxDB-ready records come out the other
//! side — fake serial data in, valid data back.
//!
//! It wires the same seams `DsmrClient::stream` composes in production,
//! with no serial hardware and no InfluxDB:
//!
//! 1. `FakeReader` feeds realistic P1 lines into `serial::read_frames`
//!    (generic over the reader, so fake lines stand in for the port).
//! 2. Frames flow through the bounded `std::sync::mpsc` channel into
//!    `worker::run` (generic over the `Storage` trait).
//! 3. A mock store records what a real InfluxDB write would have received;
//!    the test asserts the recorded `UsageData` is valid.
//!
//! Failure-path cases included: a read error that reopens and resumes
//! collection, a malformed frame that is counted and skipped without
//! stopping the valid frames behind it, and a frame missing only optional
//! records, which still reaches the store with those readings degraded
//! to `None` (plan phase 3, item 4). CI runs these on every push via
//! `cargo test`.

use energise::dsmrlib::parser::{MISSING_RECORDS, Measurement, Reading, UsageData};
use energise::dsmrlib::serial;
use energise::dsmrlib::worker;
use energise::health;
use energise::heartbeat;
use std::collections::VecDeque;
use std::error::Error;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

/// Mock store: records the frames a real InfluxDB write would have
/// received, stores nothing real.
#[derive(Default)]
struct MockStore {
    stored: Mutex<Vec<UsageData>>,
}

impl worker::Storage for MockStore {
    async fn store(&self, data: &UsageData) -> Result<(), Box<dyn Error>> {
        // store(&self) can't mutate, so use interior mutability.
        self.stored.lock().unwrap().push(data.clone());
        Ok(())
    }
}

/// A stand-in for the serial line iterator: yields the queued lines, then
/// reports an end-of-stream error. The error (rather than `None`) keeps
/// `collect_frame` on its error path, exactly like a dropped USB cable,
/// so the reader exercises the reopen logic instead of spinning.
struct FakeReader {
    lines: VecDeque<Result<String, std::io::Error>>,
}

impl FakeReader {
    fn new(lines: Vec<String>) -> Self {
        FakeReader {
            lines: lines.into_iter().map(Ok).collect(),
        }
    }
}

impl Iterator for FakeReader {
    type Item = Result<String, std::io::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.lines.pop_front().or_else(|| {
            Some(Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "fake end of stream",
            )))
        })
    }
}

/// A reopen callback that always fails ("the port is gone"), so the reader
/// parks on its retry delay instead of collecting more data.
fn failing_reopen() -> impl FnMut() -> Result<FakeReader, std::io::Error> {
    || Err(std::io::Error::other("no serial port in tests"))
}

/// One realistic P1 frame: header, all records the parser needs, checksum.
/// Winter-time timestamps (`W`, +1h).
fn frame_one() -> Vec<String> {
    vec![
        "/ISK5\\TEST-METER-0001".to_string(),
        "1-3:0.2.8(50)".to_string(),
        "0-0:1.0.0(201221010833W)".to_string(),
        "0-0:96.1.1(123456)".to_string(),
        "1-0:1.8.1(002134.177*kWh)".to_string(),
        "1-0:1.8.2(003448.211*kWh)".to_string(),
        "1-0:2.8.1(000000.000*kWh)".to_string(),
        "1-0:2.8.2(000000.000*kWh)".to_string(),
        "0-0:96.14.0(0001)".to_string(),
        "1-0:1.7.0(00.229*kW)".to_string(),
        "1-0:2.7.0(00.000*kW)".to_string(),
        "1-0:32.7.0(236.7*V)".to_string(),
        "1-0:31.7.0(001*A)".to_string(),
        "0-1:24.2.1(101221010511W)(03799.479*m3)".to_string(),
        "!".to_string(),
    ]
}

/// A second frame with different values, so the test can tell the frames
/// apart and prove both arrived in order.
fn frame_two() -> Vec<String> {
    vec![
        "/ISK5\\TEST-METER-0001".to_string(),
        "0-0:1.0.0(201221010933W)".to_string(),
        "1-0:1.8.1(002134.677*kWh)".to_string(),
        "1-0:1.8.2(003448.711*kWh)".to_string(),
        "1-0:2.8.1(000000.000*kWh)".to_string(),
        "1-0:2.8.2(000000.000*kWh)".to_string(),
        "1-0:1.7.0(00.500*kW)".to_string(),
        "1-0:2.7.0(00.000*kW)".to_string(),
        "1-0:32.7.0(240.0*V)".to_string(),
        "1-0:31.7.0(002*A)".to_string(),
        "0-1:24.2.1(101221010611W)(03800.000*m3)".to_string(),
        "!".to_string(),
    ]
}

/// A frame missing every record except one: deserialisation fails, the
/// frame must be skipped (and counted) without stopping the pipeline.
fn malformed_frame() -> Vec<String> {
    vec![
        "/ISK5\\TEST-METER-0001".to_string(),
        "1-0:1.7.0(00.229*kW)".to_string(),
        "!".to_string(),
    ]
}

/// Poll the mock store until `expected` frames have been stored (or time
/// out with a clear panic, instead of hanging the test run).
async fn wait_for_frames(store: &MockStore, expected: usize) {
    for _ in 0..100 {
        if store.stored.lock().unwrap().len() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {} frames", expected);
}

/// The handles `start_pipeline` hands back: the mock store, the shutdown
/// flag, the health-check timestamp, and the reader/worker join handles.
type PipelineHandles = (
    Arc<MockStore>,
    Arc<AtomicBool>,
    Arc<AtomicU64>,
    std::thread::JoinHandle<Result<(), std::io::Error>>,
    tokio::task::JoinHandle<()>,
);

/// Spawn the reader thread over a fake port and the worker loop over a
/// mock store; return the handles needed to shut both down gracefully,
/// plus the shared health-check timestamp the reader stamps.
fn start_pipeline(
    reader: FakeReader,
    reopen: impl FnMut() -> Result<FakeReader, std::io::Error> + Send + 'static,
) -> PipelineHandles {
    let (sender, receiver) = std::sync::mpsc::sync_channel(10);
    let shutdown = Arc::new(AtomicBool::new(false));
    let last_frame_ms = Arc::new(AtomicU64::new(0));
    // Clone the Arcs for the reader thread; the test keeps the originals
    // so it can trigger shutdown and check the timestamp.
    let shutdown_for_thread = shutdown.clone();
    let last_frame_for_thread = last_frame_ms.clone();
    let reader_thread = std::thread::spawn(move || {
        serial::read_frames(
            reader,
            sender,
            reopen,
            shutdown_for_thread,
            last_frame_for_thread,
        )
    });
    let store = Arc::new(MockStore::default());
    let worker_store = store.clone();
    let worker = tokio::spawn(async move {
        worker::run(receiver, worker_store.as_ref()).await;
    });
    (store, shutdown, last_frame_ms, reader_thread, worker)
}

/// Happy path: two fake serial frames in, two valid UsageData records out,
/// with the values a real InfluxDB write would have received.
#[tokio::test]
async fn fake_serial_frames_become_valid_usage_data() {
    let mut lines = frame_one();
    lines.extend(frame_two());
    let (store, shutdown, last_frame_ms, reader_thread, worker) =
        start_pipeline(FakeReader::new(lines), failing_reopen());

    wait_for_frames(&store, 2).await;
    // Graceful shutdown: the reader stops, the worker drains and exits.
    shutdown.store(true, Ordering::SeqCst);
    reader_thread.join().unwrap().unwrap();
    worker.await.unwrap();

    let stored = store.stored.lock().unwrap();
    assert_eq!(stored.len(), 2, "both frames should reach the store");
    // Frame 1 values.
    assert_eq!(
        stored[0].power_receiving,
        Reading::Measurement(Measurement {
            value: 0.229,
            unit: "kW".to_string()
        })
    );
    assert_eq!(
        stored[0].gas_reading,
        Some(Reading::Measurement(Measurement {
            value: 3799.479,
            unit: "m3".to_string()
        }))
    );
    // Frame 2 values — distinct, so both frames arrived in order.
    assert_eq!(
        stored[1].power_receiving,
        Reading::Measurement(Measurement {
            value: 0.500,
            unit: "kW".to_string()
        })
    );
    assert_eq!(
        stored[1].gas_reading,
        Some(Reading::Measurement(Measurement {
            value: 3800.000,
            unit: "m3".to_string()
        }))
    );
    // The health-check timestamp was stamped by the reader.
    assert!(
        last_frame_ms.load(Ordering::Relaxed) > 0,
        "the reader should stamp the last-frame timestamp"
    );
}

/// Failure path: a read error mid-stream reopens the "port" and collection
/// resumes — the second frame still arrives.
#[tokio::test]
async fn read_error_reopens_and_collection_resumes() {
    // First "port" delivers frame 1, then errors. The reopen callback hands
    // back a fresh reader with frame 2 on its first call, and fails after
    // that (so the reader parks instead of collecting forever).
    let reopens = Arc::new(AtomicUsize::new(0));
    let reopens2 = reopens.clone();
    let reopen = move || {
        if reopens2.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(FakeReader::new(frame_two()))
        } else {
            Err(std::io::Error::other("port gone"))
        }
    };
    let (store, shutdown, _last_frame_ms, reader_thread, worker) =
        start_pipeline(FakeReader::new(frame_one()), reopen);

    wait_for_frames(&store, 2).await;
    shutdown.store(true, Ordering::SeqCst);
    reader_thread.join().unwrap().unwrap();
    worker.await.unwrap();

    let stored = store.stored.lock().unwrap();
    assert_eq!(stored.len(), 2, "collection should resume after the reopen");
    assert_eq!(
        stored[0].power_receiving,
        Reading::Measurement(Measurement {
            value: 0.229,
            unit: "kW".to_string()
        })
    );
    assert_eq!(
        stored[1].power_receiving,
        Reading::Measurement(Measurement {
            value: 0.500,
            unit: "kW".to_string()
        })
    );
}

/// Failure path: a malformed frame is counted as a parse error and skipped,
/// but the valid frames behind it still reach the store.
#[tokio::test]
async fn malformed_frame_is_counted_and_skipped() {
    let parse_errors_before = serial::PARSE_ERRORS.load(Ordering::Relaxed);
    let mut lines = malformed_frame();
    lines.extend(frame_one());
    let (store, shutdown, _last_frame_ms, reader_thread, worker) =
        start_pipeline(FakeReader::new(lines), failing_reopen());

    wait_for_frames(&store, 1).await;
    shutdown.store(true, Ordering::SeqCst);
    reader_thread.join().unwrap().unwrap();
    worker.await.unwrap();

    let stored = store.stored.lock().unwrap();
    assert_eq!(stored.len(), 1, "only the valid frame should be stored");
    assert_eq!(
        stored[0].power_receiving,
        Reading::Measurement(Measurement {
            value: 0.229,
            unit: "kW".to_string()
        })
    );
    // The parse-error counter rose, so the rate of data loss is visible.
    // Delta-based because the counter is process-global and tests run in
    // parallel.
    assert!(
        serial::PARSE_ERRORS.load(Ordering::Relaxed) > parse_errors_before,
        "the malformed frame should have incremented PARSE_ERRORS"
    );
}

/// Degradation path (plan phase 3, item 4): a frame missing only optional
/// records (here the gas record) still reaches the store, with the missing
/// readings degraded to `None` and counted in MISSING_RECORDS — one
/// disappearing record must not take the electricity data with it.
#[tokio::test]
async fn frame_missing_optional_records_still_reaches_store() {
    let missing_before = MISSING_RECORDS.load(Ordering::Relaxed);
    let mut lines = frame_one();
    lines.retain(|line| !line.starts_with("0-1:24.2.1"));
    let (store, shutdown, _last_frame_ms, reader_thread, worker) =
        start_pipeline(FakeReader::new(lines), failing_reopen());

    wait_for_frames(&store, 1).await;
    shutdown.store(true, Ordering::SeqCst);
    reader_thread.join().unwrap().unwrap();
    worker.await.unwrap();

    let stored = store.stored.lock().unwrap();
    assert_eq!(stored.len(), 1, "the partial frame should be stored");
    // The required records survive intact.
    assert_eq!(
        stored[0].power_receiving,
        Reading::Measurement(Measurement {
            value: 0.229,
            unit: "kW".to_string()
        })
    );
    // The missing gas record (and its timestamp) degrade to None.
    assert!(stored[0].gas_reading.is_none());
    assert!(stored[0].gas_timestamp.is_none());
    // The missing-record counter rose. Delta-based because the counter is
    // process-global and tests run in parallel.
    assert!(
        MISSING_RECORDS.load(Ordering::Relaxed) > missing_before,
        "the missing gas record should have incremented MISSING_RECORDS"
    );
}

/// Health endpoint (plan phase 3, item 10): the endpoint answers 200
/// while the last frame is fresh and 503 once it goes stale, so a
/// watchdog can just probe the status code. Binds an ephemeral port and
/// probes with reqwest, as the plan suggests.
#[tokio::test]
async fn health_endpoint_reports_fresh_then_stale() {
    // A fresh stamp (process-now): the endpoint must answer 200.
    let last_frame_ms = Arc::new(AtomicU64::new(heartbeat::now_ms()));
    // Port 0: the OS picks a free ephemeral port, so the test never
    // collides with a real deployment on 8080.
    let addr = health::spawn(
        "127.0.0.1:0",
        health::DEFAULT_MAX_AGE_SECS,
        last_frame_ms.clone(),
    )
    .await
    .expect("the health endpoint should bind an ephemeral port");

    let resp = reqwest::get(format!("http://{}/health", addr))
        .await
        .expect("the health probe should reach the endpoint");
    assert_eq!(resp.status(), 200, "a fresh last frame should be healthy");
    let body = resp.text().await.unwrap();
    // The body reports the freshness, store state, and counters a
    // watchdog needs. Values are not asserted: the counters are
    // process-global and the other tests in this file run in parallel.
    for key in [
        "last_frame_age_secs",
        "influxdb_ok",
        "frames_received",
        "frames_skipped",
        "store_errors",
        "parse_errors",
    ] {
        assert!(
            body.contains(key),
            "the body should report {}: {}",
            key,
            body
        );
    }

    // Now stale: roll the stamp back past the 15s threshold — the
    // endpoint must answer 503.
    last_frame_ms.store(
        heartbeat::now_ms().saturating_sub(60_000),
        Ordering::Relaxed,
    );
    let resp = reqwest::get(format!("http://{}/health", addr))
        .await
        .expect("the health probe should reach the endpoint");
    assert_eq!(resp.status(), 503, "a stale last frame should be unhealthy");
}
