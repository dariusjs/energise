//! Minimal HTTP health endpoint (plan phase 3, item 10).
//!
//! The heartbeat *file* only proves the reader thread is running — it
//! stays fresh even when the process is alive-but-useless (e.g. stuck
//! retrying InfluxDB at boot, or a meter that never enumerates). This
//! endpoint lets a watchdog tell "alive" from "actually collecting and
//! storing": it reports the age of the last received frame, the last
//! known InfluxDB write state, and the loss counters, and answers
//! HTTP 200 only while the last frame is younger than a threshold
//! (`HEALTH_MAX_AGE_SECS`), 503 otherwise — so a watchdog can just probe
//! the status code.
//!
//! Deliberately dependency-free, per the plan: a raw
//! `tokio::net::TcpListener` instead of a web framework, and a
//! hand-rolled HTTP/1.1 response with a `format!`-built JSON body —
//! every value is a number or boolean, so no serialiser is needed.
//! The heartbeat file stays as-is for existing deployments; the two
//! mechanisms are independent.

use crate::dsmrlib::serial::PARSE_ERRORS;
use crate::dsmrlib::worker::{FRAMES_RECEIVED, FRAMES_SKIPPED, INFLUXDB_OK, STORE_ERRORS};
use crate::heartbeat::now_ms;
use log::error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Default bind address for `HEALTH_ADDR`. Loopback only: the endpoint
/// reports liveness and counters, not secrets, but a collector on a Pi
/// should not be reachable from the LAN unless the operator asks for it.
pub const DEFAULT_ADDR: &str = "127.0.0.1:8080";

/// Default freshness threshold for `HEALTH_MAX_AGE_SECS`: the last frame
/// must be younger than this for the endpoint to answer 200. The meter
/// sends a frame every second, so 15s tolerates a burst of missed frames
/// without flapping.
pub const DEFAULT_MAX_AGE_SECS: u64 = 15;

/// A request larger than this (without a header terminator) is given up
/// on; health probes send a few dozen bytes.
const MAX_REQUEST_BYTES: usize = 4096;

/// The header terminator that ends an HTTP/1.x request.
const HEADER_TERMINATOR: &[u8] = b"\r\n\r\n";

/// Bind `addr` and serve `GET /health` until the process exits, answering
/// 200 while the last frame is younger than `max_age_secs` and 503
/// otherwise. Returns the bound address — an ephemeral port (tests bind
/// port 0) is reported this way. A bind failure is the caller's to
/// handle: collection must not depend on the health endpoint.
pub async fn spawn(
    addr: &str,
    max_age_secs: u64,
    last_frame_ms: Arc<AtomicU64>,
) -> Result<SocketAddr, std::io::Error> {
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((socket, _peer)) => {
                    let last_frame_ms = last_frame_ms.clone();
                    tokio::spawn(handle(socket, max_age_secs, last_frame_ms));
                }
                Err(e) => {
                    // A failed accept is not fatal: log it and keep
                    // serving the next connection.
                    error!("Health endpoint accept failed: {}", e);
                }
            }
        }
    });
    Ok(local_addr)
}

/// Read one request from `socket` and answer it, then close. Only
/// `GET /health` is served; everything else gets a 404.
async fn handle(mut socket: TcpStream, max_age_secs: u64, last_frame_ms: Arc<AtomicU64>) {
    // Read until the header terminator (or the size cap) so a partial
    // request is never answered. A health probe's GET fits in one read,
    // so the loop almost always runs once.
    let mut request = Vec::new();
    let mut buf = [0u8; 512];
    loop {
        match socket.read(&mut buf).await {
            Ok(0) => return, // The client closed without a request.
            Ok(n) => {
                request.extend_from_slice(&buf[..n]);
                if request.windows(4).any(|w| w == HEADER_TERMINATOR)
                    || request.len() >= MAX_REQUEST_BYTES
                {
                    break;
                }
            }
            Err(_) => return,
        }
    }
    let request_line = String::from_utf8_lossy(&request)
        .lines()
        .next()
        .unwrap_or("")
        .to_string();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    if method != "GET" || path != "/health" {
        respond(&mut socket, "404 Not Found", "{}").await;
        return;
    }
    // Age of the last received frame in whole seconds. `saturating_sub`
    // guards against the stamp being ahead of the clock (e.g. after a
    // clock correction), which would otherwise underflow.
    let age_secs = now_ms().saturating_sub(last_frame_ms.load(Ordering::Relaxed)) / 1000;
    let body = format!(
        "{{\"last_frame_age_secs\":{},\"influxdb_ok\":{},\"frames_received\":{},\"frames_skipped\":{},\"store_errors\":{},\"parse_errors\":{}}}",
        age_secs,
        INFLUXDB_OK.load(Ordering::Relaxed),
        FRAMES_RECEIVED.load(Ordering::Relaxed),
        FRAMES_SKIPPED.load(Ordering::Relaxed),
        STORE_ERRORS.load(Ordering::Relaxed),
        PARSE_ERRORS.load(Ordering::Relaxed),
    );
    // 200 while fresh, 503 once stale — the status code is the watchdog's
    // contract (plan phase 3, item 10). `influxdb_ok` is informational:
    // the status stays age-based, and a store stuck long enough to matter
    // eventually stalls the reader through back-pressure, going stale
    // anyway.
    let status = if age_secs < max_age_secs {
        "200 OK"
    } else {
        "503 Service Unavailable"
    };
    respond(&mut socket, status, &body).await;
}

/// Write one HTTP/1.1 response with a JSON body and close the connection.
async fn respond(socket: &mut TcpStream, status: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        status,
        body.len(),
        body
    );
    let _ = socket.write_all(response.as_bytes()).await;
    let _ = socket.shutdown().await;
}
