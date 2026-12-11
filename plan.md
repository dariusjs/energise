# Plan: reduce the probability of silent failures

The `energise` binary is shipped to a Raspberry Pi and sometimes fails silently
or stops collecting data. This plan reduces that probability by adding an
integration test that throws mocked serial data at the program and asserts
valid InfluxDB data, and adding supervision on the Pi.

## Completed (2026-12-11)

All work through Phase 2 (pipeline hardening and integration test) is complete
and documented in [docs/changelog-energise-0.4.1.md](docs/changelog-energise-0.4.1.md):
bounded channel, frame-loss counters, graceful shutdown, heartbeat file, parser
error tracking, and end-to-end integration tests. See the changelog for details.
