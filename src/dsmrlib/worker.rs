use super::parser::UsageData;
use super::points::usage_to_points;
use influx_db_client::Precision;
use std::error::Error;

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
pub async fn run<S: Storage>(
    receiver: &std::sync::mpsc::Receiver<UsageData>,
    store: &S,
) -> Result<(), Box<dyn Error>> {
    // Loop until the reader thread disconnects the channel.
    while let Ok(data) = receiver.recv() {
        store.store(&data).await?;
    }
    // Reached when the reader thread disconnects the channel.
    Ok(())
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
        self.client
            .write_points(
                usage_to_points(data).unwrap(),
                Some(Precision::Seconds),
                None,
            )
            .await?;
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

    /// A UsageData fixture with one measurement and a timestamp.
    fn sample_usage_data() -> UsageData {
        UsageData {
            electricity_timestamp: Reading::Timestamp(Timestamp {
                timestamp: chrono::FixedOffset::east_opt(3600).unwrap().with_ymd_and_hms(2020, 12, 21, 1, 8, 33).unwrap(),
            }),
            power_receiving: Reading::Measurement(Measurement { value: 0.229, unit: "kW".to_string() }),
            power_returning: Reading::Measurement(Measurement { value: 0.0, unit: "kW".to_string() }),
            electricity_returned_reading_low_tariff: Reading::Measurement(Measurement { value: 0.0, unit: "kWh".to_string() }),
            electricity_returned_reading_normal_tariff: Reading::Measurement(Measurement { value: 0.0, unit: "kWh".to_string() }),
            electricity_reading_low_tariff: Reading::Measurement(Measurement { value: 2134.177, unit: "kWh".to_string() }),
            electricity_reading_normal_tariff: Reading::Measurement(Measurement { value: 3448.211, unit: "kWh".to_string() }),
            gas_reading: Reading::Measurement(Measurement { value: 3799.479, unit: "m3".to_string() }),
            gas_timestamp: Reading::Timestamp(Timestamp {
                timestamp: chrono::FixedOffset::east_opt(3600).unwrap().with_ymd_and_hms(2010, 12, 21, 1, 5, 11).unwrap(),
            }),
            voltage: Reading::Measurement(Measurement { value: 236.7, unit: "V".to_string() }),
            current: Reading::Measurement(Measurement { value: 1.0, unit: "A".to_string() }),
        }
    }

    #[tokio::test]
    async fn mock_store_records_data() {
        let mock = MockStore { stored: Mutex::new(Vec::new()) };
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
        let mock = MockStore { stored: Mutex::new(Vec::new()) };
        run(&receiver, &mock).await.unwrap();
        let stored = mock.stored.lock().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0], data);
    }
}