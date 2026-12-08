mod dsmrlib;
mod influx_wrapper;
use log::{error, info};

#[tokio::main]
async fn main() {
    env_logger::init();
    let influxdb_client = influx_wrapper::InfluxDbClient {
        ..Default::default()
    };
    let influx_db = influxdb_client.setup_database().await;
    let serial_device: String = "/dev/ttyUSB0".to_string();

    match influx_db {
        Ok(client) => {
            info!("influx_db: {:?}", client);
            let dsmr_client = dsmrlib::DsmrClient {
                serial_device,
                influx_db: client.clone(),
            };
            // The worker loop stores frames; errors from the serial port
            // or InfluxDB are logged here.
            let store = dsmrlib::worker::InfluxDbStore::new(client);
            match dsmr_client.stream(&store).await {
                Ok(_) => {}
                Err(e) => error!("Streaming stopped: {}", e),
            }
        }
        Err(e) => error!("{}", e),
    }
}