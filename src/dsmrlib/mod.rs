mod parser;
mod points;
mod serial;
pub mod worker;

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
    /// spawn the reader thread (serial::get_meter_data, which parks
    /// before each send), then run worker::run over the channel with
    /// the InfluxDbStore. Serial-port errors propagate to main.rs.
    pub async fn stream(self, store: &worker::InfluxDbStore) -> Result<(), Box<dyn std::error::Error>> {
        let (sender, receiver) = std::sync::mpsc::channel();
        // Opening errors propagate to main.rs.
        let port = serial::open_port(&self.serial_device)?;
        // Wrap it so std::io::Lines can read it.
        let reader = std::io::BufReader::new(port);
        let lines = serial::lines_reader(reader);
        std::thread::spawn(|| serial::get_meter_data(lines, sender));
        worker::run(&receiver, store).await
    }
}

// Point-building lives in src/dsmrlib/points.rs.
// Parser tests live in src/dsmrlib/parser.rs.
// Serial tests live in src/dsmrlib/serial.rs.
