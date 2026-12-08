use super::parser::UsageData;
use log::info;
use serialport::SerialPort;
use std::io::BufRead;
use std::io::BufReader;
use std::io::ErrorKind;
use std::sync::mpsc::Sender;
use std::thread;
use std::time::Duration;

const BAUD_RATE: u32 = 115_200;
const TIMEOUT: u64 = 1000;

/// Open the serial device with the settings P1 meters expect.
pub fn open_port(device: &str) -> Result<Box<dyn SerialPort>, std::io::Error> {
    let port = serialport::new(device, BAUD_RATE).timeout(Duration::from_millis(TIMEOUT)).open()?;
    info!("Receiving data on {} at {} baud", device, BAUD_RATE);
    Ok(port)
}

/// Collect the lines of one P1 frame: from the device header line ('/')
/// up to (but not including) the checksum line ('!').
///
/// Generic over any reader, so tests can feed fake lines without a
/// real serial port. A read error ends the loop: the thread unwinds
/// and disconnects the channel, which stops the writer.
pub fn collect_frame<B>(
    reader: B,
) -> Result<Vec<String>, std::io::Error>
where
    B: Iterator<Item = Result<String, std::io::Error>>,
{
    // Collect lines until the '/' header, then until the '!' checksum.
    // Read errors propagate here instead of panicking.
    let mut frame = Vec::new();
    let mut collecting = false;
    for line in reader {
        let line = line?;
        // Start collecting at the '/' header line.
        if line.starts_with('/') {
            collecting = true;
        }
        // Stop at the '!' checksum line (exclusive).
        if line.starts_with('!') {
            break;
        }
        if collecting {
            frame.push(line);
        }
    }
    Ok(frame)
}

/// The reader thread: keeps collecting frames from the serial port and
/// sends each deserialised record to the writer.
///
/// The thread parks itself before every send, so it only wakes once
/// the writer has finished with the previous frame.
pub fn get_meter_data<B>(
    mut reader: B,
    sender: Sender<UsageData>,
) -> Result<(), std::io::Error>
where
    B: Iterator<Item = Result<String, std::io::Error>>,
{
    info!("Reading meter data");
    loop {
        let message = collect_frame(&mut reader)?;
        let record = match super::parser::deserialise_p1_message(&message) {
            Ok(r) => r,
            Err(e) => {
                log::error!("Failure to deserialise p1 message: {}", e);
                continue;
            }
        };
        // Wait until the writer has finished with the previous frame, then send.
        thread::park();
        sender.send(record).map_err(|_| ErrorKind::BrokenPipe)?;
    }
    // Only reachable when the reader thread disconnects the channel.
    #[allow(unreachable_code)]
    Ok(())
}

/// Build a std::io::Lines iterator over a BufReader on a serial port.
pub fn lines_reader(
    port: BufReader<Box<dyn SerialPort>>,
) -> std::io::Lines<BufReader<Box<dyn SerialPort>>> {
    port.lines()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fake reader: a Vec of Result<String> lines, wrapped like the
    /// iterator a real BufReader produces.
    fn fake_lines(lines: Vec<Result<String, std::io::Error>>) -> FakeReader {
        FakeReader { lines }
    }

    struct FakeReader {
        lines: Vec<Result<String, std::io::Error>>,
    }

    impl Iterator for FakeReader {
        type Item = Result<String, std::io::Error>;

        fn next(&mut self) -> Option<Self::Item> {
            if self.lines.is_empty() {
                None
            } else {
                Some(self.lines.remove(0))
            }
        }
    }

    #[test]
    fn test_collect_frame_skips_to_header() {
        // Lines before the '/' header are skipped.
        let reader = fake_lines(vec![
            Ok("before-header".to_string()),
            Ok("/ISK5\\TEST-METER-0001".to_string()),
            Ok("0-0:1.0.0(201221010833W)".to_string()),
            Ok("!checksum".to_string()),
        ]);
        let frame = collect_frame(reader).unwrap();
        assert_eq!(frame.len(), 2);
        assert_eq!(frame[0], "/ISK5\\TEST-METER-0001");
        assert_eq!(frame[1], "0-0:1.0.0(201221010833W)");
    }

    #[test]
    fn test_collect_frame_stops_at_checksum() {
        // The frame ends at (but excludes) the '!' checksum line.
        let reader = fake_lines(vec![
            Ok("/ISK5\\TEST-METER-0001".to_string()),
            Ok("1-0:1.7.0(00.229*kW)".to_string()),
            Ok("!1154".to_string()),
            Ok("/ISK5\\TEST-METER-0001".to_string()), // next frame header, not taken
        ]);
        let frame = collect_frame(reader).unwrap();
        assert_eq!(frame.len(), 2);
        assert_eq!(frame[1], "1-0:1.7.0(00.229*kW)");
    }

    #[test]
    fn test_collect_frame_empty_when_no_header() {
        // No '/' header line means no frame is collected.
        let reader = fake_lines(vec![
            Ok("no-header".to_string()),
            Ok("no-header-2".to_string()),
        ]);
        let frame = collect_frame(reader).unwrap();
        assert!(frame.is_empty());
    }

    #[test]
    fn test_read_error_stops_collection() {
        // skip_while/take_while unwrap each line, so a read error
        // panics and stops the thread. The frame before the error
        // is collected (header line only).
        let reader = fake_lines(vec![
            Ok("/ISK5\\TEST-METER-0001".to_string()),
            Err(std::io::Error::other("read failed")),
        ]);
        // skip_while/take_while stop at the first Err, so the frame
        // collection ends with a read error (error propagates, no panic).
        let result = collect_frame(reader);
        assert!(result.is_err());
    }
}