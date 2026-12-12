use super::should_log_repeated_error;
use chrono::DateTime;
use chrono::FixedOffset;
use chrono::NaiveDateTime;
use chrono::TimeZone;
use log::{error, warn};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering};

/// A reading from the meter: either a measurement or a timestamp.
#[derive(Debug, Clone, PartialEq)]
pub enum Reading {
    Measurement(Measurement),
    Timestamp(Timestamp),
}

/// A measurement with a value and its unit, e.g. `2.781*kW`.
#[derive(Debug, Clone, PartialEq)]
pub struct Measurement {
    pub value: f64,
    pub unit: String,
}

/// A timestamp with a fixed offset for the time zone (CET/CEST).
#[derive(Debug, Clone, PartialEq)]
pub struct Timestamp {
    pub timestamp: DateTime<FixedOffset>,
}

/// All the readings from one P1 frame that we care about.
///
/// Required/optional policy (plan phase 3, item 4): the electricity
/// timestamp and both power readings are **required** — a frame missing
/// any of them fails to deserialise (`DeserialiseError`) and is dropped
/// as a parse error. Every other record is **optional**: a missing one
/// degrades to `None` (counted in `MISSING_RECORDS`) and the frame is
/// still stored, so one disappearing record can no longer take all the
/// electricity data with it.
#[derive(Debug, Clone, PartialEq)]
pub struct UsageData {
    /// Electricity timestamp (0-0:1.0.0) — required; timestamps every
    /// electricity point.
    pub electricity_timestamp: Reading,
    /// Power receiving (1-0:1.7.0) — required.
    pub power_receiving: Reading,
    /// Power returning (1-0:2.7.0) — required.
    pub power_returning: Reading,
    /// Electricity returned, low tariff (1-0:2.8.1) — optional.
    pub electricity_returned_reading_low_tariff: Option<Reading>,
    /// Electricity returned, normal tariff (1-0:2.8.2) — optional.
    pub electricity_returned_reading_normal_tariff: Option<Reading>,
    /// Electricity reading, low tariff (1-0:1.8.1) — optional.
    pub electricity_reading_low_tariff: Option<Reading>,
    /// Electricity reading, normal tariff (1-0:1.8.2) — optional.
    pub electricity_reading_normal_tariff: Option<Reading>,
    /// Gas reading (0-1:24.2.1) — optional.
    pub gas_reading: Option<Reading>,
    /// Gas timestamp (from the 0-1:24.2.1 record) — optional.
    pub gas_timestamp: Option<Reading>,
    /// Voltage (1-0:32.7.0) — optional.
    pub voltage: Option<Reading>,
    /// Current (1-0:31.7.0) — optional.
    pub current: Option<Reading>,
}

/// Counts optional P1 records missing from frames that still deserialise
/// (plan phase 3, item 4): the gas record and its timestamp, the tariff
/// readings, voltage, and current. A record that stops appearing degrades
/// those readings to `None` instead of discarding the whole frame, so this
/// counter makes the partial data loss visible: rate-limited `warn!` lines
/// while running, summarised when the reader thread exits.
pub static MISSING_RECORDS: AtomicU64 = AtomicU64::new(0);

/// Why a frame could not be deserialised: a **required** record (the
/// electricity timestamp or a power reading) was missing or malformed.
/// Optional records degrade to `None` instead (see `MISSING_RECORDS`), so
/// this only fires when the frame lacks the core electricity data.
#[derive(Debug, Clone, PartialEq)]
pub struct DeserialiseError(pub &'static str);

impl std::fmt::Display for DeserialiseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "required record {} missing or malformed", self.0)
    }
}

impl std::error::Error for DeserialiseError {}

/// Note one missing optional record: increment `MISSING_RECORDS` and log
/// at the shared rate limit (first `ERROR_LOG_FIRST` in full, then every
/// `ERROR_LOG_EVERY`th), each noting the running total. Only the record
/// name is logged — frames carry device identifiers (plan item 11), so
/// the log must never include frame content.
fn note_missing_record(name: &str) {
    let total = MISSING_RECORDS.fetch_add(1, Ordering::Relaxed) + 1;
    if should_log_repeated_error(total) {
        warn!(
            "Optional record {} missing from frame ({} missing optional records so far)",
            name, total
        );
    }
}

/// Pull an optional record from the parsed hash, noting it in
/// `MISSING_RECORDS` (counter + rate-limited log) when absent.
fn optional_record(hash: &mut HashMap<&str, Reading>, name: &'static str) -> Option<Reading> {
    if let Some(reading) = hash.remove(name) {
        return Some(reading);
    }
    note_missing_record(name);
    None
}

/// Parse a P1 timestamp: `YYMMDDHHMMSS` plus a `S`/`W` time-zone suffix.
/// `S` means summer time (CEST, +2h); `W` means winter time (CET, +1h).
pub fn parse_date(date: &str) -> Result<DateTime<FixedOffset>, ErrorKind> {
    // An empty timestamp has no time-zone suffix; return InvalidData.
    if date.is_empty() {
        error!("Timestamp {} is empty", date);
        return Err(ErrorKind::InvalidData);
    }
    // Split off the trailing time-zone character ('S' summer, 'W' winter).
    let zone = date.chars().last().expect("checked non-empty");
    let secs = match zone {
        'S' => 2 * 3600,
        'W' => 3600,
        _ => {
            error!("Timestamp {} has an invalid time-zone suffix", date);
            return Err(ErrorKind::InvalidData);
        }
    };
    let date = &date[..date.len() - 1];
    let offset = FixedOffset::east_opt(secs).expect("FixedOffset::east out of bounds");

    // DST ambiguity (plan phase 3, item 5) — do not "fix" the `.single()`
    // below into `.earliest()`/`.latest()` or a panic. The meter's `S`/`W`
    // suffix already says which offset it stamped the timestamp with
    // (summer CEST +2h, winter CET +1h), so the local time is interpreted
    // against a *fixed* offset, never against a DST-observing time zone.
    // With a fixed offset the local→instant mapping is one-to-one: no local
    // time is ambiguous or nonexistent — including during the autumn
    // fall-back hour, when a DST-observing zone would see 02:00–03:00
    // twice — so `.single()` resolves to exactly one instant for every
    // timestamp this function accepts. And if this ever moved to a real
    // DST-observing zone, `.single()` would remain the right call: it
    // refuses ambiguous and nonexistent local times with `None` (→
    // InvalidInput, logged and skipped) instead of silently guessing one
    // of the two instants.
    match NaiveDateTime::parse_from_str(date, "%y%m%d%H%M%S") {
        Ok(naive_date) => match offset.from_local_datetime(&naive_date).single() {
            Some(datetime) => Ok(datetime),
            None => Err(ErrorKind::InvalidInput),
        },
        Err(e) => {
            error!("Error in date parsing: {}", e);
            Err(ErrorKind::InvalidData)
        }
    }
}

/// Deserialise the lines of a P1 frame into UsageData.
/// Every line is "name(value)". Timestamps carry a `S`/`W` suffix;
/// measurements are `value*unit`, e.g. `00.229*kW`.
/// The gas record is the exception: it carries a timestamp and a reading
/// in the same line, e.g. `(101221010511W)(03799.479*m3)`.
///
/// Builds `UsageData` directly from the parsed records — no serde
/// round-trip. Required records (electricity timestamp, power readings)
/// must be present or the frame is a `DeserialiseError`; optional records
/// degrade to `None` and are counted in `MISSING_RECORDS`.
pub fn deserialise_p1_message(message: &[String]) -> Result<UsageData, DeserialiseError> {
    let mut hash: HashMap<&str, Reading> = HashMap::new();

    for line in message.iter() {
        // Split the line into the record name and the value inside the brackets.
        let Some((name, value)) = line.split_once('(') else {
            continue;
        };
        let value = value.strip_suffix(')').unwrap_or(value);

        match name {
            // The record name is the serde key for the electricity timestamp.
            "0-0:1.0.0" => match parse_date(value) {
                Ok(t) => {
                    hash.insert(name, Reading::Timestamp(Timestamp { timestamp: t }));
                }
                Err(e) => error!("Failed to parse: {}", e),
            },
            // The gas record carries a timestamp and a reading.
            "0-1:24.2.1" => match value.split_once(")(") {
                Some((ts, reading)) => {
                    match parse_date(ts) {
                        Ok(t) => {
                            hash.insert(
                                "gas_timestamp",
                                Reading::Timestamp(Timestamp { timestamp: t }),
                            );
                        }
                        Err(e) => error!("{}", e),
                    }
                    match reading.split_once('*') {
                        Some((v, unit)) => match v.parse::<f64>() {
                            Ok(value) => {
                                hash.insert(
                                    "0-1:24.2.1",
                                    Reading::Measurement(Measurement {
                                        value,
                                        unit: unit.to_string(),
                                    }),
                                );
                            }
                            Err(e) => error!("{}", e),
                        },
                        None => error!("No unit in gas reading: {}", reading),
                    }
                }
                None => error!("Unexpected gas record format: {}", line),
            },
            // The other records we read are plain "value*unit" measurements.
            "1-0:1.7.0" | "1-0:2.7.0" | "1-0:2.8.1" | "1-0:2.8.2" | "1-0:1.8.1" | "1-0:1.8.2"
            | "1-0:32.7.0" | "1-0:31.7.0" => match value.split_once('*') {
                Some((v, unit)) => match v.parse::<f64>() {
                    Ok(value) => {
                        hash.insert(
                            name,
                            Reading::Measurement(Measurement {
                                value,
                                unit: unit.to_string(),
                            }),
                        );
                    }
                    Err(e) => error!("{}", e),
                },
                None => error!("No unit in reading {}: {}", name, value),
            },
            // Other records (device ids, error counters) are ignored.
            _ => {}
        }
    }

    // Required records first (field order matters): a frame missing one
    // is dropped before the optional records matter, so their absence is
    // not counted for a discarded frame.
    Ok(UsageData {
        electricity_timestamp: hash
            .remove("0-0:1.0.0")
            .ok_or(DeserialiseError("0-0:1.0.0"))?,
        power_receiving: hash
            .remove("1-0:1.7.0")
            .ok_or(DeserialiseError("1-0:1.7.0"))?,
        power_returning: hash
            .remove("1-0:2.7.0")
            .ok_or(DeserialiseError("1-0:2.7.0"))?,
        electricity_returned_reading_low_tariff: optional_record(&mut hash, "1-0:2.8.1"),
        electricity_returned_reading_normal_tariff: optional_record(&mut hash, "1-0:2.8.2"),
        electricity_reading_low_tariff: optional_record(&mut hash, "1-0:1.8.1"),
        electricity_reading_normal_tariff: optional_record(&mut hash, "1-0:1.8.2"),
        gas_reading: optional_record(&mut hash, "0-1:24.2.1"),
        gas_timestamp: optional_record(&mut hash, "gas_timestamp"),
        voltage: optional_record(&mut hash, "1-0:32.7.0"),
        current: optional_record(&mut hash, "1-0:31.7.0"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A full P1 frame with winter-time timestamps and typical units.
    fn sample_frame() -> [String; 25] {
        [
            "/ISK5\\TEST-METER-0001".to_string(),
            "".to_string(),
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
            "0-0:96.7.21(00012)".to_string(),
            "0-0:96.7.9(00002)".to_string(),
            "1-0:99.97.0()".to_string(),
            "1-0:32.32.0(00012)".to_string(),
            "1-0:32.36.0(00001)".to_string(),
            "0-0:96.13.0()".to_string(),
            "1-0:32.7.0(236.7*V)".to_string(),
            "1-0:31.7.0(001*A)".to_string(),
            "1-0:21.7.0(00.220*kW)".to_string(),
            "1-0:22.7.0(00.000*kW)".to_string(),
            "0-1:24.1.0(003)".to_string(),
            "0-1:96.1.0(123456)".to_string(),
            "0-1:24.2.1(101221010511W)(03799.479*m3)".to_string(),
        ]
    }

    #[test]
    fn test_winter_frame() {
        let result = deserialise_p1_message(&sample_frame());
        let expected = UsageData {
            electricity_timestamp: Reading::Timestamp(Timestamp {
                timestamp: FixedOffset::east_opt(3600)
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
                timestamp: FixedOffset::east_opt(3600)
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
        };
        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn test_summer_timestamp_is_two_hours_east() {
        // `S` means summer time (CEST), so the offset is +2h.
        let offset = parse_date("201221010833S").unwrap();
        // The parsed datetime carries the +2h summer (CEST) offset.
        // The parsed datetime is 2020-12-21 01:08:33 with a +2h (CEST) offset.
        assert_eq!(offset.to_string(), "2020-12-21 01:08:33 +02:00");
    }

    #[test]
    fn test_fall_back_hour_is_unambiguous_with_the_suffix() {
        // 2010-10-31 02:30 local is the ambiguous autumn fall-back hour in
        // a DST-observing zone (EU: last Sunday of October) — but the DSMR
        // suffix pins the offset, so the same wall-clock time resolves to
        // two distinct instants (an hour apart), one per suffix, and
        // `.single()` accepts both (plan phase 3, item 5).
        assert_eq!(
            parse_date("101031023000W").unwrap().to_string(),
            "2010-10-31 02:30:00 +01:00"
        );
        assert_eq!(
            parse_date("101031023000S").unwrap().to_string(),
            "2010-10-31 02:30:00 +02:00"
        );
    }

    #[test]
    fn test_missing_time_zone_suffix_is_invalid() {
        // A timestamp without a `S`/`W` suffix returns InvalidData instead of panicking.
        assert_eq!(parse_date("201221010833"), Err(ErrorKind::InvalidData));
        assert_eq!(parse_date(""), Err(ErrorKind::InvalidData));
    }

    #[test]
    fn test_missing_unit_in_measurement_is_logged() {
        // A measurement without a `*` is ignored; the record is simply absent.
        let message: [String; 2] = [
            "0-0:1.0.0(201221010833W)".to_string(),
            "1-0:1.7.0(00.229)".to_string(),
        ];
        let result = deserialise_p1_message(&message);
        // Deserialisation fails: power_receiving is required and missing.
        assert_eq!(result, Err(DeserialiseError("1-0:1.7.0")));
    }

    #[test]
    fn test_empty_frame_fails_deserialisation() {
        // An empty frame has no readings at all, so deserialisation fails
        // on the first required record.
        let message: [String; 0] = [];
        assert_eq!(
            deserialise_p1_message(&message),
            Err(DeserialiseError("0-0:1.0.0"))
        );
    }

    #[test]
    fn test_missing_optional_records_degrade_to_none() {
        // Plan phase 3, item 4: a frame with only the required records
        // still deserialises; every optional record is `None` and counted
        // in MISSING_RECORDS instead of dropping the whole frame.
        let message: [String; 3] = [
            "0-0:1.0.0(201221010833W)".to_string(),
            "1-0:1.7.0(00.229*kW)".to_string(),
            "1-0:2.7.0(00.000*kW)".to_string(),
        ];
        let before = MISSING_RECORDS.load(Ordering::Relaxed);
        let result = deserialise_p1_message(&message).unwrap();
        // The required records survive intact.
        assert!(matches!(
            result.electricity_timestamp,
            Reading::Timestamp(_)
        ));
        assert_eq!(
            result.power_receiving,
            Reading::Measurement(Measurement {
                value: 0.229,
                unit: "kW".to_string()
            })
        );
        // All eight optional records are None (this test is the only one
        // that increments the counter, so the delta is exact).
        assert!(result.electricity_returned_reading_low_tariff.is_none());
        assert!(result.electricity_returned_reading_normal_tariff.is_none());
        assert!(result.electricity_reading_low_tariff.is_none());
        assert!(result.electricity_reading_normal_tariff.is_none());
        assert!(result.gas_reading.is_none());
        assert!(result.gas_timestamp.is_none());
        assert!(result.voltage.is_none());
        assert!(result.current.is_none());
        assert_eq!(MISSING_RECORDS.load(Ordering::Relaxed) - before, 8);
    }

    #[test]
    fn test_missing_required_record_fails() {
        // Power without the timestamp: the required records are checked
        // before the optional ones, so the frame fails with the missing
        // required record and no optional records are counted for it.
        let message: [String; 2] = [
            "1-0:1.7.0(00.229*kW)".to_string(),
            "1-0:2.7.0(00.000*kW)".to_string(),
        ];
        assert_eq!(
            deserialise_p1_message(&message),
            Err(DeserialiseError("0-0:1.0.0"))
        );
    }

    #[test]
    fn test_unread_records_are_ignored() {
        // Device ids and error counters (96.x.1, 99.97.0, ...) are ignored,
        // but every reading we deserialise must be present.
        let message: [String; 11] = [
            "0-0:1.0.0(201221010833W)".to_string(),
            "0-0:96.1.1(123456)".to_string(),
            "1-0:1.7.0(00.229*kW)".to_string(),
            "1-0:2.7.0(00.000*kW)".to_string(),
            "1-0:1.8.1(002134.177*kWh)".to_string(),
            "1-0:1.8.2(003448.211*kWh)".to_string(),
            "1-0:2.8.1(000000.000*kWh)".to_string(),
            "1-0:2.8.2(000000.000*kWh)".to_string(),
            "1-0:32.7.0(236.7*V)".to_string(),
            "1-0:31.7.0(001*A)".to_string(),
            "0-1:24.2.1(101221010511W)(03799.479*m3)".to_string(),
        ];
        let result = deserialise_p1_message(&message).unwrap();
        assert_eq!(
            result.electricity_timestamp,
            Reading::Timestamp(Timestamp {
                timestamp: FixedOffset::east_opt(3600)
                    .unwrap()
                    .with_ymd_and_hms(2020, 12, 21, 1, 8, 33)
                    .unwrap(),
            })
        );
        assert_eq!(
            result.power_receiving,
            Reading::Measurement(Measurement {
                value: 0.229,
                unit: "kW".to_string()
            })
        );
        assert_eq!(
            result.voltage,
            Some(Reading::Measurement(Measurement {
                value: 236.7,
                unit: "V".to_string()
            }))
        );
        assert_eq!(
            result.gas_reading,
            Some(Reading::Measurement(Measurement {
                value: 3799.479,
                unit: "m3".to_string()
            }))
        );
    }
}
