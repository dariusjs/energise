use chrono::DateTime;
use chrono::FixedOffset;
use chrono::NaiveDateTime;
use chrono::TimeZone;
use log::error;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::ErrorKind;

/// A reading from the meter: either a measurement or a timestamp.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub enum Reading {
    Measurement(Measurement),
    Timestamp(Timestamp),
}

/// A measurement with a value and its unit, e.g. `2.781*kW`.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct Measurement {
    pub value: f64,
    pub unit: String,
}

/// A timestamp with a fixed offset for the time zone (CET/CEST).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct Timestamp {
    pub timestamp: DateTime<FixedOffset>,
}

/// All the readings from one P1 frame that we care about.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct UsageData {
    #[serde(rename(deserialize = "0-0:1.0.0"))]
    pub electricity_timestamp: Reading,
    #[serde(rename(deserialize = "1-0:1.7.0"))]
    pub power_receiving: Reading,
    #[serde(rename(deserialize = "1-0:2.7.0"))]
    pub power_returning: Reading,
    #[serde(rename(deserialize = "1-0:2.8.1"))]
    pub electricity_returned_reading_low_tariff: Reading,
    #[serde(rename(deserialize = "1-0:2.8.2"))]
    pub electricity_returned_reading_normal_tariff: Reading,
    #[serde(rename(deserialize = "1-0:1.8.1"))]
    pub electricity_reading_low_tariff: Reading,
    #[serde(rename(deserialize = "1-0:1.8.2"))]
    pub electricity_reading_normal_tariff: Reading,
    #[serde(rename(deserialize = "0-1:24.2.1"))]
    pub gas_reading: Reading,
    #[serde(rename(deserialize = "gas_timestamp"))]
    pub gas_timestamp: Reading,
    #[serde(rename(deserialize = "1-0:32.7.0"))]
    pub voltage: Reading,
    #[serde(rename(deserialize = "1-0:31.7.0"))]
    pub current: Reading,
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
pub fn deserialise_p1_message(message: &[String]) -> Result<UsageData, serde_json::Error> {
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

    // Build the JSON text from the hash and deserialise it into UsageData.
    let json = serde_json::to_string(&hash)?;
    serde_json::from_str(&json)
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
            electricity_returned_reading_low_tariff: Reading::Measurement(Measurement {
                value: 0.0,
                unit: "kWh".to_string(),
            }),
            electricity_returned_reading_normal_tariff: Reading::Measurement(Measurement {
                value: 0.0,
                unit: "kWh".to_string(),
            }),
            electricity_reading_low_tariff: Reading::Measurement(Measurement {
                value: 2134.177,
                unit: "kWh".to_string(),
            }),
            electricity_reading_normal_tariff: Reading::Measurement(Measurement {
                value: 3448.211,
                unit: "kWh".to_string(),
            }),
            gas_reading: Reading::Measurement(Measurement {
                value: 3799.479,
                unit: "m3".to_string(),
            }),
            gas_timestamp: Reading::Timestamp(Timestamp {
                timestamp: FixedOffset::east_opt(3600)
                    .unwrap()
                    .with_ymd_and_hms(2010, 12, 21, 1, 5, 11)
                    .unwrap(),
            }),
            voltage: Reading::Measurement(Measurement {
                value: 236.7,
                unit: "V".to_string(),
            }),
            current: Reading::Measurement(Measurement {
                value: 1.0,
                unit: "A".to_string(),
            }),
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
        // Deserialisation fails because power_receiving is missing.
        assert!(result.is_err());
    }

    #[test]
    fn test_empty_frame_fails_deserialisation() {
        // An empty frame has no readings at all, so deserialisation fails.
        let message: [String; 0] = [];
        assert!(deserialise_p1_message(&message).is_err());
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
            Reading::Measurement(Measurement {
                value: 236.7,
                unit: "V".to_string()
            })
        );
        assert_eq!(
            result.gas_reading,
            Reading::Measurement(Measurement {
                value: 3799.479,
                unit: "m3".to_string()
            })
        );
    }
}
