use super::parser::{Reading, UsageData};
#[cfg(test)]
use influx_db_client::Value;
use influx_db_client::{Point, Points};
use std::io::ErrorKind;

/// Turn one frame's readings into InfluxDB points.
/// Every reading becomes a "dsmr" point tagged with its energy type,
/// reading name, and unit, plus a "value" field with the measured value.
///
/// Optional records that are missing (plan phase 3, item 4) simply
/// contribute no point — fabricating a zero would store data the meter
/// never sent. The required readings (timestamp, power) are always
/// present, so every frame still yields points.
pub fn usage_to_points(data: &UsageData) -> Result<Points<'_>, ErrorKind> {
    // Points are collected in a fixed order: tariff readings, power, gas,
    // voltage, current.
    let mut point_list: Vec<Point<'_>> = Vec::new();
    let timestamp = Some(&data.electricity_timestamp);
    if let Some(reading) = &data.electricity_reading_low_tariff {
        point_list.push(create_point(
            "dsmr",
            "electricity",
            "low_tariff",
            reading,
            timestamp,
        ));
    }
    if let Some(reading) = &data.electricity_reading_normal_tariff {
        point_list.push(create_point(
            "dsmr",
            "electricity",
            "normal_tariff",
            reading,
            timestamp,
        ));
    }
    if let Some(reading) = &data.electricity_returned_reading_low_tariff {
        point_list.push(create_point(
            "dsmr",
            "electricity",
            "returned_reading_low_tariff",
            reading,
            timestamp,
        ));
    }
    if let Some(reading) = &data.electricity_returned_reading_normal_tariff {
        point_list.push(create_point(
            "dsmr",
            "electricity",
            "returned_reading_normal_tariff",
            reading,
            timestamp,
        ));
    }
    point_list.push(create_point(
        "dsmr",
        "electricity",
        "receiving",
        &data.power_receiving,
        timestamp,
    ));
    point_list.push(create_point(
        "dsmr",
        "electricity",
        "returning",
        &data.power_returning,
        timestamp,
    ));
    // The gas point is emitted only when the gas reading is present; its
    // own timestamp is optional even then — a partial gas record degrades
    // to a point without an explicit timestamp rather than failing.
    if let Some(gas) = &data.gas_reading {
        point_list.push(create_point(
            "dsmr",
            "gas",
            "receiving",
            gas,
            data.gas_timestamp.as_ref(),
        ));
    }
    if let Some(reading) = &data.voltage {
        point_list.push(create_point(
            "dsmr",
            "electricity",
            "voltage",
            reading,
            timestamp,
        ));
    }
    if let Some(reading) = &data.current {
        point_list.push(create_point(
            "dsmr",
            "electricity",
            "current",
            reading,
            timestamp,
        ));
    }
    Ok(Points { point: point_list })
}

/// Build one InfluxDB point from a reading: measurement "dsmr", tags for
/// the energy type, reading name, and unit, and a "value" field with the
/// measurement. The timestamp argument carries the real
/// `DateTime<FixedOffset>` for the point (stored as the point's timestamp
/// in nanoseconds), or `None` when the reading's own timestamp is missing
/// (e.g. a partial gas record) — the point then keeps no explicit
/// timestamp and InfluxDB uses the write time.
pub fn create_point<'a>(
    name: &'a str,
    energy_type: &'a str,
    reading: &'a str,
    value: &'a Reading,
    timestamp: Option<&Reading>,
) -> Point<'a> {
    let mut point = Point::new(name)
        .add_tag("energy_type", energy_type.to_string())
        .add_tag("reading", reading.to_string())
        .add_field(
            "value",
            match value {
                Reading::Measurement(value) => value.value,
                _ => 0.0,
            },
        )
        .add_tag(
            "unit",
            match value {
                Reading::Measurement(value) => value.unit.to_string(),
                _ => "Nothing".to_string(),
            },
        );
    // Attach the timestamp from the timestamp argument in nanoseconds.
    if let Some(Reading::Timestamp(t)) = timestamp {
        point = point.add_timestamp(t.timestamp.timestamp_nanos_opt().unwrap_or(0));
    }
    point
}

#[cfg(test)]
mod tests {
    use super::super::parser::{Measurement, Timestamp};
    use super::*;
    use chrono::FixedOffset;
    use chrono::TimeZone;

    /// A UsageData fixture built from the winter P1 frame values.
    fn sample_usage_data() -> UsageData {
        UsageData {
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
        }
    }

    #[test]
    fn test_usage_to_points_fields() {
        // The resulting Points has 9 points: 8 electricity + 1 gas.
        let data = sample_usage_data();
        let points = usage_to_points(&data).unwrap();
        assert_eq!(points.point.len(), 9);
        // Every point's measurement is "dsmr".
        let measurements: Vec<String> =
            points.point.iter().map(|p| p.measurement.clone()).collect();
        assert_eq!(measurements.len(), 9);
        for m in &measurements {
            assert_eq!(m, "dsmr");
        }
        // The low-tariff electricity point carries 2134.177 as its value field.
        let low_tariff = &points.point[0];
        assert_eq!(
            low_tariff.fields.get("value"),
            Some(&Value::Float(2134.177)),
        );
        assert_eq!(
            low_tariff.tags.get("energy_type"),
            Some(&Value::String("electricity".into())),
        );
        assert_eq!(
            low_tariff.tags.get("reading"),
            Some(&Value::String("low_tariff".into())),
        );
        assert_eq!(
            low_tariff.tags.get("unit"),
            Some(&Value::String("kWh".into())),
        );
        // The gas point carries 3799.479 and the "gas" energy type.
        let gas = &points.point[6];
        assert_eq!(gas.fields.get("value"), Some(&Value::Float(3799.479)),);
        assert_eq!(
            gas.tags.get("energy_type"),
            Some(&Value::String("gas".into())),
        );
        assert_eq!(
            gas.tags.get("reading"),
            Some(&Value::String("receiving".into())),
        );
        assert_eq!(gas.tags.get("unit"), Some(&Value::String("m3".into())),);
    }

    #[test]
    fn test_timestamp_reading_carries_the_real_timestamp() {
        // A Timestamp reading passes its real DateTime<FixedOffset> into the
        // point's timestamp field, in nanoseconds.
        let timestamp_reading = Reading::Timestamp(Timestamp {
            timestamp: FixedOffset::east_opt(3600)
                .unwrap()
                .with_ymd_and_hms(2020, 12, 21, 1, 8, 33)
                .unwrap(),
        });
        let point = create_point(
            "dsmr",
            "electricity",
            "timestamp",
            &timestamp_reading,
            Some(&timestamp_reading),
        );
        // Extract the real DateTime<FixedOffset> out of the reading.
        let dt = match &timestamp_reading {
            Reading::Timestamp(t) => t.timestamp,
            _ => unreachable!("fixture always uses a Timestamp reading"),
        };
        assert_eq!(point.timestamp, Some(dt.timestamp_nanos_opt().unwrap()));
    }

    #[test]
    fn test_usage_to_points_skips_missing_optional_records() {
        // Plan phase 3, item 4: with gas, voltage, and current missing,
        // the frame still converts — no point for the missing readings
        // (no fabricated zeros), while the required power points and the
        // tariff readings remain.
        let mut data = sample_usage_data();
        data.gas_reading = None;
        data.gas_timestamp = None;
        data.voltage = None;
        data.current = None;
        let points = usage_to_points(&data).unwrap();
        // 9 points minus gas, voltage, and current.
        assert_eq!(points.point.len(), 6);
        let has_gas = points
            .point
            .iter()
            .any(|p| p.tags.get("energy_type") == Some(&Value::String("gas".into())));
        assert!(!has_gas, "no gas point when the gas record is missing");
        // The required power-receiving point is still there.
        let has_receiving = points.point.iter().any(|p| {
            p.tags.get("energy_type") == Some(&Value::String("electricity".into()))
                && p.tags.get("reading") == Some(&Value::String("receiving".into()))
        });
        assert!(has_receiving, "the required power point should remain");
    }
}
