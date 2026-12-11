use super::parser::{Reading, UsageData};
#[cfg(test)]
use influx_db_client::Value;
use influx_db_client::{Point, Points, points};
use std::io::ErrorKind;

/// Turn one frame's readings into InfluxDB points.
/// Every reading becomes a "dsmr" point tagged with its energy type,
/// reading name, and unit, plus a "value" field with the measured value.
pub fn usage_to_points(data: &UsageData) -> Result<Points<'_>, ErrorKind> {
    let electricity_reading_low_tariff = create_point(
        "dsmr",
        "electricity",
        "low_tariff",
        &data.electricity_reading_low_tariff,
        &data.electricity_timestamp,
    );
    let electricity_reading_normal_tariff = create_point(
        "dsmr",
        "electricity",
        "normal_tariff",
        &data.electricity_reading_normal_tariff,
        &data.electricity_timestamp,
    );
    let electricity_returned_reading_low_tariff = create_point(
        "dsmr",
        "electricity",
        "returned_reading_low_tariff",
        &data.electricity_returned_reading_low_tariff,
        &data.electricity_timestamp,
    );
    let electricity_returned_reading_normal_tariff = create_point(
        "dsmr",
        "electricity",
        "returned_reading_normal_tariff",
        &data.electricity_returned_reading_normal_tariff,
        &data.electricity_timestamp,
    );
    let power_receiving = create_point(
        "dsmr",
        "electricity",
        "receiving",
        &data.power_receiving,
        &data.electricity_timestamp,
    );
    let power_returning = create_point(
        "dsmr",
        "electricity",
        "returning",
        &data.power_returning,
        &data.electricity_timestamp,
    );
    let gas_reading = create_point(
        "dsmr",
        "gas",
        "receiving",
        &data.gas_reading,
        &data.gas_timestamp,
    );
    let voltage = create_point(
        "dsmr",
        "electricity",
        "voltage",
        &data.voltage,
        &data.electricity_timestamp,
    );
    let current = create_point(
        "dsmr",
        "electricity",
        "current",
        &data.current,
        &data.electricity_timestamp,
    );
    let points = points!(
        electricity_reading_low_tariff,
        electricity_reading_normal_tariff,
        electricity_returned_reading_low_tariff,
        electricity_returned_reading_normal_tariff,
        power_receiving,
        power_returning,
        gas_reading,
        voltage,
        current
    );
    Ok(points)
}

/// Build one InfluxDB point from a reading: measurement "dsmr", tags for
/// the energy type, reading name, and unit, and a "value" field with the
/// measurement. The timestamp argument carries the real `DateTime<FixedOffset>`,
/// stored as the point's timestamp in nanoseconds.
pub fn create_point<'a>(
    name: &'a str,
    energy_type: &'a str,
    reading: &'a str,
    value: &'a Reading,
    timestamp: &Reading,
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
    if let Reading::Timestamp(t) = timestamp {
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
            &timestamp_reading,
        );
        // Extract the real DateTime<FixedOffset> out of the reading.
        let dt = match &timestamp_reading {
            Reading::Timestamp(t) => t.timestamp,
            _ => unreachable!("fixture always uses a Timestamp reading"),
        };
        assert_eq!(point.timestamp, Some(dt.timestamp_nanos_opt().unwrap()));
    }
}
