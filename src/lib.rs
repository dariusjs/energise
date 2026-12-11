//! The dsmrlib library: reads Dutch P1 smart meter frames from a serial port
//! and writes them to a storage system (currently InfluxDB).

pub mod dsmrlib;
pub mod heartbeat;
pub mod influx_wrapper;
