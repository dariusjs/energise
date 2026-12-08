//! The dsmrlib library: reads Dutch P1 smart meter frames from a serial port
//! and writes them to a storage system (currently InfluxDB).

pub mod dsmrlib;
pub mod influx_wrapper;

pub use env_logger::init;
extern crate env_logger;