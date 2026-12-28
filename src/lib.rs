//! Shared async daemon and MQTT building blocks for device-control programs.
//!
//! The crate owns polling, reconnection, graceful shutdown, MQTT availability,
//! and common state serialization. Device-specific transport, measurements,
//! and command parsing remain in the application.

pub mod config;
pub mod daemon;
pub mod duration;
#[cfg(feature = "logging")]
pub mod logging;
#[cfg(feature = "modbus")]
pub mod modbus;
pub mod mqtt;
pub mod output;
pub mod prompt;
#[cfg(feature = "serial-scan")]
pub mod scan;
pub mod serial;
#[cfg(feature = "service")]
pub mod service;
#[cfg(feature = "service-cli")]
pub mod service_cli;
pub mod tcp_scan;

pub use daemon::{
    run, run_with_shutdown, validate_poll_interval, CommandEffect, DaemonConfig, Device,
    ExponentialBackoff, HardwareStatus, Output, MAX_POLL_INTERVAL,
};
pub use mqtt::TelemetryEnvelope;
pub use mqtt::{MqttClient, MqttConfig, MqttControlMessage, MqttOutput};
pub use output::{ConsoleOutput, EitherOutput, OutputFormat, OutputMode};
pub use serial::{
    effective_serial_delay, minimum_modbus_ascii_delay, minimum_modbus_rtu_delay, minimum_serial_delay,
    SerialFraming,
};
