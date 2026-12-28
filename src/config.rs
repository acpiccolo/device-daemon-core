use crate::{
    duration::deserialize_duration,
    output::{OutputFormat, OutputMode},
};
use anyhow::{bail, Context, Result};
use serde::{de::DeserializeOwned, Deserialize};
use std::{net::SocketAddr, path::Path, time::Duration};

pub use crate::daemon::validate_poll_interval;

pub const MODBUS_ADDRESS_MIN: u8 = 1;
pub const MODBUS_ADDRESS_MAX: u8 = 247;
pub const MODBUS_BROADCAST_ADDRESS: u8 = 0;

/// Load and parse a YAML configuration file with consistent error messages.
pub fn load_yaml_config<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<T> {
    let path = path.as_ref();
    log::info!("Loading configuration from {}", path.display());
    let contents = std::fs::read_to_string(path)
        .with_context(|| format!("Cannot read configuration file {}", path.display()))?;
    yaml_serde::from_str(&contents)
        .with_context(|| format!("Cannot parse configuration file {}", path.display()))
}

/// Poll interval settings shared by device daemons.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DaemonConfig {
    #[serde(deserialize_with = "deserialize_duration")]
    pub poll_interval: Duration,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(5),
        }
    }
}

/// Daemon output destination and encoding settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OutputConfig {
    pub mode: OutputMode,
    pub format: OutputFormat,
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            mode: OutputMode::Console,
            format: OutputFormat::Json,
        }
    }
}

/// Modbus TCP endpoint settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TcpConfig {
    pub address: String,
    pub slave: u8,
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self {
            address: "127.0.0.1:502".to_owned(),
            slave: 1,
        }
    }
}

/// Configured transport selection.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMode {
    #[default]
    Serial,
    Tcp,
}

/// Fully resolved transport settings before conversion to protocol types.
#[derive(Debug, Clone)]
pub enum ResolvedConnection<Slave, BaudRate, Framing = ()> {
    Tcp {
        address: SocketAddr,
        slave: Slave,
    },
    Serial {
        device: String,
        baud_rate: BaudRate,
        address: Slave,
        framing: Framing,
    },
}

impl<Slave, BaudRate, Framing> ResolvedConnection<Slave, BaudRate, Framing> {
    pub fn baud_rate(&self) -> Option<&BaudRate> {
        match self {
            Self::Tcp { .. } => None,
            Self::Serial { baud_rate, .. } => Some(baud_rate),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SerialDefaults<'a> {
    pub device: &'a str,
    pub baud_rate: u16,
    pub address: u8,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ConnectionOverrides<'a> {
    pub tcp_address: Option<&'a str>,
    pub tcp_slave: Option<u8>,
    pub serial_device: Option<&'a str>,
    pub serial_baud_rate: Option<u16>,
    pub serial_address: Option<u8>,
}

impl<'a> ConnectionOverrides<'a> {
    pub fn from_tcp(address: Option<&'a str>, slave: Option<u8>) -> Self {
        Self {
            tcp_address: address,
            tcp_slave: slave,
            ..Self::default()
        }
    }

    pub fn from_serial(
        device: Option<&'a str>,
        baud_rate: Option<u16>,
        address: Option<u8>,
    ) -> Self {
        Self {
            serial_device: device,
            serial_baud_rate: baud_rate,
            serial_address: address,
            ..Self::default()
        }
    }
}

/// Resolve CLI overrides against configured connection defaults.
pub fn resolve_connection<Slave, BaudRate, Framing>(
    mode: ConnectionMode,
    tcp: &TcpConfig,
    serial: SerialDefaults<'_>,
    overrides: ConnectionOverrides<'_>,
    framing: Framing,
    convert_slave: impl Fn(u8) -> Result<Slave>,
    convert_baud_rate: impl Fn(u16) -> Result<BaudRate>,
) -> Result<ResolvedConnection<Slave, BaudRate, Framing>> {
    match mode {
        ConnectionMode::Tcp => Ok(ResolvedConnection::Tcp {
            address: parse_tcp_address(overrides.tcp_address.unwrap_or(&tcp.address))?,
            slave: convert_slave(overrides.tcp_slave.unwrap_or(tcp.slave))?,
        }),
        ConnectionMode::Serial => Ok(ResolvedConnection::Serial {
            device: overrides.serial_device.unwrap_or(serial.device).to_owned(),
            baud_rate: convert_baud_rate(overrides.serial_baud_rate.unwrap_or(serial.baud_rate))?,
            address: convert_slave(overrides.serial_address.unwrap_or(serial.address))?,
            framing,
        }),
    }
}

pub fn parse_tcp_address(address: &str) -> Result<SocketAddr> {
    address
        .parse()
        .with_context(|| format!("Cannot parse TCP address '{address}'"))
}

pub fn validate_address_range(value: u8, min: u8, max: u8, field: &str) -> Result<()> {
    if (min..=max).contains(&value) {
        Ok(())
    } else {
        bail!("{field} must be in range {min}..={max}, got {value}")
    }
}

pub fn validate_modbus_address(value: u8, allow_broadcast: bool, field: &str) -> Result<()> {
    if validate_address_range(value, MODBUS_ADDRESS_MIN, MODBUS_ADDRESS_MAX, field).is_ok()
        || (allow_broadcast && value == MODBUS_BROADCAST_ADDRESS)
    {
        Ok(())
    } else if allow_broadcast {
        bail!(
            "{field} must be in range 0..={}, got {value}",
            MODBUS_ADDRESS_MAX
        )
    } else {
        bail!(
            "{field} must be in range {}..={}, got {value}",
            MODBUS_ADDRESS_MIN,
            MODBUS_ADDRESS_MAX
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_modbus_addresses_with_optional_broadcast() {
        assert!(validate_modbus_address(1, false, "address").is_ok());
        assert!(validate_modbus_address(247, false, "address").is_ok());
        assert!(validate_modbus_address(0, false, "address").is_err());
        assert!(validate_modbus_address(0, true, "address").is_ok());
        assert!(validate_modbus_address(248, true, "address").is_err());
    }

    #[test]
    fn resolves_tcp_and_serial_overrides() {
        let tcp = TcpConfig::default();
        let tcp_resolved: ResolvedConnection<u8, u16, ()> = resolve_connection(
            ConnectionMode::Tcp,
            &tcp,
            SerialDefaults {
                device: "/dev/ttyUSB0",
                baud_rate: 9600,
                address: 1,
            },
            ConnectionOverrides::from_tcp(Some("192.0.2.1:502"), Some(4)),
            (),
            Ok,
            Ok,
        )
        .unwrap();
        assert!(matches!(
            tcp_resolved,
            ResolvedConnection::Tcp { address, slave: 4 }
                if address == "192.0.2.1:502".parse().unwrap()
        ));

        let serial_resolved: ResolvedConnection<u8, u16, ()> = resolve_connection(
            ConnectionMode::Serial,
            &tcp,
            SerialDefaults {
                device: "/dev/ttyUSB0",
                baud_rate: 9600,
                address: 1,
            },
            ConnectionOverrides::from_serial(Some("/dev/ttyUSB1"), Some(19_200), Some(3)),
            (),
            Ok,
            Ok,
        )
        .unwrap();
        assert!(matches!(
            serial_resolved,
            ResolvedConnection::Serial { device, baud_rate: 19_200, address: 3, .. }
                if device == "/dev/ttyUSB1"
        ));
    }
}
