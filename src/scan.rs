//! Protocol-neutral orchestration for serial device discovery.
//!
//! The caller supplies only configurations supported by its device and owns
//! the protocol-specific connect/probe implementation. This module never
//! assumes a broadcast address or that a failed probe means "not found".

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use std::{collections::HashSet, fmt::Display, io::Write, time::Duration};
use tokio::{sync::watch, task::JoinHandle, time};

pub use crate::prompt::confirm_yes_no;

/// Create a shutdown receiver that is set when Ctrl-C is received.
pub fn ctrl_c_shutdown() -> (watch::Receiver<bool>, JoinHandle<()>) {
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        if let Err(error) = tokio::signal::ctrl_c().await {
            log::warn!("Failed to listen for Ctrl-C during address scan: {error}");
        }
        let _ = shutdown_sender.send(true);
    });
    (shutdown_receiver, signal_task)
}

/// Stop the Ctrl-C listener after the scan has finished.
pub async fn stop_signal_task(signal_task: JoinHandle<()>) {
    signal_task.abort();
    let _ = signal_task.await;
}

/// Serial parameters for one explicitly supported device configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SerialSettings {
    pub baud_rate: u32,
    pub data_bits: u8,
    pub parity: Parity,
    pub stop_bits: u8,
    pub flow_control: FlowControl,
}

impl SerialSettings {
    pub const fn new(baud_rate: u32, parity: Parity, stop_bits: u8) -> Self {
        Self {
            baud_rate,
            data_bits: 8,
            parity,
            stop_bits,
            flow_control: FlowControl::None,
        }
    }

    pub const fn label(self) -> &'static str {
        match (self.parity, self.stop_bits) {
            (Parity::Even, 1) => "8E1",
            (Parity::None, 1) => "8N1",
            (Parity::Odd, 1) => "8O1",
            (Parity::None, 2) => "8N2",
            _ => "unsupported serial settings",
        }
    }

    pub fn tokio_parity(self) -> tokio_serial::Parity {
        match self.parity {
            Parity::None => tokio_serial::Parity::None,
            Parity::Even => tokio_serial::Parity::Even,
            Parity::Odd => tokio_serial::Parity::Odd,
        }
    }

    pub fn tokio_stop_bits(self) -> tokio_serial::StopBits {
        if self.stop_bits == 1 {
            tokio_serial::StopBits::One
        } else {
            tokio_serial::StopBits::Two
        }
    }

    pub fn tokio_builder(self, device: &str) -> tokio_serial::SerialPortBuilder {
        let flow_control = match self.flow_control {
            FlowControl::None => tokio_serial::FlowControl::None,
            FlowControl::Software => tokio_serial::FlowControl::Software,
            FlowControl::Hardware => tokio_serial::FlowControl::Hardware,
        };
        tokio_serial::new(device, self.baud_rate)
            .data_bits(if self.data_bits == 7 {
                tokio_serial::DataBits::Seven
            } else {
                tokio_serial::DataBits::Eight
            })
            .parity(self.tokio_parity())
            .stop_bits(self.tokio_stop_bits())
            .flow_control(flow_control)
    }
}

/// Serial parity mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Parity {
    None,
    Even,
    Odd,
}

/// Serial flow-control mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FlowControl {
    None,
    Software,
    Hardware,
}

/// Print and flush a scan progress message without a trailing newline.
pub fn print_probe_progress(message: impl Display) -> Result<()> {
    print!("{message}");
    std::io::stdout()
        .flush()
        .context("Failed to flush scan progress")
}

/// Print the standard unsuccessful probe result.
pub fn print_no_response() {
    println!("no response.");
}

/// Open a serial port for a scan configuration.
///
/// Returns `Ok(None)` when the adapter rejects the requested baud/framing as
/// unsupported; other I/O failures are returned as errors.
pub async fn open_serial_port(
    device: &str,
    settings: SerialSettings,
) -> Result<Option<tokio_serial::SerialStream>> {
    let builder = settings.tokio_builder(device);
    let device = device.to_owned();
    let serial = tokio::task::spawn_blocking(move || tokio_serial::SerialStream::open(&builder))
        .await
        .context("Failed while opening serial scan device")?;
    match serial {
        Ok(serial) => Ok(Some(serial)),
        Err(error)
            if matches!(
                error.kind(),
                tokio_serial::ErrorKind::InvalidInput
                    | tokio_serial::ErrorKind::Io(
                        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::Unsupported
                    )
            ) =>
        {
            log::debug!(
                "Serial adapter does not support {} baud settings: {error}",
                settings.baud_rate
            );
            Ok(None)
        }
        Err(error) => {
            Err(error).with_context(|| format!("Cannot open serial scan device {device}"))
        }
    }
}

/// Address candidates, in the order to probe for each serial configuration.
///
/// The broadcast address is optional and is never inferred from the protocol.
/// Applications should only include it when the device protocol defines a
/// useful, safe response to probing that address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressPlan {
    pub default: Option<u8>,
    pub broadcast: Option<u8>,
    pub addresses: Vec<u8>,
}

impl AddressPlan {
    /// Build an address plan from an inclusive range, excluding listed values.
    pub fn from_range(
        min: u8,
        max: u8,
        default: Option<u8>,
        broadcast: Option<u8>,
        exclude: &[u8],
    ) -> Self {
        Self {
            default,
            broadcast,
            addresses: (min..=max)
                .filter(|address| !exclude.contains(address))
                .collect(),
        }
    }

    fn ordered_unique(&self) -> Vec<u8> {
        let mut seen = HashSet::new();
        self.default
            .into_iter()
            .chain(self.broadcast)
            .chain(self.addresses.iter().copied())
            .filter(|address| seen.insert(*address))
            .collect()
    }

    fn validate(&self) -> Result<()> {
        if self.default.is_none() && self.broadcast.is_none() && self.addresses.is_empty() {
            bail!("Serial scan address plan must contain at least one address");
        }
        Ok(())
    }
}

/// Device-specific scan limits and the exact supported candidate set.
#[derive(Debug, Clone)]
pub struct ScanProfile {
    pub default_serial: SerialSettings,
    /// Valid settings only; unsupported baud/parity combinations are excluded.
    pub supported_serial: Vec<SerialSettings>,
    pub addresses: AddressPlan,
    pub operation_timeout: Duration,
    pub delay_between_probes: Duration,
    pub stop_after_first_match: bool,
}

impl ScanProfile {
    pub fn validate(&self) -> Result<()> {
        if self.operation_timeout.is_zero() {
            bail!("Serial scan operation timeout must be greater than zero");
        }
        if self.default_serial.baud_rate == 0 {
            bail!("Default serial scan baud rate must be greater than zero");
        }
        if self
            .supported_serial
            .iter()
            .any(|settings| settings.baud_rate == 0)
        {
            bail!("Supported serial scan baud rates must be greater than zero");
        }
        self.addresses.validate()
    }

    fn ordered_serial_settings(&self) -> Vec<SerialSettings> {
        let mut seen = HashSet::new();
        std::iter::once(self.default_serial)
            .chain(self.supported_serial.iter().copied())
            .filter(|settings| seen.insert(*settings))
            .collect()
    }
}

/// Result of applying serial parameters to the underlying adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigureResult {
    Ready,
    Unsupported,
}

/// One confirmed device found during a scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanMatch<T> {
    pub serial: SerialSettings,
    pub address: u8,
    pub details: T,
}

/// Summary returned after scanning all candidates or finding the configured
/// first match. A cancelled scan returns the matches collected so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanReport<T> {
    pub matches: Vec<ScanMatch<T>>,
    pub configurations_tested: usize,
    pub probes_attempted: usize,
    pub cancelled: bool,
}

/// Device-specific serial connection and protocol probe.
#[async_trait]
pub trait SerialProbe: Send {
    type Match: Send;

    /// Configure/open the serial transport for one supported setting.
    ///
    /// Return `Unsupported` when this adapter/OS cannot apply the setting.
    /// Unexpected I/O errors should be returned as errors and abort scanning.
    async fn configure(&mut self, settings: SerialSettings) -> Result<ConfigureResult>;

    /// Check whether a device responds at an address.
    ///
    /// Return `Ok(None)` for an expected no-response or protocol mismatch.
    /// Return an error for failures that should abort the scan. Device
    /// adapters decide which protocol errors are ordinary misses.
    async fn probe(&mut self, address: u8) -> Result<Option<Self::Match>>;
}

/// Scan serial settings and addresses sequentially in profile order.
///
/// The default serial settings are always tried first. For each configuration,
/// address order is default, optional broadcast, then the explicit address
/// list, with duplicates removed. Every configure/probe call is bounded by the
/// profile timeout. A `true` shutdown watch value stops scanning promptly.
pub async fn scan<P: SerialProbe>(
    profile: &ScanProfile,
    probe: &mut P,
    mut shutdown: watch::Receiver<bool>,
) -> Result<ScanReport<P::Match>> {
    profile.validate()?;
    let mut report = ScanReport {
        matches: Vec::new(),
        configurations_tested: 0,
        probes_attempted: 0,
        cancelled: false,
    };
    let addresses = profile.addresses.ordered_unique();

    for settings in profile.ordered_serial_settings() {
        if *shutdown.borrow() {
            report.cancelled = true;
            break;
        }

        let configure_result = tokio::select! {
            result = time::timeout(profile.operation_timeout, probe.configure(settings)) => {
                result.context("Timed out configuring serial scan settings")??
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    report.cancelled = true;
                    break;
                }
                continue;
            }
        };
        if configure_result == ConfigureResult::Unsupported {
            continue;
        }
        report.configurations_tested += 1;

        for &address in &addresses {
            if *shutdown.borrow() {
                report.cancelled = true;
                break;
            }
            if report.probes_attempted > 0 && !profile.delay_between_probes.is_zero() {
                tokio::select! {
                    _ = time::sleep(profile.delay_between_probes) => {}
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            report.cancelled = true;
                            break;
                        }
                    }
                }
            }
            if report.cancelled {
                break;
            }

            report.probes_attempted += 1;
            let result = tokio::select! {
                result = time::timeout(profile.operation_timeout, probe.probe(address)) => {
                    result.context("Timed out probing serial scan address")??
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        report.cancelled = true;
                        break;
                    }
                    continue;
                }
            };
            if let Some(details) = result {
                report.matches.push(ScanMatch {
                    serial: settings,
                    address,
                    details,
                });
                if profile.stop_after_first_match {
                    return Ok(report);
                }
            }
        }
        if report.cancelled {
            break;
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    fn settings(baud_rate: u32, parity: Parity) -> SerialSettings {
        SerialSettings {
            baud_rate,
            data_bits: 8,
            parity,
            stop_bits: 1,
            flow_control: FlowControl::None,
        }
    }

    fn profile() -> ScanProfile {
        ScanProfile {
            default_serial: settings(9_600, Parity::None),
            supported_serial: vec![
                settings(9_600, Parity::None),
                settings(19_200, Parity::Even),
            ],
            addresses: AddressPlan {
                default: Some(1),
                broadcast: Some(0),
                addresses: vec![1, 2, 3],
            },
            operation_timeout: Duration::from_secs(1),
            delay_between_probes: Duration::ZERO,
            stop_after_first_match: false,
        }
    }

    #[derive(Default)]
    struct FakeProbe {
        configured: Vec<SerialSettings>,
        addresses: Vec<u8>,
        hits: VecDeque<(u32, u8, &'static str)>,
    }

    #[async_trait]
    impl SerialProbe for FakeProbe {
        type Match = &'static str;

        async fn configure(&mut self, settings: SerialSettings) -> Result<ConfigureResult> {
            self.configured.push(settings);
            Ok(ConfigureResult::Ready)
        }

        async fn probe(&mut self, address: u8) -> Result<Option<Self::Match>> {
            self.addresses.push(address);
            let Some((baud_rate, hit_address, details)) = self.hits.front().copied() else {
                return Ok(None);
            };
            if baud_rate == 9_600 && hit_address == address {
                self.hits.pop_front();
                Ok(Some(details))
            } else {
                Ok(None)
            }
        }
    }

    #[tokio::test]
    async fn scans_default_settings_then_deduplicated_addresses() {
        let mut probe = FakeProbe::default();
        let (_shutdown_sender, shutdown) = watch::channel(false);
        let mut profile = profile();
        profile.supported_serial.truncate(1);

        let report = scan(&profile, &mut probe, shutdown).await.unwrap();

        assert_eq!(probe.configured, vec![settings(9_600, Parity::None)]);
        assert_eq!(probe.addresses, vec![1, 0, 2, 3]);
        assert_eq!(report.probes_attempted, 4);
    }

    #[tokio::test]
    async fn supports_optional_broadcast_and_explicit_valid_settings() {
        let mut probe = FakeProbe {
            hits: VecDeque::from([(9_600, 0, "found")]),
            ..FakeProbe::default()
        };
        let (_shutdown_sender, shutdown) = watch::channel(false);
        let mut profile = profile();
        profile.stop_after_first_match = true;

        let report = scan(&profile, &mut probe, shutdown).await.unwrap();

        assert_eq!(report.matches.len(), 1);
        assert_eq!(report.matches[0].address, 0);
        assert_eq!(report.matches[0].details, "found");
        assert_eq!(probe.addresses, vec![1, 0]);
    }

    #[tokio::test]
    async fn skips_unsupported_configurations() {
        struct UnsupportedProbe(Arc<Mutex<Vec<SerialSettings>>>);

        #[async_trait]
        impl SerialProbe for UnsupportedProbe {
            type Match = ();

            async fn configure(&mut self, settings: SerialSettings) -> Result<ConfigureResult> {
                self.0.lock().unwrap().push(settings);
                Ok(ConfigureResult::Unsupported)
            }

            async fn probe(&mut self, _address: u8) -> Result<Option<Self::Match>> {
                panic!("unsupported configuration must not be probed");
            }
        }

        let attempted = Arc::new(Mutex::new(Vec::new()));
        let mut probe = UnsupportedProbe(attempted.clone());
        let (_shutdown_sender, shutdown) = watch::channel(false);
        let report = scan(&profile(), &mut probe, shutdown).await.unwrap();

        assert_eq!(report.configurations_tested, 0);
        assert_eq!(attempted.lock().unwrap().len(), 2);
    }

    #[test]
    fn validates_profiles_and_rejects_empty_address_sets() {
        let mut profile = profile();
        profile.operation_timeout = Duration::ZERO;
        assert!(profile.validate().is_err());
        profile.operation_timeout = Duration::from_secs(1);
        profile.addresses = AddressPlan {
            default: None,
            broadcast: None,
            addresses: Vec::new(),
        };
        assert!(profile.validate().is_err());
    }
}
