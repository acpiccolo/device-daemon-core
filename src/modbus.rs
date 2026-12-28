use crate::scan::{self, SerialSettings};
use anyhow::{Context, Result};
use std::{
    future::Future,
    io,
    net::SocketAddr,
    time::Duration,
};
use tokio_modbus::{
    client::{rtu, tcp, Client, Context as ModbusContext},
    prelude::SlaveContext,
    Slave,
};

/// Modbus client context with a per-request timeout applied to every call.
pub struct TimeoutModbusClient {
    inner: ModbusContext,
    timeout: Duration,
}

impl TimeoutModbusClient {
    pub fn new(inner: ModbusContext, timeout: Duration) -> Self {
        Self { inner, timeout }
    }
}

#[async_trait::async_trait]
impl Client for TimeoutModbusClient {
    async fn call(
        &mut self,
        request: tokio_modbus::Request<'_>,
    ) -> tokio_modbus::Result<tokio_modbus::Response> {
        match tokio::time::timeout(self.timeout, self.inner.call(request)).await {
            Ok(result) => result,
            Err(_) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("Modbus request timed out after {:?}", self.timeout),
            )
            .into()),
        }
    }

    async fn disconnect(&mut self) -> io::Result<()> {
        self.inner.disconnect().await
    }
}

impl SlaveContext for TimeoutModbusClient {
    fn set_slave(&mut self, slave: Slave) {
        self.inner.set_slave(slave);
    }
}

/// Wrap a Modbus client context with per-request timeouts.
pub fn with_timeout(context: ModbusContext, timeout: Duration) -> ModbusContext {
    let client: Box<dyn Client> = Box::new(TimeoutModbusClient::new(context, timeout));
    ModbusContext::from(client)
}

/// Connect to a Modbus TCP endpoint and apply the request timeout wrapper.
pub async fn connect_tcp(
    address: SocketAddr,
    slave: u8,
    timeout: Duration,
) -> Result<ModbusContext> {
    let context = tokio::time::timeout(
        timeout,
        tcp::connect_slave(address, Slave(slave)),
    )
    .await
    .context("Timed out connecting to Modbus TCP endpoint")?
    .with_context(|| format!("Cannot open {address:?}"))?;
    Ok(with_timeout(context, timeout))
}

/// Open a Modbus RTU serial connection and apply the request timeout wrapper.
pub async fn connect_rtu(
    device: &str,
    settings: SerialSettings,
    slave: u8,
    timeout: Duration,
) -> Result<ModbusContext> {
    let serial = scan::open_serial_port(device, settings)
        .await?
        .with_context(|| format!("Cannot open serial port {device}"))?;
    let context = rtu::attach_slave(serial, Slave(slave));
    Ok(with_timeout(context, timeout))
}

/// Apply an outer timeout around a Modbus operation.
pub async fn with_operation_timeout<T, E>(
    timeout: Duration,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T>
where
    E: std::error::Error + Send + Sync + 'static,
{
    tokio::time::timeout(timeout, operation)
        .await
        .with_context(|| format!("Modbus I/O timed out after {timeout:?}"))?
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn operation_timeout_reports_elapsed_operations() {
        let result = with_operation_timeout::<(), io::Error>(
            Duration::from_millis(1),
            std::future::pending(),
        )
        .await;
        assert!(result.is_err());
    }
}
