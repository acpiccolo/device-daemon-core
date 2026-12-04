use anyhow::Result;
use async_trait::async_trait;
use device_daemon_core::{
    run, CommandEffect, DaemonConfig, Device, MqttControlMessage, OutputFormat,
};
use std::time::Duration;

struct MockDevice {
    count: u64,
}

#[async_trait]
impl Device<MqttControlMessage> for MockDevice {
    type Snapshot = serde_json::Value;

    async fn connect(&mut self) -> Result<()> {
        Ok(())
    }

    async fn poll(&mut self) -> Result<Self::Snapshot> {
        self.count += 1;
        Ok(serde_json::json!({ "count": self.count }))
    }

    async fn handle_command(
        &mut self,
        command: MqttControlMessage,
        _connected: bool,
    ) -> Result<CommandEffect> {
        match (command.topic.as_str(), command.payload.as_slice()) {
            ("demo/set/poll", b"now") => Ok(CommandEffect::PollNow),
            _ => Ok(CommandEffect::Continue),
        }
    }

    fn poll_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(2))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let device = MockDevice { count: 0 };
    let output = device_daemon_core::ConsoleOutput::new(OutputFormat::Json);
    let commands = None::<tokio::sync::mpsc::Receiver<MqttControlMessage>>;
    run(device, output, commands, DaemonConfig::default()).await
}
