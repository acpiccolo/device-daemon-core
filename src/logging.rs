use anyhow::{Context, Result};
use flexi_logger::{Logger, LoggerHandle};
use log::LevelFilter;

pub fn init_flexi_logger(loglevel: LevelFilter) -> Result<LoggerHandle> {
    Logger::try_with_env_or_str(loglevel.as_str())
        .context("Cannot initialize logging")?
        .start()
        .context("Cannot start logging")
}
