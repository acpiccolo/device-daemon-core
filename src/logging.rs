use anyhow::{Context, Result};
use flexi_logger::{Logger, LoggerHandle};
use log::LevelFilter;

pub fn init_flexi_logger(loglevel: LevelFilter) -> Result<LoggerHandle> {
    let handle = Logger::try_with_env_or_str(loglevel.as_str())
        .context("Cannot initialize logging")?
        .start()
        .context("Cannot start logging")?;

    install_panic_hook();
    Ok(handle)
}

fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic_info| {
        let (filename, line, column) = panic_info
            .location()
            .map(|loc| (loc.file(), loc.line(), loc.column()))
            .unwrap_or(("<unknown>", 0, 0));

        let cause = panic_info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| {
                panic_info
                    .payload()
                    .downcast_ref::<String>()
                    .map(String::as_str)
            })
            .unwrap_or("<cause unknown>");

        log::error!(
            "Thread '{}' panicked at {}:{}:{}: {}",
            std::thread::current().name().unwrap_or("<unknown>"),
            filename,
            line,
            column,
            cause
        );

        default_hook(panic_info);
    }));
}
