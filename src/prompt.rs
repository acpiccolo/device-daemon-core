use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// Read a yes/no response using a shared asynchronous console prompt.
///
/// If `invalid_response` is supplied, it is printed and the prompt is repeated
/// when the input is not a recognized yes/no response.
pub async fn confirm_yes_no(prompt: &str, invalid_response: Option<&str>) -> Result<bool> {
    let mut stdin = tokio::io::BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();

    loop {
        stdout
            .write_all(prompt.as_bytes())
            .await
            .context("Failed to write confirmation prompt")?;
        stdout
            .flush()
            .await
            .context("Failed to flush confirmation prompt")?;

        let mut response = String::new();
        if stdin
            .read_line(&mut response)
            .await
            .context("Failed to read user confirmation")?
            == 0
        {
            return Ok(false);
        }

        match response.trim().to_ascii_lowercase().as_str() {
            "y" | "yes" => return Ok(true),
            "" | "n" | "no" => return Ok(false),
            _ => match invalid_response {
                Some(message) => {
                    stdout
                        .write_all(message.as_bytes())
                        .await
                        .context("Failed to write invalid-response message")?;
                }
                None => return Ok(false),
            },
        }
    }
}
