use anyhow::{bail, Result};
use std::time::Duration;

const MODBUS_RTU_BITS_PER_CHARACTER_X2: u128 = 22;
const MODBUS_RTU_SILENT_CHARACTERS_X2: u128 = 7;
const HIGH_BAUD_MINIMUM_MICROS: u128 = 1_750;
const HIGH_BAUD_THRESHOLD: u32 = 19_200;

/// Calculate the minimum Modbus RTU inter-frame silence for a baud rate.
///
/// The calculation uses the standard 11-bit character time and 3.5 character
/// silence. At baud rates above 19,200, the Modbus RTU fixed minimum of 1.75 ms
/// is used. The result is rounded up to the next microsecond so it never falls
/// below the calculated minimum.
///
/// This function applies only to Modbus RTU. Other serial protocols must use
/// their own timing requirements.
pub fn minimum_modbus_rtu_delay(baud_rate: u32) -> Result<Duration> {
    if baud_rate == 0 {
        bail!("Modbus RTU baud rate must be greater than zero");
    }

    let numerator = MODBUS_RTU_BITS_PER_CHARACTER_X2 * MODBUS_RTU_SILENT_CHARACTERS_X2 * 1_000_000;
    let denominator = 4 * u128::from(baud_rate);
    let calculated_micros = numerator.div_ceil(denominator);
    let minimum_micros = if baud_rate > HIGH_BAUD_THRESHOLD {
        HIGH_BAUD_MINIMUM_MICROS
    } else {
        calculated_micros
    };

    Ok(Duration::from_micros(minimum_micros as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_standard_rtu_silence_with_rounding_up() {
        assert_eq!(
            minimum_modbus_rtu_delay(9_600).unwrap(),
            Duration::from_micros(4_011)
        );
        assert_eq!(
            minimum_modbus_rtu_delay(19_200).unwrap(),
            Duration::from_micros(2_006)
        );
    }

    #[test]
    fn applies_fixed_minimum_above_19200_baud() {
        assert_eq!(
            minimum_modbus_rtu_delay(19_201).unwrap(),
            Duration::from_micros(1_750)
        );
        assert_eq!(
            minimum_modbus_rtu_delay(38_400).unwrap(),
            Duration::from_micros(1_750)
        );
    }

    #[test]
    fn rejects_zero_baud_rate() {
        assert!(minimum_modbus_rtu_delay(0).is_err());
    }
}
