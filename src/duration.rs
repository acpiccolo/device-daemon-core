//! Human-readable duration parsing shared by device applications.

use fundu::{CustomDurationParser, CustomTimeUnit, Multiplier, TimeUnit::*};
use serde::{
    de::{Error, Visitor},
    Deserializer,
};
use std::time::Duration;

static DURATION_PARSER: std::sync::LazyLock<CustomDurationParser<'static>> =
    std::sync::LazyLock::new(|| {
        CustomDurationParser::builder()
            .time_units(&[
                CustomTimeUnit::with_default(NanoSecond, &["ns", "nsec", "nanos"]),
                CustomTimeUnit::with_default(MicroSecond, &["us", "µs", "usec"]),
                CustomTimeUnit::with_default(MilliSecond, &["ms", "msec", "millis"]),
                CustomTimeUnit::with_default(Second, &["s", "sec", "secs", "second", "seconds"]),
                CustomTimeUnit::with_default(Minute, &["m", "min", "mins", "minute", "minutes"]),
                CustomTimeUnit::with_default(Hour, &["h", "hr", "hrs", "hour", "hours"]),
                CustomTimeUnit::with_default(Day, &["d", "day", "days"]),
                CustomTimeUnit::with_default(Week, &["w", "week", "weeks", "wk", "wks"]),
                CustomTimeUnit::new(
                    Second,
                    &["months", "month", "M"],
                    Some(Multiplier(2_630_016, 0)),
                ),
                CustomTimeUnit::new(
                    Second,
                    &["years", "year", "yr", "yrs", "y"],
                    Some(Multiplier(31_557_600, 0)),
                ),
            ])
            .allow_time_unit_delimiter()
            .parse_multiple(None)
            .build()
    });

/// Parse a human-readable duration such as `500ms`, `2h30m`, or `1year`.
pub fn parse_duration(value: &str) -> Result<Duration, String> {
    let parsed = DURATION_PARSER
        .parse(value)
        .map_err(|error| error.to_string())?;
    Duration::try_from(parsed).map_err(|error| error.to_string())
}

/// Deserialize a duration from a human-readable string.
pub fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    struct DurationVisitor;

    impl<'de> Visitor<'de> for DurationVisitor {
        type Value = Duration;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a human-readable duration string")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: Error,
        {
            parse_duration(value).map_err(E::custom)
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: Error,
        {
            self.visit_str(&value)
        }
    }

    deserializer.deserialize_any(DurationVisitor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[test]
    fn parses_human_units_and_compounds() {
        assert_eq!(parse_duration("5sec").unwrap(), Duration::from_secs(5));
        assert_eq!(
            parse_duration("2s 500ms").unwrap(),
            Duration::from_millis(2500)
        );
        assert_eq!(parse_duration("2h30m").unwrap(), Duration::from_secs(9000));
        assert_eq!(
            parse_duration("1month").unwrap(),
            Duration::from_secs(2_630_016)
        );
        assert_eq!(
            parse_duration("1year").unwrap(),
            Duration::from_secs(31_557_600)
        );
        assert!(parse_duration("invalid").is_err());
    }

    #[test]
    fn deserializes_duration_strings_and_rejects_numeric_seconds() {
        #[derive(Deserialize)]
        struct Config {
            #[serde(deserialize_with = "deserialize_duration")]
            duration: Duration,
        }

        let config: Config = yaml_serde::from_str("duration: 2h30m").unwrap();
        assert_eq!(config.duration, Duration::from_secs(9000));

        assert!(yaml_serde::from_str::<Config>("duration: 5").is_err());
        assert!(yaml_serde::from_str::<Config>("duration: invalid").is_err());
    }
}
