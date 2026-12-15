//! Argument parsing for the three modes of `docs/JOBD_CLI.md`.
//!
//! The parser is pure (no environment, no I/O) so the exit-code mapping is unit-testable:
//! `0` clean shutdown, `2` bad arguments, `3` pipe already owned, `4` registry open/migrate.

use std::path::PathBuf;

use crate::session::{TimingConfig, DEFAULT_EVENT_RETENTION_MAX};

/// Process exit code per `docs/JOBD_CLI.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitCode {
    /// Clean shutdown.
    Ok,
    /// Bad arguments.
    BadArguments,
    /// Another sidecar already owns the pipe for this profile.
    PipeOwned,
    /// Registry open or migration failed.
    RegistryFailed,
}

impl ExitCode {
    /// Numeric code handed to `std::process::exit`.
    pub fn code(self) -> i32 {
        match self {
            ExitCode::Ok => 0,
            ExitCode::BadArguments => 2,
            ExitCode::PipeOwned => 3,
            ExitCode::RegistryFailed => 4,
        }
    }
}

/// `--serve` arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeArgs {
    /// Required: directory that holds `registry.db` and `jobd.lock.json`.
    pub state_dir: PathBuf,
    /// Optional pipe-name override (tests).
    pub pipe: Option<String>,
    /// Optional pre-seeded token file (tests).
    pub token_file: Option<PathBuf>,
    /// Optional log level for stderr diagnostics.
    pub log_level: Option<String>,
    /// `--probe-interval-ms`, default 3000, minimum 50 (contract §4).
    pub probe_interval_ms: u64,
    /// `--lease-ms`, default 15000, minimum 100 (contract §4).
    pub lease_ms: u64,
    /// `--startup-grace-ms`, default 300000; `0` disables the startup grace (wave 4 §4).
    pub startup_grace_ms: u64,
    /// `--probe-memory`: include the working-set memory probe in every probe window (wave 4 §7).
    pub sample_memory: bool,
    /// `--event-retention-max`: keep at most this many newest `job_events` rows; `0` disables
    /// pruning (unlimited). Defaults to [`DEFAULT_EVENT_RETENTION_MAX`] (wave 5 §1.1).
    pub event_retention_max: u64,
}

impl ServeArgs {
    /// Timing for the session, with both values clamped to their contract minimums.
    pub fn timing(&self) -> TimingConfig {
        TimingConfig {
            probe_interval_ms: self.probe_interval_ms,
            lease_ms: self.lease_ms,
            startup_grace_ms: self.startup_grace_ms,
            sample_memory: self.sample_memory,
        }
    }
}

/// `--broker-worker` arguments (internal helper child, not a public surface).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerWorkerArgs {
    /// `--control <pipe-or-handle-arg>` supplied by the parent server.
    pub control: Option<String>,
}

/// One parsed invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliCommand {
    /// Run the pipe server (long-running).
    Serve(ServeArgs),
    /// Run the helper broker child (internal).
    BrokerWorker(BrokerWorkerArgs),
    /// Print `name version proto=<n>` and exit 0.
    Version,
}

/// Why the command line was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliError {
    /// Human readable reason, printed to stderr before exiting with code 2.
    pub message: String,
}

impl CliError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl core::fmt::Display for CliError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CliError {}

/// Usage text (`--help` and bad arguments).
pub fn usage() -> &'static str {
    "usage:\n  dsh-win-jobd --serve --state-dir <dir> [--pipe <name>] \
     [--token-file <path>] [--log-level <lvl>] [--probe-interval-ms <ms>] [--lease-ms <ms>] \
     [--startup-grace-ms <ms>] [--probe-memory] [--event-retention-max <n>]\n  \
     dsh-win-jobd --broker-worker [--control <pipe-or-handle-arg>]\n  \
     dsh-win-jobd --version"
}

/// Parse the argument vector (without the program name).
pub fn parse<I, S>(arguments: I) -> Result<CliCommand, CliError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let items: Vec<String> = arguments
        .into_iter()
        .map(|value| value.as_ref().to_string())
        .collect();
    if items.is_empty() {
        return Err(CliError::new("no arguments"));
    }

    let mut serve = false;
    let mut broker_worker = false;
    let mut version = false;
    let mut state_dir: Option<PathBuf> = None;
    let mut pipe: Option<String> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut log_level: Option<String> = None;
    let mut control: Option<String> = None;
    let mut probe_interval_ms: Option<u64> = None;
    let mut lease_ms: Option<u64> = None;
    let mut startup_grace_ms: Option<u64> = None;
    let mut sample_memory = false;
    let mut event_retention_max: Option<u64> = None;

    let mut index = 0;
    while index < items.len() {
        let item = items[index].as_str();
        let (flag, inline_value) = split_flag(item);
        match flag {
            "--serve" => serve = true,
            "--broker-worker" => broker_worker = true,
            "--version" => version = true,
            "--help" | "-h" => return Err(CliError::new(usage())),
            "--state-dir" => {
                let value = take_value(&items, &mut index, inline_value, "--state-dir")?;
                state_dir = Some(PathBuf::from(value));
            }
            "--pipe" => {
                let value = take_value(&items, &mut index, inline_value, "--pipe")?;
                pipe = Some(value);
            }
            "--token-file" => {
                let value = take_value(&items, &mut index, inline_value, "--token-file")?;
                token_file = Some(PathBuf::from(value));
            }
            "--log-level" => {
                let value = take_value(&items, &mut index, inline_value, "--log-level")?;
                log_level = Some(value);
            }
            "--control" => {
                let value = take_value(&items, &mut index, inline_value, "--control")?;
                control = Some(value);
            }
            "--probe-interval-ms" => {
                let value = take_value(&items, &mut index, inline_value, "--probe-interval-ms")?;
                probe_interval_ms = Some(parse_non_negative_int(&value, "--probe-interval-ms")?);
            }
            "--lease-ms" => {
                let value = take_value(&items, &mut index, inline_value, "--lease-ms")?;
                lease_ms = Some(parse_non_negative_int(&value, "--lease-ms")?);
            }
            "--startup-grace-ms" => {
                let value = take_value(&items, &mut index, inline_value, "--startup-grace-ms")?;
                startup_grace_ms = Some(parse_non_negative_int(&value, "--startup-grace-ms")?);
            }
            "--probe-memory" => sample_memory = true,
            "--event-retention-max" => {
                let value =
                    take_value(&items, &mut index, inline_value, "--event-retention-max")?;
                event_retention_max =
                    Some(parse_non_negative_int(&value, "--event-retention-max")?);
            }
            other => {
                return Err(CliError::new(format!(
                    "unknown argument: {other}\n{}",
                    usage()
                )));
            }
        }
        index += 1;
    }

    let selected = [serve, broker_worker, version]
        .iter()
        .filter(|flag| **flag)
        .count();
    if selected == 0 {
        return Err(CliError::new(format!("no mode selected\n{}", usage())));
    }
    if selected > 1 {
        return Err(CliError::new(format!(
            "--serve, --broker-worker and --version are mutually exclusive\n{}",
            usage()
        )));
    }

    if version {
        return Ok(CliCommand::Version);
    }
    if broker_worker {
        return Ok(CliCommand::BrokerWorker(BrokerWorkerArgs { control }));
    }
    let Some(state_dir) = state_dir else {
        return Err(CliError::new(format!(
            "--serve requires --state-dir <dir>\n{}",
            usage()
        )));
    };
    let timing = crate::session::TimingConfig::default();
    let timing = TimingConfig::clamped(
        probe_interval_ms.unwrap_or(timing.probe_interval_ms),
        lease_ms.unwrap_or(timing.lease_ms),
    );
    Ok(CliCommand::Serve(ServeArgs {
        state_dir,
        pipe,
        token_file,
        log_level,
        probe_interval_ms: timing.probe_interval_ms,
        lease_ms: timing.lease_ms,
        startup_grace_ms: startup_grace_ms.unwrap_or(timing.startup_grace_ms),
        sample_memory,
        event_retention_max: event_retention_max.unwrap_or(DEFAULT_EVENT_RETENTION_MAX),
    }))
}

/// Parse one non-negative integer flag (milliseconds or a row count); a non-numeric or negative
/// value is a bad argument. Millisecond flags below their contract minimum are raised to it
/// (contract §4) by the caller rather than failing startup.
fn parse_non_negative_int(value: &str, flag: &str) -> Result<u64, CliError> {
    value
        .parse::<u64>()
        .map_err(|_| CliError::new(format!("{flag} needs a non-negative integer, got {value}")))
}

/// Split `--flag=value` into its two halves; `--flag` keeps a `None` value.
fn split_flag(item: &str) -> (&str, Option<&str>) {
    match item.split_once('=') {
        Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
        _ => (item, None),
    }
}

/// Read the value of a flag, either from `--flag=value` or the next argument.
fn take_value(
    items: &[String],
    index: &mut usize,
    inline: Option<&str>,
    flag: &str,
) -> Result<String, CliError> {
    if let Some(value) = inline {
        if value.is_empty() {
            return Err(CliError::new(format!("{flag} needs a non-empty value")));
        }
        return Ok(value.to_string());
    }
    *index += 1;
    match items.get(*index) {
        Some(value) if !value.is_empty() && !value.starts_with("--") => Ok(value.clone()),
        _ => Err(CliError::new(format!("{flag} needs a value\n{}", usage()))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_mode_parses() {
        assert_eq!(parse(["--version"]).unwrap(), CliCommand::Version);
    }

    #[test]
    fn serve_mode_requires_state_dir_and_keeps_overrides() {
        let parsed = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--pipe",
            "dsh-test-pipe",
            "--token-file=C:/tmp/token.txt",
            "--log-level",
            "debug",
            "--probe-interval-ms",
            "150",
            "--lease-ms=400",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = parsed else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.state_dir, PathBuf::from("C:/tmp/state"));
        assert_eq!(serve.pipe.as_deref(), Some("dsh-test-pipe"));
        assert_eq!(serve.token_file, Some(PathBuf::from("C:/tmp/token.txt")));
        assert_eq!(serve.log_level.as_deref(), Some("debug"));
        assert_eq!(serve.probe_interval_ms, 150);
        assert_eq!(serve.lease_ms, 400);
        assert_eq!(
            serve.timing(),
            crate::session::TimingConfig {
                probe_interval_ms: 150,
                lease_ms: 400,
                startup_grace_ms: crate::session::DEFAULT_STARTUP_GRACE_MS,
                sample_memory: false,
            }
        );

        assert!(parse(["--serve"]).is_err());
        assert!(parse(["--serve", "--state-dir"]).is_err());
    }

    #[test]
    fn probe_and_lease_flags_default_to_the_contract_values() {
        let parsed = parse(["--serve", "--state-dir", "C:/tmp/state"]).unwrap();
        let CliCommand::Serve(serve) = parsed else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.probe_interval_ms, 3000);
        assert_eq!(serve.lease_ms, 15000);
        assert_eq!(
            serve.startup_grace_ms,
            crate::session::DEFAULT_STARTUP_GRACE_MS
        );
        assert_eq!(serve.startup_grace_ms, 300_000);
        assert!(!serve.sample_memory);
    }

    #[test]
    fn startup_grace_and_probe_memory_flags_parse() {
        let parsed = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--startup-grace-ms",
            "900",
            "--probe-memory",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = parsed else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.startup_grace_ms, 900);
        assert!(serve.sample_memory);
        let timing = serve.timing();
        assert_eq!(timing.startup_grace_ms, 900);
        assert!(timing.sample_memory);

        // `0` disables the startup grace instead of being clamped up to a minimum.
        let zero = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--startup-grace-ms=0",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = zero else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.startup_grace_ms, 0);
        assert_eq!(serve.timing().startup_grace_ms, 0);
        assert!(!serve.sample_memory);

        // A non-numeric grace value is still a bad argument.
        assert!(parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--startup-grace-ms",
            "soon",
        ])
        .is_err());
    }

    #[test]
    fn values_below_the_contract_minimum_are_raised_not_rejected() {
        let parsed = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--probe-interval-ms",
            "1",
            "--lease-ms",
            "2",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = parsed else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.probe_interval_ms, crate::session::MIN_PROBE_INTERVAL_MS);
        assert_eq!(serve.lease_ms, crate::session::MIN_LEASE_MS);
    }

    #[test]
    fn a_non_numeric_millisecond_flag_is_a_bad_argument() {
        assert!(parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--lease-ms",
            "soon",
        ])
        .is_err());
    }

    #[test]
    fn event_retention_max_defaults_explicit_and_zero() {
        let default = parse(["--serve", "--state-dir", "C:/tmp/state"]).unwrap();
        let CliCommand::Serve(serve) = default else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.event_retention_max, DEFAULT_EVENT_RETENTION_MAX);
        assert_eq!(serve.event_retention_max, 50_000);

        let explicit = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--event-retention-max",
            "12",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = explicit else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.event_retention_max, 12);

        let inline = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--event-retention-max=7",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = inline else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.event_retention_max, 7);

        // 0 disables pruning (unlimited) instead of being clamped to a minimum.
        let zero = parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--event-retention-max",
            "0",
        ])
        .unwrap();
        let CliCommand::Serve(serve) = zero else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.event_retention_max, 0);
    }

    #[test]
    fn event_retention_max_rejects_non_numeric_negative_and_missing_values() {
        for bad in ["many", "-1", "1.5", ""] {
            assert!(
                parse([
                    "--serve",
                    "--state-dir",
                    "C:/tmp/state",
                    "--event-retention-max",
                    bad,
                ])
                .is_err(),
                "value {bad:?} must be a bad argument"
            );
        }
        assert!(parse([
            "--serve",
            "--state-dir",
            "C:/tmp/state",
            "--event-retention-max",
        ])
        .is_err());
    }

    #[test]
    fn broker_worker_mode_is_internal_but_parseable() {
        assert_eq!(
            parse(["--broker-worker"]).unwrap(),
            CliCommand::BrokerWorker(BrokerWorkerArgs { control: None })
        );
        assert_eq!(
            parse(["--broker-worker", "--control", "pipe:\\\\.\\pipe\\x"]).unwrap(),
            CliCommand::BrokerWorker(BrokerWorkerArgs {
                control: Some("pipe:\\\\.\\pipe\\x".to_string())
            })
        );
    }

    #[test]
    fn conflicting_or_unknown_modes_are_rejected() {
        assert!(parse(["--serve", "--version"]).is_err());
        assert!(parse(["--nope"]).is_err());
        assert!(parse(Vec::<String>::new()).is_err());
        assert!(parse(["--serve", "--state-dir", "C:/tmp", "--bogus"]).is_err());
    }

    #[test]
    fn exit_codes_match_the_cli_contract() {
        assert_eq!(ExitCode::Ok.code(), 0);
        assert_eq!(ExitCode::BadArguments.code(), 2);
        assert_eq!(ExitCode::PipeOwned.code(), 3);
        assert_eq!(ExitCode::RegistryFailed.code(), 4);
    }
}
