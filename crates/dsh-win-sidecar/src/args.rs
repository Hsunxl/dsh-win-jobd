//! Argument parsing for the three modes of `docs/SIDECAR_CLI.md`.
//!
//! The parser is pure (no environment, no I/O) so the exit-code mapping is unit-testable:
//! `0` clean shutdown, `2` bad arguments, `3` pipe already owned, `4` registry open/migrate.

use std::path::PathBuf;

/// Process exit code per `docs/SIDECAR_CLI.md`.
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
    /// Required: directory that holds `registry.db` and `sidecar.lock.json`.
    pub state_dir: PathBuf,
    /// Optional pipe-name override (tests).
    pub pipe: Option<String>,
    /// Optional pre-seeded token file (tests).
    pub token_file: Option<PathBuf>,
    /// Optional log level for stderr diagnostics.
    pub log_level: Option<String>,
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
    "usage:\n  dsh-win-sidecar --serve --state-dir <dir> [--pipe <name>] \
     [--token-file <path>] [--log-level <lvl>]\n  dsh-win-sidecar --broker-worker \
     [--control <pipe-or-handle-arg>]\n  dsh-win-sidecar --version"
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
    Ok(CliCommand::Serve(ServeArgs {
        state_dir,
        pipe,
        token_file,
        log_level,
    }))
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
        ])
        .unwrap();
        let CliCommand::Serve(serve) = parsed else {
            panic!("expected serve mode");
        };
        assert_eq!(serve.state_dir, PathBuf::from("C:/tmp/state"));
        assert_eq!(serve.pipe.as_deref(), Some("dsh-test-pipe"));
        assert_eq!(serve.token_file, Some(PathBuf::from("C:/tmp/token.txt")));
        assert_eq!(serve.log_level.as_deref(), Some("debug"));

        assert!(parse(["--serve"]).is_err());
        assert!(parse(["--serve", "--state-dir"]).is_err());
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