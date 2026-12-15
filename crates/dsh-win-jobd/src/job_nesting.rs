//! Startup Job-membership detection (`docs/JOB_NESTING.md`).
//!
//! Decision: a daemon that finds itself inside a Job **warns and keeps serving**. The helper broker
//! and every managed child inherit that Job too, so children sit in two Jobs and the daemon dies with
//! the outer one; the condition is made visible on stderr and in the startup banner instead of being a
//! silent surprise. Refusing to serve would be a worse trade: agent hosts, CI runners and terminals
//! commonly run their whole process tree in a Job (measured in wave 3: the development test host
//! itself was a Job member), and the frozen exit-code table (`docs/JOBD_CLI.md`) has no code for
//! "nested".
//!
//! The probe is the same kernel query `win_broker::broker_is_job_free()` makes:
//! `IsProcessInJob(GetCurrentProcess(), NULL)`. The broker inherits the daemon's Job, so "daemon in a
//! Job" implies "broker in that Job". A failed query is reported as [`JobMembership::Unknown`]
//! instead of being rounded down to "job free".
//!
//! Additive surface only:
//! - banner: `"job_nesting":{"in_job":<bool|null>,"policy":"warn_continue"}` (plus
//!   `"detect_error":<code>` when the probe failed); the frozen banner keys and the lock file are
//!   unchanged;
//! - stderr: one JSON line with `"event":"job_nesting"` when the daemon is nested or the probe
//!   failed, never when it is job-free.
//!
//! Existing parsers accept the addition: `tools/gate-client.mjs` and
//! `packages/dsh-win-jobd/src/launch.mjs` parse the first stdout JSON line and only require `pipe`
//! (plus the keys they read); stderr is kept verbatim as a diagnostic on failure and never parsed on
//! success.

use serde_json::{Map, Value};

use win_ffi::job::is_in_job;
use win_ffi::sys::{self, Handle};

/// Value of the `policy` field in the banner field and the stderr diagnostic line.
pub const NESTING_POLICY: &str = "warn_continue";

/// Value of the `event` field in the stderr diagnostic line.
pub const NESTING_EVENT: &str = "job_nesting";

/// What the kernel answered when asked whether the daemon belongs to a Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobMembership {
    /// `IsProcessInJob(NULL, self)` returned FALSE.
    JobFree,
    /// `IsProcessInJob(NULL, self)` returned TRUE.
    InJob,
    /// The query failed; carries the raw Win32 error code.
    Unknown(u32),
}

impl JobMembership {
    /// Ask the kernel whether the current process belongs to any Job.
    pub fn detect_current() -> Self {
        match is_in_job(Handle::NULL, sys::current_process()) {
            Ok(true) => Self::InJob,
            Ok(false) => Self::JobFree,
            Err(error) => Self::Unknown(error.code()),
        }
    }

    /// `banner.job_nesting.in_job`: `false`, `true`, or `null` when the query failed.
    pub fn in_job(self) -> Option<bool> {
        match self {
            Self::JobFree => Some(false),
            Self::InJob => Some(true),
            Self::Unknown(_) => None,
        }
    }

    /// Additive banner field. Always present so a reader never has to tell "absent" from "job free";
    /// `policy` records the decision even when `in_job` is `false`.
    pub fn banner_field(self) -> Value {
        let mut field = Map::new();
        field.insert("in_job".to_string(), json_bool(self.in_job()));
        field.insert(
            "policy".to_string(),
            Value::String(NESTING_POLICY.to_string()),
        );
        if let Self::Unknown(code) = self {
            field.insert("detect_error".to_string(), Value::from(code));
        }
        Value::Object(field)
    }

    /// The single structured stderr warning line, or `None` when the daemon is job-free.
    pub fn diagnostic_line(self) -> Option<String> {
        let message = match self {
            Self::JobFree => return None,
            Self::InJob => "daemon is running inside an existing Job: the helper broker and every managed child inherit it, children sit in two Jobs, and the daemon dies with the outer Job; serving anyway (docs/JOB_NESTING.md)",
            Self::Unknown(_) => "could not query whether the daemon is inside a Job; serving anyway (docs/JOB_NESTING.md)",
        };
        let mut line = Map::new();
        line.insert("level".to_string(), Value::String("warn".to_string()));
        line.insert(
            "event".to_string(),
            Value::String(NESTING_EVENT.to_string()),
        );
        line.insert(
            "policy".to_string(),
            Value::String(NESTING_POLICY.to_string()),
        );
        line.insert("in_job".to_string(), json_bool(self.in_job()));
        if let Self::Unknown(code) = self {
            line.insert("detect_error".to_string(), Value::from(code));
        }
        line.insert("message".to_string(), Value::String(message.to_string()));
        Some(Value::Object(line).to_string())
    }
}

fn json_bool(value: Option<bool>) -> Value {
    match value {
        Some(flag) => Value::Bool(flag),
        None => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(line: &str) -> Value {
        serde_json::from_str(line).expect("the diagnostic line must be valid JSON")
    }

    #[test]
    fn detection_agrees_with_the_kernel_query() {
        let kernel = is_in_job(Handle::NULL, sys::current_process()).expect("job membership query");
        let detected = JobMembership::detect_current();
        let expected = if kernel {
            JobMembership::InJob
        } else {
            JobMembership::JobFree
        };
        assert_eq!(detected, expected);
        assert_eq!(detected, JobMembership::detect_current());
    }

    #[test]
    fn job_free_banner_is_false_and_emits_no_diagnostic() {
        let banner = JobMembership::JobFree.banner_field();
        assert_eq!(
            banner,
            serde_json::json!({"in_job": false, "policy": "warn_continue"})
        );
        assert_eq!(JobMembership::JobFree.in_job(), Some(false));
        assert_eq!(JobMembership::JobFree.diagnostic_line(), None);
    }

    #[test]
    fn in_job_banner_is_true_and_the_diagnostic_is_one_json_line() {
        let banner = JobMembership::InJob.banner_field();
        assert_eq!(banner["in_job"], serde_json::json!(true));
        assert_eq!(banner["policy"], serde_json::json!(NESTING_POLICY));
        assert!(banner.get("detect_error").is_none());

        let line = JobMembership::InJob
            .diagnostic_line()
            .expect("a nested daemon must warn");
        assert!(!line.contains('\n'), "the diagnostic must be exactly one line");
        let value = parsed(&line);
        assert_eq!(value["level"], serde_json::json!("warn"));
        assert_eq!(value["event"], serde_json::json!(NESTING_EVENT));
        assert_eq!(value["policy"], serde_json::json!(NESTING_POLICY));
        assert_eq!(value["in_job"], serde_json::json!(true));
        assert!(value.get("detect_error").is_none());
        let message = value["message"].as_str().expect("message field");
        assert!(message.contains("Job"), "message must name the condition: {message}");
        assert!(message.contains("two Jobs"), "message must name the consequence: {message}");
    }

    #[test]
    fn an_unanswered_probe_is_reported_as_unknown_not_as_job_free() {
        let membership = JobMembership::Unknown(5);
        assert_eq!(membership.in_job(), None);

        let banner = membership.banner_field();
        assert_eq!(banner["in_job"], Value::Null);
        assert_eq!(banner["detect_error"], serde_json::json!(5));
        assert_eq!(banner["policy"], serde_json::json!(NESTING_POLICY));

        let value = parsed(&membership.diagnostic_line().expect("unknown must warn"));
        assert_eq!(value["event"], serde_json::json!(NESTING_EVENT));
        assert_eq!(value["in_job"], Value::Null);
        assert_eq!(value["detect_error"], serde_json::json!(5));
        assert_eq!(value["policy"], serde_json::json!(NESTING_POLICY));
    }
}
