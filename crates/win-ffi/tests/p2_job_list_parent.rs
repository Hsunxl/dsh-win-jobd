//! P2 micro-probe: where does `PROC_THREAD_ATTRIBUTE_JOB_LIST` resolve its job handle?
//!
//! Contract R5 uses `JOB_LIST` from the sidecar (caller) and `PARENT_PROCESS` from the broker.
//! The probe records, for every case: `CreateProcessW` success, `GetLastError`, `IsProcessInJob`
//! before and after `ResumeThread`, and the child's real parent pid.
//!
//! Conclusion (Windows 11 26300, recorded in `PROBES.md`): the job handle in `JOB_LIST` is
//! resolved by the calling process, independent of `PARENT_PROCESS`. A parent that is itself in a
//! job additionally pulls the child into that job.

use std::process::{Command, Stdio};

use win_ffi::job::{JobLimits, JobObject};
use win_ffi::process::{self, ChildProcess, SpawnOptions};
use win_ffi::sys;

const SLEEPER: &str = env!("CARGO_BIN_EXE_ffi-sleeper");

/// One probe run.
#[derive(Clone, Copy, Debug)]
struct Case {
    label: &'static str,
    create_ok: bool,
    last_error: u32,
    in_job_before_resume: Option<bool>,
    in_job_after_resume: Option<bool>,
    parent_pid: Option<u32>,
}

struct Completed {
    case: Case,
    child: Option<ChildProcess>,
}

fn spawn_case(
    label: &'static str,
    job: &JobObject,
    parent: Option<sys::Handle>,
    suspended: bool,
) -> Completed {
    // DETACHED_PROCESS avoids a console host: conhost would also join the job and skew counts.
    let mut creation_flags = sys::DETACHED_PROCESS;
    if suspended {
        creation_flags |= sys::CREATE_SUSPENDED;
    }
    let options = SpawnOptions {
        application_name: Some(SLEEPER.to_string()),
        command_line: format!("\"{SLEEPER}\" 20000"),
        creation_flags,
        job_list: vec![job.handle()],
        parent_process: parent,
        ..SpawnOptions::default()
    };

    match process::spawn_with_attributes(&options) {
        Ok(child) => {
            let before = job.is_in_job(child.process_handle()).ok();
            let parent_pid = process::parent_pid(child.pid).ok();
            let after = if suspended {
                match child.resume() {
                    Ok(_) => job.is_in_job(child.process_handle()).ok(),
                    Err(_) => None,
                }
            } else {
                before
            };
            Completed {
                case: Case {
                    label,
                    create_ok: true,
                    last_error: 0,
                    in_job_before_resume: before,
                    in_job_after_resume: after,
                    parent_pid,
                },
                child: Some(child),
            }
        }
        Err(error) => Completed {
            case: Case {
                label,
                create_ok: false,
                last_error: error.code,
                in_job_before_resume: None,
                in_job_after_resume: None,
                parent_pid: None,
            },
            child: None,
        },
    }
}

fn finish(mut completed: Completed, job: &JobObject) {
    job.terminate(0).expect("terminate job");
    if let Some(child) = completed.child.take() {
        let _ = child.wait(5_000);
    }
}

#[test]
fn p2_job_list_resolution_with_and_without_parent_process() {
    let caller_pid = std::process::id();
    let harness_in_job =
        win_ffi::job::is_in_job(sys::Handle::NULL, sys::current_process()).unwrap_or(false);
    println!("P2 caller(pid={caller_pid}) already in a job = {harness_in_job}");

    // Parent process for the PARENT_PROCESS runs: the same binary with a long sleep argument.
    let mut parent = Command::new(SLEEPER)
        .arg("30000")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start parent sleeper");
    let parent_pid = parent.id();
    let parent_handle = process::open_process(sys::PROCESS_ALL_ACCESS, parent_pid)
        .expect("open parent handle");
    println!("P2 parent sleeper pid={parent_pid}");

    let limits = JobLimits::kill_on_close();

    // (a) JOB_LIST only, caller holds the job.
    let job_a = JobObject::anonymous().expect("job a");
    job_a.apply_limits(&limits).expect("limits a");
    let case_a = spawn_case("a: JOB_LIST only", &job_a, None, true);

    // (b) JOB_LIST plus PARENT_PROCESS, matching the broker handoff shape.
    let job_b = JobObject::anonymous().expect("job b");
    job_b.apply_limits(&limits).expect("limits b");
    let case_b = spawn_case(
        "b: JOB_LIST + PARENT_PROCESS (suspended)",
        &job_b,
        Some(parent_handle.handle()),
        true,
    );

    // (b2) same as (b) but not suspended, to rule out a CREATE_SUSPENDED interaction.
    let job_b2 = JobObject::anonymous().expect("job b2");
    job_b2.apply_limits(&limits).expect("limits b2");
    let case_b2 = spawn_case(
        "b2: JOB_LIST + PARENT_PROCESS (running)",
        &job_b2,
        Some(parent_handle.handle()),
        false,
    );

    // (c) the parent itself belongs to another job; does that leak into the child?
    let parent_job = JobObject::anonymous().expect("parent job");
    parent_job.apply_limits(&limits).expect("limits parent job");
    parent_job
        .assign(parent_handle.handle())
        .expect("assign parent to parent job");
    let job_c = JobObject::anonymous().expect("job c");
    job_c.apply_limits(&limits).expect("limits c");
    let case_c = spawn_case(
        "c: JOB_LIST + PARENT_PROCESS that is itself in a job",
        &job_c,
        Some(parent_handle.handle()),
        true,
    );
    let parent_in_parent_job = parent_job.is_in_job(parent_handle.handle()).ok();
    let child_in_parent_job = case_c
        .child
        .as_ref()
        .and_then(|child| parent_job.is_in_job(child.process_handle()).ok());

    let cases = [case_a.case, case_b.case, case_b2.case, case_c.case];
    for case in &cases {
        println!(
            "P2 {}: create={} last_error={} is_in_job_before={:?} is_in_job_after={:?} child_ppid={:?}",
            case.label,
            case.create_ok,
            case.last_error,
            case.in_job_before_resume,
            case.in_job_after_resume,
            case.parent_pid
        );
    }
    println!("P2 parent-in-parent-job={parent_in_parent_job:?} child-in-parent-job={child_in_parent_job:?}");

    // Cleanup before asserting, so a failed expectation cannot leak sleeper processes.
    finish(case_a, &job_a);
    finish(case_b, &job_b);
    finish(case_b2, &job_b2);
    finish(case_c, &job_c);
    let _ = parent.kill();
    let _ = parent.wait();
    drop(parent_job);

    // (a) Caller-resolved job list, suspended or not.
    assert!(cases[0].create_ok, "JOB_LIST only failed: {}", cases[0].last_error);
    assert_eq!(cases[0].last_error, 0);
    assert_eq!(cases[0].in_job_before_resume, Some(true));
    assert_eq!(cases[0].in_job_after_resume, Some(true));
    assert_eq!(cases[0].parent_pid, Some(caller_pid));

    // (b) PARENT_PROCESS is honored (ppid changes) and JOB_LIST still resolves in the caller.
    for case in [&cases[1], &cases[2]] {
        assert!(case.create_ok, "{} failed: {}", case.label, case.last_error);
        assert_eq!(case.last_error, 0);
        assert_eq!(case.in_job_before_resume, Some(true));
        assert_eq!(case.in_job_after_resume, Some(true));
        assert_eq!(case.parent_pid, Some(parent_pid));
    }

    // (c) A job-bound parent pulls the child into its own job as well.
    assert!(cases[3].create_ok, "{} failed: {}", cases[3].label, cases[3].last_error);
    assert_eq!(cases[3].in_job_before_resume, Some(true));
    assert_eq!(cases[3].in_job_after_resume, Some(true));
    assert_eq!(cases[3].parent_pid, Some(parent_pid));
    assert_eq!(parent_in_parent_job, Some(true));
    assert_eq!(child_in_parent_job, Some(true));
}