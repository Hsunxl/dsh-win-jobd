//! Shared harness for the broker-client integration tests.
//!
//! The helper child of a real `--serve` process is `dsh-win-sidecar.exe --broker-worker`, which a
//! `win-broker` test cannot start (it is another package's binary). These tests therefore start
//! *this test binary* as the helper: libtest runs only the `worker_child` test with `--exact`, and
//! that test serves the protocol over the control pipe named in the environment. The protocol never
//! shares the child's stdout, so libtest's own output cannot corrupt it.

use win_broker::broker::{BrokerWorkerSpec, ControlChannel};

/// Environment entry that carries the control pipe name to the helper child.
pub const WORKER_ENV: &str = "DSH_BROKER_TEST_CONTROL_PIPE";
/// Name of the test the helper child is asked to run (`--exact`).
pub const WORKER_TEST: &str = "worker_child";

/// Worker spec that starts this test binary as the helper child.
pub fn worker_spec() -> BrokerWorkerSpec {
    BrokerWorkerSpec {
        program: std::env::current_exe().expect("test binary path"),
        args: vec![
            "--exact".to_string(),
            WORKER_TEST.to_string(),
            "--nocapture".to_string(),
        ],
        env: Vec::new(),
        control: ControlChannel::Environment(WORKER_ENV),
    }
}

/// Body of the `worker_child` test: serve the protocol when started as the helper.
pub fn serve_if_child() {
    let Ok(name) = std::env::var(WORKER_ENV) else {
        return;
    };
    win_broker::broker::serve_control_pipe(&name).expect("the helper control pipe must serve");
}
