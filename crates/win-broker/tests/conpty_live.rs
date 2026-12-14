//! Live ConPTY proof on this host: the child console initializes, its output reaches the host
//! pipe, and the `0x03` interrupt byte stops it.
//!
//! This is the executable form of the ConPTY contract: `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE`
//! carries `hPC` *by value*, nothing else is combined with that attribute, and the child inherits
//! no handles. Passing `&hpc` instead turns the first test into a `0xC0000142` exit with an empty
//! output pipe.

use std::io::Read;
use std::time::{Duration, Instant};

use sidecar_proto::JobMode;
use win_broker::conpty_spawn::{close_conpty_on_thread, spawn_conpty};
use win_broker::spawn::{managed_job, SpawnRequest};
use win_ffi::conpty::ConsoleSize;
use win_ffi::job::JobObject;
use win_ffi::pipe::{self, IoStatus};
use win_ffi::sys::OwnedHandle;

/// The marker the child prints once its console is alive.
const READY_MARKER: &str = "CONPTY_LIVE_READY";

/// One spawned console child, split into the parts the tests move around.
struct Live {
    job: JobObject,
    console: win_ffi::conpty::PseudoConsole,
    input: OwnedHandle,
    rx: std::sync::mpsc::Receiver<String>,
    drain: std::thread::JoinHandle<()>,
}

fn spawn(command: String) -> Live {
    let request = SpawnRequest {
        command,
        cwd: std::env::temp_dir(),
        env: Vec::new(),
        job: managed_job().expect("managed job"),
        mode: JobMode::Conpty,
    };
    let spawned = spawn_conpty(request, ConsoleSize::new(120, 30)).expect("spawn conpty child");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let output = spawned.output;
    let drain = std::thread::Builder::new()
        .name("conpty-live-drain".to_string())
        .spawn(move || {
            let mut file = unsafe {
                <std::fs::File as std::os::windows::io::FromRawHandle>::from_raw_handle(
                    output.into_raw().raw() as *mut core::ffi::c_void,
                )
            };
            let mut buffer = [0u8; 4096];
            let mut seen = String::new();
            loop {
                match file.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => {
                        seen.push_str(&String::from_utf8_lossy(&buffer[..count]));
                        if tx.send(seen.clone()).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        })
        .expect("drain thread");
    Live { job: spawned.job, console: spawned.console, input: spawned.input, rx, drain }
}

fn wait_for_empty(job: &JobObject, budget: Duration) -> u32 {
    let stop = Instant::now() + budget;
    let mut active = job.active_processes().expect("active processes");
    while active != 0 && Instant::now() < stop {
        std::thread::sleep(Duration::from_millis(50));
        active = job.active_processes().expect("active processes");
    }
    active
}

/// Proof 1: a child born on the pseudo console runs its console program and its output arrives.
#[test]
fn a_conpty_child_console_produces_output() {
    let live = spawn(format!(r#""C:\Windows\System32\cmd.exe" /c echo {READY_MARKER}"#));
    let mut seen = String::new();
    let stop = Instant::now() + Duration::from_secs(20);
    while Instant::now() < stop && !seen.contains(READY_MARKER) {
        match live.rx.recv_timeout(Duration::from_millis(100)) {
            Ok(chunk) => seen = chunk,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let active = wait_for_empty(&live.job, Duration::from_secs(15));
    let _ = close_conpty_on_thread(live.console).join();
    // Close the console first: EOF on the output pipe only arrives once it is gone, so joining
    // the drain earlier would deadlock.
    let _ = live.drain.join();
    assert!(
        seen.contains(READY_MARKER),
        "no console output reached the host. A 0xC0000142 exit here means the pseudo console attribute was handed a pointer instead of the HPCON value; observed {seen:?} (active={active})"
    );
    assert_eq!(active, 0, "the echo child did not leave the Job");
}

/// Proof 2: `0x03` on the console input pipe is the polite stop, and the tree really goes.
#[test]
fn the_interrupt_byte_stops_a_conpty_child() {
    let live = spawn(
        r#""C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -Command "Start-Sleep -Seconds 120""#.to_string(),
    );
    // Give the shell a moment to come up, so the byte lands in a console that is listening.
    std::thread::sleep(Duration::from_millis(2500));
    match pipe::write(live.input.handle(), &[0x03], None).expect("write interrupt byte") {
        IoStatus::Complete(1) => {}
        other => panic!("interrupt write reported {other:?}"),
    }
    let active = wait_for_empty(&live.job, Duration::from_secs(20));
    let mut seen = String::new();
    while let Ok(chunk) = live.rx.recv_timeout(Duration::from_millis(100)) {
        seen = chunk;
    }
    let _ = close_conpty_on_thread(live.console).join();
    let _ = live.drain.join();
    assert_eq!(active, 0, "the child ignored the interrupt byte; observed {seen:?}");
}
