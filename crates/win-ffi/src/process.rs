//! Process creation, identity and handle plumbing.
//!
//! `CreateProcessW` is always used through an explicit `STARTUPINFOEXW` when attributes are
//! present. The attribute list owns the handle arrays it points at, so the list must outlive the
//! `CreateProcessW` call; [`spawn`] keeps that invariant internally.

use core::ffi::c_void;
use core::mem::size_of;
use std::collections::BTreeMap;

use crate::errors::{Win32Error, Win32Result};
use crate::ntdll;
use crate::sys::{self, Handle, OwnedHandle};

/// `(pid, sequence number, creation time)` identity triple (contract R6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessIdentity {
    /// Process id.
    pub pid: u32,
    /// Kernel sequence number from `NtQueryInformationProcess(92)`.
    pub process_seq: u64,
    /// Creation time in 100ns units from `GetProcessTimes`.
    pub creation_time_100ns: u64,
}

/// The four `GetProcessTimes` values, in 100ns units.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessTimes {
    /// Creation time.
    pub creation: u64,
    /// Exit time (zero while running).
    pub exit: u64,
    /// Kernel time.
    pub kernel: u64,
    /// User time.
    pub user: u64,
}

/// Standard handles born by a child process.
#[derive(Clone, Copy, Debug)]
pub struct StdHandles {
    /// stdin.
    pub input: Handle,
    /// stdout.
    pub output: Handle,
    /// stderr.
    pub error: Handle,
}

/// Everything needed to start one process.
#[derive(Clone, Debug, Default)]
pub struct SpawnOptions {
    /// Image path. When `None`, `CreateProcessW` parses the first token of `command_line`.
    pub application_name: Option<String>,
    /// Command line; the caller is responsible for quoting paths.
    pub command_line: String,
    /// Working directory; `None` inherits the sidecar's cwd.
    pub current_directory: Option<String>,
    /// `CREATE_*` flags.
    pub creation_flags: u32,
    /// Force `bInheritHandles`; also implied by `std_handles` or `handle_list`.
    pub inherit_handles: bool,
    /// Standard handles; adds `STARTF_USESTDHANDLES`. Each handle must be inheritable
    /// (`SetHandleInformation` with `HANDLE_FLAG_INHERIT`) or the child receives a stale value.
    pub std_handles: Option<StdHandles>,
    /// Full environment block; adds `CREATE_UNICODE_ENVIRONMENT`.
    pub environment: Option<EnvironmentBlock>,
    /// `PROC_THREAD_ATTRIBUTE_JOB_LIST` entries. The job handles are resolved by the calling
    /// process (measured, see `PROBES.md`) and need `JOB_OBJECT_ASSIGN_PROCESS`.
    pub job_list: Vec<Handle>,
    /// `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS`. The handle needs `PROCESS_CREATE_PROCESS`:
    /// `PROCESS_ALL_ACCESS` works, while a query-only handle makes `CreateProcessW` fail with
    /// `ERROR_ACCESS_DENIED`.
    pub parent_process: Option<Handle>,
    /// `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`; each handle must be inheritable.
    pub handle_list: Vec<Handle>,
    /// `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE`.
    pub pseudo_console: Option<Handle>,
}

impl SpawnOptions {
    /// New options with only a command line.
    pub fn new(command_line: impl Into<String>) -> Self {
        Self {
            command_line: command_line.into(),
            ..Self::default()
        }
    }
}

/// A live child process plus its initial thread.
#[derive(Debug)]
pub struct ChildProcess {
    process: OwnedHandle,
    thread: OwnedHandle,
    /// Process id.
    pub pid: u32,
    /// Initial thread id.
    pub tid: u32,
}

impl ChildProcess {
    /// Process handle (full access as returned by `CreateProcessW`).
    pub fn process_handle(&self) -> Handle {
        self.process.handle()
    }

    /// Initial thread handle.
    pub fn thread_handle(&self) -> Handle {
        self.thread.handle()
    }

    /// Process handle as an owned value, dropping the thread handle.
    pub fn take_process(self) -> OwnedHandle {
        let ChildProcess { process, thread, .. } = self;
        drop(thread);
        process
    }

    /// Resume the initial thread; returns its previous suspend count.
    pub fn resume(&self) -> Win32Result<u32> {
        resume_thread(self.thread.handle())
    }

    /// Terminate only this process.
    pub fn terminate(&self, exit_code: u32) -> Win32Result<()> {
        terminate_process(self.process.handle(), exit_code)
    }

    /// Raw exit code (`STILL_ACTIVE` while running).
    pub fn exit_code(&self) -> Win32Result<u32> {
        exit_code(self.process.handle())
    }

    /// Wait for the child to exit.
    pub fn wait(&self, timeout_ms: u32) -> Win32Result<sys::WaitOutcome> {
        sys::wait_for_single(self.process.handle(), timeout_ms)
    }

    /// Identity triple of the child.
    pub fn identity(&self) -> Win32Result<ProcessIdentity> {
        identity_from_handle(self.process.handle(), self.pid)
    }
}

/// A `PROC_THREAD_ATTRIBUTE_LIST` with owned backing arrays.
pub struct AttributeList {
    storage: Vec<u8>,
    list: *mut c_void,
    job_list: Vec<Handle>,
    handle_list: Vec<Handle>,
    // Scalar attribute values must also outlive the list: UpdateProcThreadAttribute keeps the
    // pointer and CreateProcessW reads it, so a stack local would be stale by then (measured:
    // ERROR_INVALID_HANDLE from CreateProcessW). Boxed so the address never moves with the
    // AttributeList value.
    parent_process: Option<Box<isize>>,
    capacity: u32,
}

impl AttributeList {
    /// Allocate a list sized for `capacity` attributes.
    pub fn new(capacity: u32) -> Win32Result<Self> {
        if capacity == 0 {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        let mut size = 0usize;
        unsafe {
            sys::kernel32::InitializeProcThreadAttributeList(
                core::ptr::null_mut(),
                capacity,
                0,
                &mut size,
            );
        }
        if size == 0 {
            return Err(Win32Error::last_error());
        }
        let mut storage = vec![0u8; size];
        let ok = unsafe {
            sys::kernel32::InitializeProcThreadAttributeList(
                storage.as_mut_ptr() as *mut c_void,
                capacity,
                0,
                &mut size,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        let list = storage.as_mut_ptr() as *mut c_void;
        Ok(Self {
            storage,
            list,
            job_list: Vec::new(),
            handle_list: Vec::new(),
            parent_process: None,
            capacity,
        })
    }

    /// Opaque pointer for `STARTUPINFOEXW::lpAttributeList`.
    pub fn raw(&self) -> *mut c_void {
        self.list
    }

    /// Attributes the list was sized for.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Backing storage length in bytes (diagnostics).
    pub fn storage_len(&self) -> usize {
        self.storage.len()
    }

    /// `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS`.
    pub fn set_parent_process(&mut self, parent: Handle) -> Win32Result<()> {
        self.parent_process = Some(Box::new(parent.raw()));
        let pointer = self.parent_process.as_ref().expect("parent value").as_ref() as *const isize
            as *const c_void;
        update_attribute(
            self.list,
            sys::PROC_THREAD_ATTRIBUTE_PARENT_PROCESS,
            pointer,
            size_of::<isize>(),
        )
    }

    /// `PROC_THREAD_ATTRIBUTE_JOB_LIST`; the list keeps its own copy of the handles.
    pub fn set_job_list(&mut self, jobs: &[Handle]) -> Win32Result<()> {
        if jobs.is_empty() {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        if jobs.iter().any(|job| !job.is_valid()) {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        self.job_list = jobs.to_vec();
        let pointer = self.job_list.as_ptr() as *const c_void;
        let bytes = self.job_list.len() * size_of::<Handle>();
        update_attribute(self.list, sys::PROC_THREAD_ATTRIBUTE_JOB_LIST, pointer, bytes)
    }

    /// `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`; the list keeps its own copy of the handles.
    pub fn set_handle_list(&mut self, handles: &[Handle]) -> Win32Result<()> {
        if handles.is_empty() {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        if handles.iter().any(|handle| !handle.is_valid()) {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        self.handle_list = handles.to_vec();
        let pointer = self.handle_list.as_ptr() as *const c_void;
        let bytes = self.handle_list.len() * size_of::<Handle>();
        update_attribute(self.list, sys::PROC_THREAD_ATTRIBUTE_HANDLE_LIST, pointer, bytes)
    }

    /// `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE`.
    pub fn set_pseudo_console(&mut self, pseudo_console: Handle) -> Win32Result<()> {
        // Unique among the attributes: the value *is* the HPCON handle, not a pointer to it.
        // `lpValue` must be `hPC as *mut c_void` with `cbSize = 8`; handing over `&hpc` makes
        // the child die in its console attach with 0xC0000142 (STATUS_DLL_INIT_FAILED) even
        // when no Job and no other attribute is involved (measured on 10.0.26300.10251).
        let pointer = pseudo_console.raw() as *const c_void;
        update_attribute(
            self.list,
            sys::PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE,
            pointer,
            size_of::<isize>(),
        )
    }
}

impl Drop for AttributeList {
    fn drop(&mut self) {
        if !self.list.is_null() {
            unsafe {
                sys::kernel32::DeleteProcThreadAttributeList(self.list);
            }
        }
    }
}

impl core::fmt::Debug for AttributeList {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("AttributeList")
            .field("capacity", &self.capacity)
            .field("jobs", &self.job_list.len())
            .field("handles", &self.handle_list.len())
            .field("parent_process", &self.parent_process)
            .finish()
    }
}

fn update_attribute(
    list: *mut c_void,
    attribute: usize,
    value: *const c_void,
    size: usize,
) -> Win32Result<()> {
    let ok = unsafe {
        sys::kernel32::UpdateProcThreadAttribute(
            list,
            0,
            attribute,
            value,
            size,
            core::ptr::null_mut(),
            core::ptr::null_mut(),
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// A NUL-terminated UTF-16 environment block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EnvironmentBlock {
    wide: Vec<u16>,
}

impl EnvironmentBlock {
    /// Empty block (only the final terminator).
    pub fn empty() -> Self {
        Self { wide: vec![0, 0] }
    }

    /// Snapshot the current process environment and layer `overlay` over it.
    ///
    /// Names are compared case-insensitively, matching Windows. The hidden per-drive entries
    /// (`=C:=...`) are preserved.
    pub fn from_overlay(overlay: &BTreeMap<String, String>) -> Win32Result<Self> {
        let raw = unsafe { sys::kernel32::GetEnvironmentStringsW() };
        if raw.is_null() {
            return Err(Win32Error::last_error());
        }
        let mut entries: Vec<String> = Vec::new();
        let mut cursor = raw;
        loop {
            let mut length = 0usize;
            while unsafe { *cursor.add(length) } != 0 {
                length += 1;
            }
            if length == 0 {
                break;
            }
            let text = unsafe { core::slice::from_raw_parts(cursor, length) };
            entries.push(String::from_utf16_lossy(text));
            cursor = unsafe { cursor.add(length + 1) };
        }
        unsafe {
            sys::kernel32::FreeEnvironmentStringsW(raw);
        }

        for (name, value) in overlay {
            let needle = format!("{name}=");
            match entries.iter().position(|entry| {
                entry.len() >= needle.len() && entry[..needle.len()].eq_ignore_ascii_case(&needle)
            }) {
                Some(index) => entries[index] = format!("{name}={value}"),
                None => entries.push(format!("{name}={value}")),
            }
        }

        let mut wide = Vec::new();
        for entry in entries {
            wide.extend(entry.encode_utf16());
            wide.push(0);
        }
        wide.push(0);
        Ok(Self { wide })
    }

    /// Environment block pointer for `CreateProcessW`.
    pub fn as_ptr(&self) -> *const c_void {
        self.wide.as_ptr() as *const c_void
    }

    /// Number of UTF-16 code units, including terminators.
    pub fn len(&self) -> usize {
        self.wide.len()
    }

    /// True when the block is empty.
    pub fn is_empty(&self) -> bool {
        self.wide.len() <= 2
    }
}

struct Launch {
    application_name: Option<Vec<u16>>,
    command_line: Vec<u16>,
    current_directory: Option<Vec<u16>>,
    environment: Option<EnvironmentBlock>,
    attributes: Option<AttributeList>,
    startup: sys::STARTUPINFOEXW,
    flags: u32,
    inherit_handles: bool,
}

fn wide(value: &str) -> Vec<u16> {
    let mut units: Vec<u16> = value.encode_utf16().collect();
    units.push(0);
    units
}

fn build_launch(options: &SpawnOptions) -> Win32Result<Launch> {
    if options.command_line.is_empty() && options.application_name.is_none() {
        return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
    }

    let application_name = match &options.application_name {
        Some(path) if path.is_empty() => {
            return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
        }
        Some(path) => Some(wide(path)),
        None => None,
    };
    let command_line = wide(&options.command_line);
    let current_directory = options.current_directory.as_deref().map(wide);
    let environment = options.environment.clone();

    let mut startup = sys::STARTUPINFOEXW::new();
    let mut flags = options.creation_flags;

    if let Some(std_handles) = options.std_handles {
        startup.StartupInfo.dw_flags |= sys::STARTF_USESTDHANDLES;
        startup.StartupInfo.h_std_input = std_handles.input;
        startup.StartupInfo.h_std_output = std_handles.output;
        startup.StartupInfo.h_std_error = std_handles.error;
    }
    if environment.is_some() {
        flags |= sys::CREATE_UNICODE_ENVIRONMENT;
    }

    let attribute_count = usize::from(!options.job_list.is_empty())
        + usize::from(options.parent_process.is_some())
        + usize::from(!options.handle_list.is_empty())
        + usize::from(options.pseudo_console.is_some());
    let extended = attribute_count > 0;

    let mut attributes = None;
    if attribute_count > 0 {
        let mut list = AttributeList::new(attribute_count as u32)?;
        if !options.job_list.is_empty() {
            list.set_job_list(&options.job_list)?;
        }
        if let Some(parent) = options.parent_process {
            list.set_parent_process(parent)?;
        }
        if !options.handle_list.is_empty() {
            list.set_handle_list(&options.handle_list)?;
        }
        if let Some(pseudo_console) = options.pseudo_console {
            list.set_pseudo_console(pseudo_console)?;
        }
        startup.lpAttributeList = list.raw();
        attributes = Some(list);
    }
    if extended {
        flags |= sys::EXTENDED_STARTUPINFO_PRESENT;
    } else {
        startup.StartupInfo.cb = size_of::<sys::STARTUPINFOW>() as u32;
    }

    let inherit_handles = options.inherit_handles
        || !options.handle_list.is_empty();

    Ok(Launch {
        application_name,
        command_line,
        current_directory,
        environment,
        attributes,
        startup,
        flags,
        inherit_handles,
    })
}

impl Launch {
    fn call_create_process(&mut self) -> Win32Result<ChildProcess> {
        // The attribute list must stay alive until CreateProcessW returns: STARTUPINFOEXW
        // points into this list's storage. Take the reference before the call and keep it
        // in scope so the invariant is explicit (and the compiler cannot drop it early).
        let attributes = self.attributes.as_ref();
        debug_assert_eq!(
            attributes.map_or(core::ptr::null_mut(), |list| list.raw()),
            self.startup.lpAttributeList
        );
        let application = self
            .application_name
            .as_ref()
            .map_or(core::ptr::null(), |name| name.as_ptr());
        let current_directory = self
            .current_directory
            .as_ref()
            .map_or(core::ptr::null(), |path| path.as_ptr());
        let environment = self
            .environment
            .as_ref()
            .map_or(core::ptr::null(), |block| block.as_ptr());
        let mut info = sys::PROCESS_INFORMATION::new();

        let ok = unsafe {
            sys::kernel32::CreateProcessW(
                application,
                self.command_line.as_mut_ptr(),
                core::ptr::null(),
                core::ptr::null(),
                if self.inherit_handles { sys::TRUE } else { sys::FALSE },
                self.flags,
                environment,
                current_directory,
                &self.startup.StartupInfo,
                &mut info,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        Ok(ChildProcess {
            process: OwnedHandle::adopt(info.h_process),
            thread: OwnedHandle::adopt(info.h_thread),
            pid: info.dw_process_id,
            tid: info.dw_thread_id,
        })
    }

    fn call_create_process_as_user(&mut self, token: Handle) -> Win32Result<ChildProcess> {
        let application = self
            .application_name
            .as_ref()
            .map_or(core::ptr::null(), |name| name.as_ptr());
        let current_directory = self
            .current_directory
            .as_ref()
            .map_or(core::ptr::null(), |path| path.as_ptr());
        let environment = self
            .environment
            .as_ref()
            .map_or(core::ptr::null(), |block| block.as_ptr());
        let mut info = sys::PROCESS_INFORMATION::new();

        let ok = unsafe {
            sys::advapi32::CreateProcessAsUserW(
                token,
                application,
                self.command_line.as_mut_ptr(),
                core::ptr::null(),
                core::ptr::null(),
                if self.inherit_handles { sys::TRUE } else { sys::FALSE },
                self.flags,
                environment,
                current_directory,
                &self.startup.StartupInfo,
                &mut info,
            )
        };
        if ok == sys::FALSE {
            return Err(Win32Error::last_error());
        }
        Ok(ChildProcess {
            process: OwnedHandle::adopt(info.h_process),
            thread: OwnedHandle::adopt(info.h_thread),
            pid: info.dw_process_id,
            tid: info.dw_thread_id,
        })
    }
}

/// Start one process with `CreateProcessW`.
///
/// The attribute-list path is used automatically when `job_list`, `parent_process`,
/// `handle_list` or `pseudo_console` is set.
pub fn spawn(options: &SpawnOptions) -> Win32Result<ChildProcess> {
    let mut launch = build_launch(options)?;
    let child = launch.call_create_process();
    // Keep the attribute list alive until CreateProcessW has returned and the child escheats.
    drop(launch);
    child
}

/// Start one process through the attribute-list path.
///
/// Requires at least one of `job_list`, `parent_process`, `handle_list` or `pseudo_console`;
/// otherwise [`spawn`] is the correct entry point.
pub fn spawn_with_attributes(options: &SpawnOptions) -> Win32Result<ChildProcess> {
    if options.job_list.is_empty()
        && options.parent_process.is_none()
        && options.handle_list.is_empty()
        && options.pseudo_console.is_none()
    {
        return Err(Win32Error::from_code(sys::ERROR_INVALID_PARAMETER));
    }
    let mut launch = build_launch(options)?;
    let child = launch.call_create_process();
    drop(launch);
    child
}

/// Start one process under an existing token with `CreateProcessAsUserW`.
pub fn create_process_as_user(token: Handle, options: &SpawnOptions) -> Win32Result<ChildProcess> {
    let mut launch = build_launch(options)?;
    let child = launch.call_create_process_as_user(token);
    drop(launch);
    child
}

/// Identity triple for a live pid.
pub fn process_identity(pid: u32) -> Win32Result<ProcessIdentity> {
    let process = open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, pid)?;
    identity_from_handle(process.handle(), pid)
}

/// Identity triple for an already-open process handle.
pub fn identity_from_handle(process: Handle, pid: u32) -> Win32Result<ProcessIdentity> {
    let process_seq = ntdll::process_sequence_number(process)?;
    let times = get_process_times(process)?;
    Ok(ProcessIdentity {
        pid,
        process_seq,
        creation_time_100ns: times.creation,
    })
}

/// Open a process with `OpenProcess`.
pub fn open_process(access: u32, pid: u32) -> Win32Result<OwnedHandle> {
    let handle = unsafe { sys::kernel32::OpenProcess(access, sys::FALSE, pid) };
    if !handle.is_valid() {
        return Err(Win32Error::last_error());
    }
    Ok(OwnedHandle::adopt(handle))
}

/// `GetProcessTimes` for a process handle.
pub fn get_process_times(process: Handle) -> Win32Result<ProcessTimes> {
    let mut creation = sys::FILETIME::from_ticks(0);
    let mut exit = sys::FILETIME::from_ticks(0);
    let mut kernel = sys::FILETIME::from_ticks(0);
    let mut user = sys::FILETIME::from_ticks(0);
    let ok = unsafe {
        sys::kernel32::GetProcessTimes(process, &mut creation, &mut exit, &mut kernel, &mut user)
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(ProcessTimes {
        creation: creation.ticks(),
        exit: exit.ticks(),
        kernel: kernel.ticks(),
        user: user.ticks(),
    })
}

/// Handle count of a process.
pub fn handle_count(process: Handle) -> Win32Result<u32> {
    let mut count: u32 = 0;
    let ok = unsafe { sys::kernel32::GetProcessHandleCount(process, &mut count) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(count)
}

/// Raw exit code; `STILL_ACTIVE` while the process is alive.
pub fn exit_code(process: Handle) -> Win32Result<u32> {
    let mut code: u32 = 0;
    let ok = unsafe { sys::kernel32::GetExitCodeProcess(process, &mut code) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(code)
}

/// Terminate one process.
pub fn terminate_process(process: Handle, exit_code: u32) -> Win32Result<()> {
    let ok = unsafe { sys::kernel32::TerminateProcess(process, exit_code) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// Resume a suspended thread.
pub fn resume_thread(thread: Handle) -> Win32Result<u32> {
    let previous = unsafe { sys::kernel32::ResumeThread(thread) };
    if previous == u32::MAX {
        return Err(Win32Error::last_error());
    }
    Ok(previous)
}

/// Parent pid of a live process.
pub fn parent_pid(pid: u32) -> Win32Result<u32> {
    let process = open_process(sys::PROCESS_QUERY_LIMITED_INFORMATION, pid)?;
    ntdll::parent_pid(process.handle())
}

/// Duplicate a handle into this process.
///
/// Pass `access = 0` with [`sys::DUPLICATE_SAME_ACCESS`] to reuse the source access mask.
pub fn duplicate_handle(source: Handle, access: u32, options: u32) -> Win32Result<OwnedHandle> {
    duplicate_handle_between(
        sys::current_process(),
        source,
        sys::current_process(),
        access,
        options,
    )
}

/// Duplicate a handle between explicit process handles (contract R5 broker path).
pub fn duplicate_handle_between(
    source_process: Handle,
    source: Handle,
    target_process: Handle,
    access: u32,
    options: u32,
) -> Win32Result<OwnedHandle> {
    let mut target = Handle::NULL;
    let ok = unsafe {
        sys::kernel32::DuplicateHandle(
            source_process,
            source,
            target_process,
            &mut target,
            access,
            sys::FALSE,
            options,
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(OwnedHandle::adopt(target))
}

/// Duplicate a handle into another process with an explicit inheritance flag.
///
/// The broker path needs `bInheritHandle = TRUE`: the duplicate lives in the broker table as the
/// source for `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`, and that attribute only admits handles a child
/// may inherit. The returned handle belongs to `target_process`, not to this one, so it must be
/// released with [`close_remote_handle`] rather than `CloseHandle`.
pub fn duplicate_handle_into(
    source: Handle,
    target_process: Handle,
    inherit: bool,
    options: u32,
) -> Win32Result<Handle> {
    let mut target = Handle::NULL;
    let ok = unsafe {
        sys::kernel32::DuplicateHandle(
            sys::current_process(),
            source,
            target_process,
            &mut target,
            0,
            if inherit { sys::TRUE } else { sys::FALSE },
            options,
        )
    };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(target)
}

/// Close one handle that lives in another process handle table.
///
/// `DuplicateHandle` with `DUPLICATE_CLOSE_SOURCE` is the documented way to drop a handle created
/// in a foreign table; the throwaway target the call also produces is closed immediately. A handle
/// that is already gone reports `ERROR_INVALID_HANDLE`, which is treated as success: the caller
/// wants the handle gone, not a report about who removed it first.
pub fn close_remote_handle(target_process: Handle, handle: Handle) -> Win32Result<()> {
    if !handle.is_valid() {
        return Ok(());
    }
    let mut discarded = Handle::NULL;
    let ok = unsafe {
        sys::kernel32::DuplicateHandle(
            target_process,
            handle,
            sys::current_process(),
            &mut discarded,
            0,
            sys::FALSE,
            sys::DUPLICATE_CLOSE_SOURCE,
        )
    };
    if ok == sys::FALSE {
        let error = Win32Error::last_error();
        if error.code == sys::ERROR_INVALID_HANDLE {
            return Ok(());
        }
        return Err(error);
    }
    if discarded.is_valid() {
        unsafe {
            sys::kernel32::CloseHandle(discarded);
        }
    }
    Ok(())
}

/// True when `pid` still names the process object `expected` describes (contract R6).
///
/// A pid is reusable, so every action aimed at a pid - a console control event, a wait, a
/// termination - has to prove it still means the process the caller booked. The comparison covers
/// the kernel sequence number and the creation time; both are stable for one process object and
/// change for a recycled pid. An unreadable identity - the process is gone, or the access is
/// denied - is reported as a mismatch, which makes the caller skip that pid instead of acting on it.
pub fn identity_matches(pid: u32, expected: ProcessIdentity) -> bool {
    if pid == 0 || pid != expected.pid {
        return false;
    }
    match process_identity(pid) {
        Ok(actual) => {
            actual.process_seq == expected.process_seq
                && actual.creation_time_100ns == expected.creation_time_100ns
        }
        Err(_) => false,
    }
}

/// Set handle inheritance flags.
pub fn set_handle_information(handle: Handle, mask: u32, flags: u32) -> Win32Result<()> {
    let ok = unsafe { sys::kernel32::SetHandleInformation(handle, mask, flags) };
    if ok == sys::FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_of_self_matches_pid_and_time() {
        let identity = process_identity(std::process::id()).expect("identity");
        assert_eq!(identity.pid, std::process::id());
        assert!(identity.process_seq > 0);
        let now = sys::FILETIME::now().ticks();
        assert!(identity.creation_time_100ns > 0);
        assert!(identity.creation_time_100ns <= now);
    }

    #[test]
    fn environment_overlay_keeps_existing_values() {
        let mut overlay = BTreeMap::new();
        overlay.insert("WIN_FFI_PROBE".to_string(), "1".to_string());
        overlay.insert("PATH".to_string(), "C:\\probe".to_string());
        let block = EnvironmentBlock::from_overlay(&overlay).expect("environment");
        assert!(block.len() > 2);
        let wide = String::from_utf16_lossy(&block.wide[..block.wide.len() - 2]);
        assert!(wide.contains("WIN_FFI_PROBE=1"));
        assert!(wide.contains("PATH=C:\\probe"));
    }

    #[test]
    fn attribute_list_rejects_empty_lists() {
        let mut list = AttributeList::new(1).expect("attribute list");
        assert!(list.set_job_list(&[]).is_err());
        assert!(list.set_handle_list(&[]).is_err());
        assert!(list.set_handle_list(&[Handle::NULL]).is_err());
        assert!(list.set_job_list(&[Handle::NULL]).is_err());
    }
}
