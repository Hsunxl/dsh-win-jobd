//! Win32 ABI surface: handles, structures, constants, and raw `raw-dylib` imports.
//!
//! Every DLL is bound with `#[link(kind = "raw-dylib")]`, so this crate needs no WinSDK
//! import libraries, no MSVC toolchain and no C compiler. This module stays data-only plus
//! handle-ownership helpers; behaviour lives in the sibling modules (`job`, `process`, `pipe`, ...).
//!
//! One deliberate exception: `winsqlite3.dll` is *not* import-linked. It is loaded at first use
//! with `LoadLibraryExW(.., LOAD_LIBRARY_SEARCH_SYSTEM32)` and its 26 exports are resolved with
//! `GetProcAddress` (see the `winsqlite3` module at the bottom of this file and `crate::sqlite`).
//! A raw-dylib import would let the loader pick the module by search order before the process can
//! prove which file it got.
//!
//! Redline: job-limit constants for breakaway (`JOB_OBJECT_LIMIT_BREAKAWAY_OK`,
//! `JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK`) and `JOB_OBJECT_LIMIT_JOB_TIME` are deliberately
//! absent. Sidecar jobs must never be able to leave their tree, and leases are wall-clock
//! timers instead of job time limits (contract R1/R3).

#![allow(non_snake_case, non_camel_case_types)]

use core::ffi::c_void;
use core::fmt;

use crate::errors::{Win32Error, Win32Result};

/// `BOOL`.
pub type BOOL = i32;
/// `DWORD`.
pub type DWORD = u32;
/// `ULONG`.
pub type ULONG = u32;
/// `WORD`.
pub type WORD = u16;
/// `UINT`.
pub type UINT = u32;
/// `LPVOID`.
pub type LPVOID = *mut c_void;
/// `SIZE_T`.
pub type SIZE_T = usize;

pub const FALSE: BOOL = 0;
pub const TRUE: BOOL = 1;

// ---------------------------------------------------------------- handles ----

/// A Win32 `HANDLE`.
///
/// `INVALID` is `(HANDLE)-1`, which is also the pseudo handle returned by `GetCurrentProcess`,
/// so [`Handle::is_valid`] means "this value may be handed to `CloseHandle`", not "this value
/// refers to a live kernel object".
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Handle(isize);

/// Win32 spelling for [`Handle`].
pub type HANDLE = Handle;

impl Handle {
    /// Null handle.
    pub const NULL: Self = Self(0);
    /// `INVALID_HANDLE_VALUE` (and the current-process pseudo handle).
    pub const INVALID: Self = Self(-1);

    /// Wrap a raw handle value.
    pub const fn new(raw: isize) -> Self {
        Self(raw)
    }

    /// Raw value for FFI.
    pub const fn raw(self) -> isize {
        self.0
    }

    /// True for the null handle.
    pub const fn is_null(self) -> bool {
        self.0 == 0
    }

    /// True when the value may not be closed (`NULL` or `INVALID_HANDLE_VALUE`).
    pub const fn is_invalid(self) -> bool {
        self.0 == 0 || self.0 == -1
    }

    /// Negation of [`Handle::is_invalid`].
    pub const fn is_valid(self) -> bool {
        !self.is_invalid()
    }

    /// Convert a pointer-shaped handle.
    pub fn from_ptr(pointer: *mut c_void) -> Self {
        Self(pointer as isize)
    }

    /// Render as an opaque pointer for FFI.
    pub fn as_ptr(self) -> *mut c_void {
        self.0 as *mut c_void
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 < 0 {
            write!(f, "Handle({})", self.0)
        } else {
            write!(f, "Handle(0x{:X})", self.0)
        }
    }
}

/// An owned handle: closes itself with `CloseHandle` exactly once.
#[derive(Debug)]
pub struct OwnedHandle(Handle);

impl OwnedHandle {
    /// Take ownership of `handle`. The caller must not close it again.
    pub fn adopt(handle: Handle) -> Self {
        Self(handle)
    }

    /// Borrow the raw handle.
    pub fn handle(&self) -> Handle {
        self.0
    }

    /// Raw handle value.
    pub fn raw(&self) -> isize {
        self.0.raw()
    }

    /// True when the wrapped value is closable.
    pub fn is_valid(&self) -> bool {
        self.0.is_valid()
    }

    /// Give up ownership without closing.
    pub fn into_raw(self) -> Handle {
        let handle = self.0;
        core::mem::forget(self);
        handle
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        if self.0.is_valid() {
            unsafe {
                kernel32::CloseHandle(self.0);
            }
        }
    }
}

// ------------------------------------------------------------------- time ----

/// 100ns ticks per second, the unit of `FILETIME` and of timer due times.
pub const TICKS_PER_SECOND: u64 = 10_000_000;
/// 100ns ticks between the `FILETIME` epoch (1601-01-01) and the Unix epoch.
pub const UNIX_EPOCH_AS_TICKS: u64 = 116_444_736_000_000_000;

/// `LARGE_INTEGER`. The union's only meaningful member is `QuadPart`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LARGE_INTEGER {
    /// Signed 64-bit value; negative values mean relative times for waitable timers.
    pub quad_part: i64,
}

impl LARGE_INTEGER {
    /// Construct from the 64-bit value.
    pub const fn new(quad_part: i64) -> Self {
        Self { quad_part }
    }

    /// The 64-bit value.
    pub const fn value(self) -> i64 {
        self.quad_part
    }
}

/// `FILETIME`: 100ns ticks since 1601-01-01 UTC.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FILETIME {
    /// Low 32 bits.
    pub dw_low_date_time: u32,
    /// High 32 bits.
    pub dw_high_date_time: u32,
}

impl FILETIME {
    /// Build from 100ns ticks.
    pub const fn from_ticks(ticks: u64) -> Self {
        Self {
            dw_low_date_time: ticks as u32,
            dw_high_date_time: (ticks >> 32) as u32,
        }
    }

    /// 100ns ticks.
    pub const fn ticks(self) -> u64 {
        (self.dw_low_date_time as u64) | ((self.dw_high_date_time as u64) << 32)
    }

    /// Current UTC system time.
    pub fn now() -> Self {
        let mut out = Self::from_ticks(0);
        unsafe {
            kernel32::GetSystemTimeAsFileTime(&mut out);
        }
        out
    }
}

/// Convert Unix epoch milliseconds to `FILETIME` 100ns ticks.
pub fn ticks_from_unix_ms(unix_ms: i64) -> u64 {
    let ticks = UNIX_EPOCH_AS_TICKS as i128 + (unix_ms as i128) * 10_000;
    ticks.max(0) as u64
}

/// Convert `FILETIME` 100ns ticks to Unix epoch milliseconds.
pub fn unix_ms_from_ticks(ticks: u64) -> i64 {
    ((ticks as i128 - UNIX_EPOCH_AS_TICKS as i128) / 10_000) as i64
}

// ------------------------------------------------------------- structures ----

/// `SECURITY_ATTRIBUTES`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct SECURITY_ATTRIBUTES {
    /// Size of this structure.
    pub n_length: u32,
    /// Self-relative security descriptor, or null for the default DACL.
    pub lp_security_descriptor: *mut c_void,
    /// Non-zero to make the new handle inheritable.
    pub b_inherit_handle: BOOL,
}

impl SECURITY_ATTRIBUTES {
    /// Build a descriptor block with the correct `nLength`.
    pub fn new(descriptor: *mut c_void, inherit: bool) -> Self {
        Self {
            n_length: core::mem::size_of::<Self>() as u32,
            lp_security_descriptor: descriptor,
            b_inherit_handle: if inherit { TRUE } else { FALSE },
        }
    }
}

/// `COORD`, used for pseudo console size.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct COORD {
    /// Columns.
    pub x: i16,
    /// Rows.
    pub y: i16,
}

/// `STARTUPINFOW`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct STARTUPINFOW {
    /// Size of the structure actually passed to `CreateProcessW`.
    pub cb: u32,
    /// Reserved.
    pub lp_reserved: *mut u16,
    /// Desktop name.
    pub lp_desktop: *mut u16,
    /// Window title.
    pub lp_title: *mut u16,
    /// Window x.
    pub dw_x: u32,
    /// Window y.
    pub dw_y: u32,
    /// Window width.
    pub dw_x_size: u32,
    /// Window height.
    pub dw_y_size: u32,
    /// Buffer width in characters.
    pub dw_x_count_chars: u32,
    /// Buffer height in characters.
    pub dw_y_count_chars: u32,
    /// Console fill attribute.
    pub dw_fill_attribute: u32,
    /// `STARTF_*` flags.
    pub dw_flags: u32,
    /// Show window command.
    pub w_show_window: u16,
    /// Reserved.
    pub cb_reserved2: u16,
    /// Reserved.
    pub lp_reserved2: *mut u8,
    /// Standard input handle.
    pub h_std_input: Handle,
    /// Standard output handle.
    pub h_std_output: Handle,
    /// Standard error handle.
    pub h_std_error: Handle,
}

impl STARTUPINFOW {
    /// Zeroed structure with `cb` set for `STARTUPINFOW`.
    pub fn new() -> Self {
        Self {
            cb: core::mem::size_of::<Self>() as u32,
            lp_reserved: core::ptr::null_mut(),
            lp_desktop: core::ptr::null_mut(),
            lp_title: core::ptr::null_mut(),
            dw_x: 0,
            dw_y: 0,
            dw_x_size: 0,
            dw_y_size: 0,
            dw_x_count_chars: 0,
            dw_y_count_chars: 0,
            dw_fill_attribute: 0,
            dw_flags: 0,
            w_show_window: 0,
            cb_reserved2: 0,
            lp_reserved2: core::ptr::null_mut(),
            h_std_input: Handle::NULL,
            h_std_output: Handle::NULL,
            h_std_error: Handle::NULL,
        }
    }
}

impl Default for STARTUPINFOW {
    fn default() -> Self {
        Self::new()
    }
}

/// `STARTUPINFOEXW`: `STARTUPINFOW` plus an attribute list.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct STARTUPINFOEXW {
    /// Base structure; `cb` must cover the whole `STARTUPINFOEXW`.
    pub StartupInfo: STARTUPINFOW,
    /// Opaque attribute list from `InitializeProcThreadAttributeList`.
    pub lpAttributeList: *mut c_void,
}

impl STARTUPINFOEXW {
    /// Zeroed structure with `cb` set for `STARTUPINFOEXW`.
    pub fn new() -> Self {
        let mut info = STARTUPINFOW::new();
        info.cb = core::mem::size_of::<Self>() as u32;
        Self {
            StartupInfo: info,
            lpAttributeList: core::ptr::null_mut(),
        }
    }
}

impl Default for STARTUPINFOEXW {
    fn default() -> Self {
        Self::new()
    }
}

/// `PROCESS_INFORMATION`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PROCESS_INFORMATION {
    /// New process handle (full access).
    pub h_process: Handle,
    /// New thread handle (full access).
    pub h_thread: Handle,
    /// Process id.
    pub dw_process_id: u32,
    /// Thread id.
    pub dw_thread_id: u32,
}

impl PROCESS_INFORMATION {
    /// All-zero structure.
    pub fn new() -> Self {
        Self {
            h_process: Handle::NULL,
            h_thread: Handle::NULL,
            dw_process_id: 0,
            dw_thread_id: 0,
        }
    }
}

impl Default for PROCESS_INFORMATION {
    fn default() -> Self {
        Self::new()
    }
}

/// `OVERLAPPED`. The `Offset`/`OffsetHigh` union member is modelled as one `u64` (little endian).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct OVERLAPPED {
    /// Internal status.
    pub internal: usize,
    /// Internal status, high part.
    pub internal_high: usize,
    /// File offset or user pointer.
    pub offset: u64,
    /// Manual-reset event, or null when the completion port signals completion.
    pub h_event: Handle,
}

impl OVERLAPPED {
    /// Zeroed overlapped block without an event.
    pub fn new() -> Self {
        Self {
            internal: 0,
            internal_high: 0,
            offset: 0,
            h_event: Handle::NULL,
        }
    }

    /// Overlapped block that signals `event` on completion.
    pub fn with_event(event: Handle) -> Self {
        let mut overlapped = Self::new();
        overlapped.h_event = event;
        overlapped
    }

    /// Set the 64-bit file offset.
    pub fn set_offset(&mut self, offset: u64) {
        self.offset = offset;
    }

    /// Current 64-bit file offset.
    pub fn offset_value(&self) -> u64 {
        self.offset
    }
}

impl Default for OVERLAPPED {
    fn default() -> Self {
        Self::new()
    }
}

/// `IO_COUNTERS`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IO_COUNTERS {
    /// Read operations.
    pub ReadOperationCount: u64,
    /// Write operations.
    pub WriteOperationCount: u64,
    /// Other operations.
    pub OtherOperationCount: u64,
    /// Bytes read.
    pub ReadTransferCount: u64,
    /// Bytes written.
    pub WriteTransferCount: u64,
    /// Other bytes.
    pub OtherTransferCount: u64,
}

/// `JOBOBJECT_BASIC_LIMIT_INFORMATION`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct JOBOBJECT_BASIC_LIMIT_INFORMATION {
    /// Per-process user time limit (unused).
    pub PerProcessUserTimeLimit: i64,
    /// Per-job user time limit (redline R1: never set).
    pub PerJobUserTimeLimit: i64,
    /// `JOB_OBJECT_LIMIT_*` flags.
    pub LimitFlags: u32,
    /// Minimum working set.
    pub MinimumWorkingSetSize: usize,
    /// Maximum working set.
    pub MaximumWorkingSetSize: usize,
    /// Active process limit.
    pub ActiveProcessLimit: u32,
    /// Affinity mask.
    pub Affinity: usize,
    /// Priority class.
    pub PriorityClass: u32,
    /// Scheduling class.
    pub SchedulingClass: u32,
}

impl JOBOBJECT_BASIC_LIMIT_INFORMATION {
    /// All-zero limits.
    pub fn new() -> Self {
        Self {
            PerProcessUserTimeLimit: 0,
            PerJobUserTimeLimit: 0,
            LimitFlags: 0,
            MinimumWorkingSetSize: 0,
            MaximumWorkingSetSize: 0,
            ActiveProcessLimit: 0,
            Affinity: 0,
            PriorityClass: 0,
            SchedulingClass: 0,
        }
    }
}

impl Default for JOBOBJECT_BASIC_LIMIT_INFORMATION {
    fn default() -> Self {
        Self::new()
    }
}

/// `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` (information class 9).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
    /// Base limits.
    pub BasicLimitInformation: JOBOBJECT_BASIC_LIMIT_INFORMATION,
    /// I/O counters, written on query only.
    pub IoInfo: IO_COUNTERS,
    /// Per-process committed memory cap.
    pub ProcessMemoryLimit: usize,
    /// Whole-job committed memory cap.
    pub JobMemoryLimit: usize,
    /// Peak per-process memory.
    pub PeakProcessMemoryUsed: usize,
    /// Peak job memory.
    pub PeakJobMemoryUsed: usize,
}

impl JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
    /// All-zero limits.
    pub fn new() -> Self {
        Self {
            BasicLimitInformation: JOBOBJECT_BASIC_LIMIT_INFORMATION::new(),
            IoInfo: IO_COUNTERS::default(),
            ProcessMemoryLimit: 0,
            JobMemoryLimit: 0,
            PeakProcessMemoryUsed: 0,
            PeakJobMemoryUsed: 0,
        }
    }
}

impl Default for JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
    fn default() -> Self {
        Self::new()
    }
}

/// `JOBOBJECT_BASIC_ACCOUNTING_INFORMATION` (information class 1).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JOBOBJECT_BASIC_ACCOUNTING_INFORMATION {
    /// Total user time.
    pub TotalUserTime: i64,
    /// Total kernel time.
    pub TotalKernelTime: i64,
    /// User time in this accounting period.
    pub ThisPeriodTotalUserTime: i64,
    /// Kernel time in this accounting period.
    pub ThisPeriodTotalKernelTime: i64,
    /// Page faults.
    pub TotalPageFaultCount: u32,
    /// Processes ever created in the job.
    pub TotalProcesses: u32,
    /// Processes currently alive in the job.
    pub ActiveProcesses: u32,
    /// Processes that terminated.
    pub TotalTerminatedProcesses: u32,
}

/// `JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION` (information class 8).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION {
    /// Counters.
    pub BasicInfo: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    /// I/O counters.
    pub IoInfo: IO_COUNTERS,
}

/// `JOBOBJECT_CPU_RATE_CONTROL_INFORMATION` (information class 15).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JOBOBJECT_CPU_RATE_CONTROL_INFORMATION {
    /// `JOB_OBJECT_CPU_RATE_CONTROL_*` flags.
    pub ControlFlags: u32,
    /// Rate in hundredths of a percent (`5000` == 50%).
    pub CpuRate: u32,
}

/// `JOBOBJECT_ASSOCIATE_COMPLETION_PORT` (information class 7).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
    /// Completion key echoed for every job message.
    pub CompletionKey: usize,
    /// Target completion port.
    pub CompletionPort: Handle,
}

/// `MIB_TCPROW_OWNER_PID`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MIB_TCPROW_OWNER_PID {
    /// `MIB_TCP_STATE_*`.
    pub dwState: u32,
    /// Local IPv4 address, network byte order.
    pub dwLocalAddr: u32,
    /// Local port, network byte order in the low 16 bits.
    pub dwLocalPort: u32,
    /// Remote IPv4 address, network byte order.
    pub dwRemoteAddr: u32,
    /// Remote port, network byte order in the low 16 bits.
    pub dwRemotePort: u32,
    /// Owning process id.
    pub dwOwningPid: u32,
}

/// `PROCESS_BASIC_INFORMATION` (`NtQueryInformationProcess` class 0).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PROCESS_BASIC_INFORMATION {
    /// Exit status.
    pub ExitStatus: i32,
    /// PEB address.
    pub PebBaseAddress: usize,
    /// Affinity mask.
    pub AffinityMask: usize,
    /// Base priority.
    pub BasePriority: i32,
    /// Unique process id.
    pub UniqueProcessId: usize,
    /// Parent process id.
    pub InheritedFromUniqueProcessId: usize,
}

/// `SYSTEM_HANDLE_TABLE_ENTRY_INFO_EX`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SYSTEM_HANDLE_TABLE_ENTRY_INFO_EX {
    /// Object address (kernel pointer).
    pub Object: usize,
    /// Owning process id.
    pub UniqueProcessId: usize,
    /// Handle value in the owning process.
    pub HandleValue: usize,
    /// Granted access mask.
    pub GrantedAccess: u32,
    /// Back trace index.
    pub CreatorBackTraceIndex: u16,
    /// Object type index.
    pub ObjectTypeIndex: u16,
    /// Handle attributes.
    pub HandleAttributes: u32,
    /// Reserved.
    pub Reserved: u32,
}

/// `SYSTEM_HANDLE_INFORMATION_EX` header; `Handles` is variable length.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SYSTEM_HANDLE_INFORMATION_EX {
    /// Number of entries that follow.
    pub NumberOfHandles: usize,
    /// Reserved.
    pub Reserved: usize,
    /// First entry; read `NumberOfHandles` entries from this address.
    pub Handles: [SYSTEM_HANDLE_TABLE_ENTRY_INFO_EX; 1],
}

/// `UNICODE_STRING`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UNICODE_STRING {
    /// Length in bytes (without terminator).
    pub Length: u16,
    /// Capacity in bytes.
    pub MaximumLength: u16,
    /// UTF-16 buffer, not NUL terminated when `Length` excludes it.
    pub Buffer: *mut u16,
}

/// `OBJECT_BASIC_INFORMATION` (`NtQueryObject` class 0).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OBJECT_BASIC_INFORMATION {
    /// Object attributes.
    pub Attributes: u32,
    /// Granted access.
    pub GrantedAccess: u32,
    /// Handle count.
    pub HandleCount: u32,
    /// Pointer count.
    pub PointerCount: u32,
    /// Reserved.
    pub Reserved: [u32; 10],
}

/// `OBJECT_NAME_INFORMATION` (`NtQueryObject` class 1); the name follows the header.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OBJECT_NAME_INFORMATION {
    /// Object name.
    pub Name: UNICODE_STRING,
}

// ---------------------------------------------------------------- job ----

/// `JobObjectBasicAccountingInformation`.
pub const JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION: u32 = 1;
/// `JobObjectBasicLimitInformation`.
pub const JOB_OBJECT_BASIC_LIMIT_INFORMATION: u32 = 2;
/// `JobObjectBasicProcessIdList`.
pub const JOB_OBJECT_BASIC_PROCESS_ID_LIST: u32 = 3;
/// `JobObjectAssociateCompletionPortInformation`; required to bind a job to an IOCP (R2).
pub const JOB_OBJECT_ASSOCIATE_COMPLETION_PORT_INFORMATION: u32 = 7;
/// `JobObjectBasicAndIoAccountingInformation`.
pub const JOB_OBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION: u32 = 8;
/// `JobObjectExtendedLimitInformation`.
pub const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: u32 = 9;
/// `JobObjectCpuRateControlInformation`.
pub const JOB_OBJECT_CPU_RATE_CONTROL_INFORMATION: u32 = 15;

/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`; closes the tree when the last job handle dies.
pub const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
/// `JOB_OBJECT_LIMIT_JOB_MEMORY`; only set when a job memory cap is configured.
pub const JOB_OBJECT_LIMIT_JOB_MEMORY: u32 = 0x0000_0200;
/// `JOB_OBJECT_LIMIT_PROCESS_MEMORY`.
pub const JOB_OBJECT_LIMIT_PROCESS_MEMORY: u32 = 0x0000_0100;
/// `JOB_OBJECT_LIMIT_ACTIVE_PROCESS`.
pub const JOB_OBJECT_LIMIT_ACTIVE_PROCESS: u32 = 0x0000_0008;
/// `JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION`.
pub const JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION: u32 = 0x0000_0400;
/// `JOB_OBJECT_LIMIT_WORKINGSET`.
pub const JOB_OBJECT_LIMIT_WORKINGSET: u32 = 0x0000_0001;
/// `JOB_OBJECT_LIMIT_BREAKAWAY_OK` is intentionally not defined (contract R3).

/// `JOB_OBJECT_CPU_RATE_CONTROL_ENABLE`.
pub const JOB_OBJECT_CPU_RATE_CONTROL_ENABLE: u32 = 0x1;
/// `JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP`.
pub const JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP: u32 = 0x4;
/// `JOB_OBJECT_CPU_RATE_CONTROL_WEIGHT_BASED`.
pub const JOB_OBJECT_CPU_RATE_CONTROL_WEIGHT_BASED: u32 = 0x2;
/// `JOB_OBJECT_CPU_RATE_CONTROL_NOTIFY`.
pub const JOB_OBJECT_CPU_RATE_CONTROL_NOTIFY: u32 = 0x8;

/// `JOB_OBJECT_MSG_END_OF_JOB_TIME`.
pub const JOB_OBJECT_MSG_END_OF_JOB_TIME: usize = 1;
/// `JOB_OBJECT_MSG_END_OF_PROCESS_TIME`.
pub const JOB_OBJECT_MSG_END_OF_PROCESS_TIME: usize = 2;
/// `JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT`.
pub const JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT: usize = 3;
/// `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`: the tree is empty (R2 wait condition).
pub const JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO: usize = 4;
/// `JOB_OBJECT_MSG_NEW_PROCESS`.
pub const JOB_OBJECT_MSG_NEW_PROCESS: usize = 6;
/// `JOB_OBJECT_MSG_EXIT_PROCESS`.
pub const JOB_OBJECT_MSG_EXIT_PROCESS: usize = 7;
/// `JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS`.
pub const JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS: usize = 8;
/// `JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT`.
pub const JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT: usize = 9;
/// `JOB_OBJECT_MSG_JOB_MEMORY_LIMIT`.
pub const JOB_OBJECT_MSG_JOB_MEMORY_LIMIT: usize = 10;

// ------------------------------------------------------------ processes ----

/// `PROCESS_TERMINATE`.
pub const PROCESS_TERMINATE: u32 = 0x0001;
/// `PROCESS_CREATE_THREAD`.
pub const PROCESS_CREATE_THREAD: u32 = 0x0002;
/// `PROCESS_SET_QUOTA`.
pub const PROCESS_SET_QUOTA: u32 = 0x0100;
/// `PROCESS_SET_INFORMATION`.
pub const PROCESS_SET_INFORMATION: u32 = 0x0200;
/// `PROCESS_QUERY_INFORMATION`.
pub const PROCESS_QUERY_INFORMATION: u32 = 0x0400;
/// `PROCESS_SUSPEND_RESUME`.
pub const PROCESS_SUSPEND_RESUME: u32 = 0x0800;
/// `PROCESS_QUERY_LIMITED_INFORMATION`; enough for identity queries and exit codes.
pub const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
/// `SYNCHRONIZE`.
pub const SYNCHRONIZE: u32 = 0x0010_0000;
/// `PROCESS_ALL_ACCESS` on x64.
pub const PROCESS_ALL_ACCESS: u32 = 0x001F_FFFF;

/// `CREATE_SUSPENDED`.
pub const CREATE_SUSPENDED: u32 = 0x0000_0004;
/// `DETACHED_PROCESS`.
pub const DETACHED_PROCESS: u32 = 0x0000_0008;
/// `CREATE_NEW_CONSOLE`.
pub const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;
/// `CREATE_NEW_PROCESS_GROUP`.
pub const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
/// `CREATE_UNICODE_ENVIRONMENT`.
pub const CREATE_UNICODE_ENVIRONMENT: u32 = 0x0000_0400;
/// `EXTENDED_STARTUPINFO_PRESENT`.
pub const EXTENDED_STARTUPINFO_PRESENT: u32 = 0x0008_0000;
/// `CREATE_NO_WINDOW`.
pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;
/// `CREATE_DEFAULT_ERROR_MODE`.
pub const CREATE_DEFAULT_ERROR_MODE: u32 = 0x0400_0000;

/// `STARTF_USESHOWWINDOW`.
pub const STARTF_USESHOWWINDOW: u32 = 0x0000_0001;
/// `STARTF_USESTDHANDLES`.
pub const STARTF_USESTDHANDLES: u32 = 0x0000_0100;
/// `SW_HIDE`.
pub const SW_HIDE: u16 = 0;

/// `PROC_THREAD_ATTRIBUTE_PARENT_PROCESS`.
pub const PROC_THREAD_ATTRIBUTE_PARENT_PROCESS: usize = 0x0002_0000;
/// `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`.
pub const PROC_THREAD_ATTRIBUTE_HANDLE_LIST: usize = 0x0002_0002;
/// `PROC_THREAD_ATTRIBUTE_JOB_LIST`.
pub const PROC_THREAD_ATTRIBUTE_JOB_LIST: usize = 0x0002_000D;
/// `PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE`.
pub const PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE: usize = 0x0002_0016;

/// `HANDLE_FLAG_INHERIT`.
pub const HANDLE_FLAG_INHERIT: u32 = 0x1;
/// `HANDLE_FLAG_PROTECT_FROM_CLOSE`.
pub const HANDLE_FLAG_PROTECT_FROM_CLOSE: u32 = 0x2;
/// `DUPLICATE_CLOSE_SOURCE`.
pub const DUPLICATE_CLOSE_SOURCE: u32 = 0x1;
/// `DUPLICATE_SAME_ACCESS`.
pub const DUPLICATE_SAME_ACCESS: u32 = 0x2;
/// `PROCESS_DUP_HANDLE`: required to duplicate a handle into another process.
pub const PROCESS_DUP_HANDLE: u32 = 0x0040;

/// `LOAD_LIBRARY_SEARCH_SYSTEM32`: search only `%SystemRoot%\\System32` for a bare module name.
///
/// The value is only honoured while the module search policy accepts explicit flags; the SQLite
/// load treats a load that does not end up in `System32` as a failure rather than retrying without
/// the flag.
pub const LOAD_LIBRARY_SEARCH_SYSTEM32: u32 = 0x0000_0800;
/// `ERROR_MOD_NOT_FOUND`.
pub const ERROR_MOD_NOT_FOUND: u32 = 126;
/// `ERROR_PROC_NOT_FOUND`.
pub const ERROR_PROC_NOT_FOUND: u32 = 127;

/// `WAIT_OBJECT_0`.
pub const WAIT_OBJECT_0: u32 = 0;
/// `WAIT_ABANDONED_0`.
pub const WAIT_ABANDONED_0: u32 = 0x80;
/// `WAIT_TIMEOUT`.
pub const WAIT_TIMEOUT: u32 = 258;
/// `WAIT_FAILED`.
pub const WAIT_FAILED: u32 = 0xFFFF_FFFF;
/// `INFINITE`.
pub const INFINITE: u32 = 0xFFFF_FFFF;
/// `STILL_ACTIVE`, returned by `GetExitCodeProcess` while the process runs.
pub const STILL_ACTIVE: u32 = 259;
/// `MAXIMUM_WAIT_OBJECTS`.
pub const MAXIMUM_WAIT_OBJECTS: usize = 64;

/// Outcome of a wait on kernel handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    /// The object (or all objects) is signaled; carries the index for multiple waits.
    Signaled(usize),
    /// A mutex was abandoned; carries the index for multiple waits.
    Abandoned(usize),
    /// The timeout elapsed.
    Timeout,
}

// -------------------------------------------------------------- pipes ----

/// `PIPE_ACCESS_INBOUND`.
pub const PIPE_ACCESS_INBOUND: u32 = 0x1;
/// `PIPE_ACCESS_OUTBOUND`.
pub const PIPE_ACCESS_OUTBOUND: u32 = 0x2;
/// `PIPE_ACCESS_DUPLEX`.
pub const PIPE_ACCESS_DUPLEX: u32 = 0x3;
/// `FILE_FLAG_FIRST_PIPE_INSTANCE`.
pub const FILE_FLAG_FIRST_PIPE_INSTANCE: u32 = 0x0008_0000;
/// `FILE_FLAG_OVERLAPPED`.
pub const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
/// `PIPE_TYPE_BYTE`.
pub const PIPE_TYPE_BYTE: u32 = 0x0;
/// `PIPE_TYPE_MESSAGE`.
pub const PIPE_TYPE_MESSAGE: u32 = 0x4;
/// `PIPE_READMODE_BYTE`.
pub const PIPE_READMODE_BYTE: u32 = 0x0;
/// `PIPE_READMODE_MESSAGE`.
pub const PIPE_READMODE_MESSAGE: u32 = 0x2;
/// `PIPE_WAIT`.
pub const PIPE_WAIT: u32 = 0x0;
/// `PIPE_NOWAIT`.
pub const PIPE_NOWAIT: u32 = 0x1;
/// `PIPE_ACCEPT_REMOTE_CLIENTS`.
pub const PIPE_ACCEPT_REMOTE_CLIENTS: u32 = 0x0;
/// `PIPE_REJECT_REMOTE_CLIENTS`.
pub const PIPE_REJECT_REMOTE_CLIENTS: u32 = 0x8;
/// `PIPE_UNLIMITED_INSTANCES`.
pub const PIPE_UNLIMITED_INSTANCES: u32 = 255;

/// `GENERIC_READ`.
pub const GENERIC_READ: u32 = 0x8000_0000;
/// `GENERIC_WRITE`.
pub const GENERIC_WRITE: u32 = 0x4000_0000;
/// `FILE_SHARE_READ`.
pub const FILE_SHARE_READ: u32 = 0x1;
/// `FILE_SHARE_WRITE`.
pub const FILE_SHARE_WRITE: u32 = 0x2;
/// `FILE_SHARE_DELETE`.
pub const FILE_SHARE_DELETE: u32 = 0x4;
/// `CREATE_NEW`.
pub const CREATE_NEW: u32 = 1;
/// `CREATE_ALWAYS`.
pub const CREATE_ALWAYS: u32 = 2;
/// `OPEN_EXISTING`.
pub const OPEN_EXISTING: u32 = 3;
/// `OPEN_ALWAYS`.
pub const OPEN_ALWAYS: u32 = 4;
/// `TRUNCATE_EXISTING`.
pub const TRUNCATE_EXISTING: u32 = 5;
/// `FILE_ATTRIBUTE_NORMAL`.
pub const FILE_ATTRIBUTE_NORMAL: u32 = 0x80;
/// `FILE_BEGIN`.
pub const FILE_BEGIN: u32 = 0;
/// `FILE_CURRENT`.
pub const FILE_CURRENT: u32 = 1;
/// `FILE_END`.
pub const FILE_END: u32 = 2;

/// `ERROR_SUCCESS`.
pub const ERROR_SUCCESS: u32 = 0;
/// `ERROR_FILE_NOT_FOUND`.
pub const ERROR_FILE_NOT_FOUND: u32 = 2;
/// `ERROR_ACCESS_DENIED`.
pub const ERROR_ACCESS_DENIED: u32 = 5;
/// `ERROR_INVALID_HANDLE`.
pub const ERROR_INVALID_HANDLE: u32 = 6;
/// `ERROR_HANDLE_EOF`.
pub const ERROR_HANDLE_EOF: u32 = 38;
/// `ERROR_INVALID_PARAMETER`.
pub const ERROR_INVALID_PARAMETER: u32 = 87;
/// `ERROR_BROKEN_PIPE`.
pub const ERROR_BROKEN_PIPE: u32 = 109;
/// `ERROR_CALL_NOT_IMPLEMENTED`.
pub const ERROR_CALL_NOT_IMPLEMENTED: u32 = 120;
/// `ERROR_INSUFFICIENT_BUFFER`.
pub const ERROR_INSUFFICIENT_BUFFER: u32 = 122;
/// `ERROR_ALREADY_EXISTS`.
pub const ERROR_ALREADY_EXISTS: u32 = 183;
/// `ERROR_PIPE_BUSY`.
pub const ERROR_PIPE_BUSY: u32 = 231;
/// `ERROR_NO_DATA`.
pub const ERROR_NO_DATA: u32 = 232;
/// `ERROR_PIPE_NOT_CONNECTED`.
pub const ERROR_PIPE_NOT_CONNECTED: u32 = 233;
/// `ERROR_MORE_DATA`.
pub const ERROR_MORE_DATA: u32 = 234;
/// `ERROR_PIPE_CONNECTED`.
pub const ERROR_PIPE_CONNECTED: u32 = 535;
/// `ERROR_ABANDONED_WAIT_0`.
pub const ERROR_ABANDONED_WAIT_0: u32 = 735;
/// `ERROR_OPERATION_ABORTED`.
pub const ERROR_OPERATION_ABORTED: u32 = 995;
/// `ERROR_IO_INCOMPLETE`.
pub const ERROR_IO_INCOMPLETE: u32 = 996;
/// `ERROR_IO_PENDING`.
pub const ERROR_IO_PENDING: u32 = 997;
/// `ERROR_NOT_FOUND`.
pub const ERROR_NOT_FOUND: u32 = 1168;
/// `ERROR_TIMEOUT`.
pub const ERROR_TIMEOUT: u32 = 1460;

// -------------------------------------------------------------- console ----

/// `STD_INPUT_HANDLE`.
pub const STD_INPUT_HANDLE: u32 = -10i32 as u32;
/// `STD_OUTPUT_HANDLE`.
pub const STD_OUTPUT_HANDLE: u32 = -11i32 as u32;
/// `STD_ERROR_HANDLE`.
pub const STD_ERROR_HANDLE: u32 = -12i32 as u32;
/// `ENABLE_ECHO_INPUT` (console input mode bit).
pub const ENABLE_ECHO_INPUT: u32 = 0x0004;
/// `CTRL_C_EVENT`; never sent to a non-zero process group by this crate (R4).
pub const CTRL_C_EVENT: u32 = 0;
/// `CTRL_BREAK_EVENT`; the pipe-mode interrupt (R4).
pub const CTRL_BREAK_EVENT: u32 = 1;
/// `CTRL_CLOSE_EVENT`.
pub const CTRL_CLOSE_EVENT: u32 = 2;
/// `CTRL_LOGOFF_EVENT`.
pub const CTRL_LOGOFF_EVENT: u32 = 5;
/// `CTRL_SHUTDOWN_EVENT`.
pub const CTRL_SHUTDOWN_EVENT: u32 = 6;
/// `PSEUDOCONSOLE_INHERIT_CURSOR`.
pub const PSEUDOCONSOLE_INHERIT_CURSOR: u32 = 0x1;

// ---------------------------------------------------------------- ntdll ----

/// `ProcessBasicInformation`.
pub const PROCESS_BASIC_INFORMATION_CLASS: u32 = 0;
/// `ProcessSequenceNumber`; returns a `ULONGLONG` and requires an 8-byte buffer.
pub const PROCESS_SEQUENCE_NUMBER_CLASS: u32 = 92;
/// `SystemExtendedHandleInformation`.
pub const SYSTEM_EXTENDED_HANDLE_INFORMATION: u32 = 0x40;
/// `ObjectBasicInformation`.
pub const OBJECT_BASIC_INFORMATION_CLASS: u32 = 0;
/// `ObjectNameInformation`.
pub const OBJECT_NAME_INFORMATION_CLASS: u32 = 1;
/// `ObjectTypeInformation`.
pub const OBJECT_TYPE_INFORMATION_CLASS: u32 = 2;

/// `STATUS_SUCCESS`.
pub const STATUS_SUCCESS: i32 = 0x0000_0000;
/// `STATUS_INVALID_INFO_CLASS`.
pub const STATUS_INVALID_INFO_CLASS: i32 = 0xC000_0003u32 as i32;
/// `STATUS_INFO_LENGTH_MISMATCH`.
pub const STATUS_INFO_LENGTH_MISMATCH: i32 = 0xC000_0004u32 as i32;
/// `STATUS_BUFFER_OVERFLOW`.
pub const STATUS_BUFFER_OVERFLOW: i32 = 0x8000_0005u32 as i32;
/// `STATUS_BUFFER_TOO_SMALL`.
pub const STATUS_BUFFER_TOO_SMALL: i32 = 0xC000_0023u32 as i32;

// ---------------------------------------------------------------- token ----

/// `TOKEN_QUERY`.
pub const TOKEN_QUERY: u32 = 0x0008;
/// `TOKEN_DUPLICATE`.
pub const TOKEN_DUPLICATE: u32 = 0x0002;
/// `TOKEN_ASSIGN_PRIMARY`.
pub const TOKEN_ASSIGN_PRIMARY: u32 = 0x0001;
/// `TOKEN_ALL_ACCESS`.
pub const TOKEN_ALL_ACCESS: u32 = 0x000F_01FF;
/// `MAXIMUM_ALLOWED`.
pub const MAXIMUM_ALLOWED: u32 = 0x0200_0000;
/// `TokenUser`.
pub const TOKEN_USER_CLASS: u32 = 1;
/// `SDDL_REVISION_1`.
pub const SDDL_REVISION_1: u32 = 1;

// ------------------------------------------------------------------ wct ----

/// `WCT_MAX_NODE_COUNT`.
pub const WCT_MAX_NODE_COUNT: usize = 16;
/// `WCT_OBJNAME_LENGTH`.
pub const WCT_OBJNAME_LENGTH: usize = 128;
/// `WCT_OUT_OF_PROC_FLAG`.
pub const WCT_OUT_OF_PROC_FLAG: u32 = 0x1;
/// `WCT_OUT_OF_PROC_COM_FLAG`.
pub const WCT_OUT_OF_PROC_COM_FLAG: u32 = 0x2;
/// `WCT_OUT_OF_PROC_CS_FLAG`.
pub const WCT_OUT_OF_PROC_CS_FLAG: u32 = 0x4;
/// `WCT_NETWORK_IO_FLAG`.
pub const WCT_NETWORK_IO_FLAG: u32 = 0x8;
/// `WCT_ASYNC_OPEN_FLAG`.
pub const WCT_ASYNC_OPEN_FLAG: u32 = 0x1;
/// `WCTP_OPEN_ALL_FLAGS`.
pub const WCTP_OPEN_ALL_FLAGS: u32 = WCT_ASYNC_OPEN_FLAG;
/// `WCTP_GETINFO_ALL_FLAGS`.
pub const WCTP_GETINFO_ALL_FLAGS: u32 = WCT_OUT_OF_PROC_FLAG | WCT_OUT_OF_PROC_COM_FLAG | WCT_OUT_OF_PROC_CS_FLAG;

/// `WCT_OBJECT_TYPE` values.
pub const WCT_CRITICAL_SECTION_TYPE: u32 = 1;
/// `WctSendMessageType`.
pub const WCT_SEND_MESSAGE_TYPE: u32 = 2;
/// `WctMutexType`.
pub const WCT_MUTEX_TYPE: u32 = 3;
/// `WctAlpcType`.
pub const WCT_ALPC_TYPE: u32 = 4;
/// `WctComType`.
pub const WCT_COM_TYPE: u32 = 5;
/// `WctThreadWaitType`.
pub const WCT_THREAD_WAIT_TYPE: u32 = 6;
/// `WctProcessWaitType`.
pub const WCT_PROCESS_WAIT_TYPE: u32 = 7;
/// `WctThreadType`.
pub const WCT_THREAD_TYPE: u32 = 8;
/// `WctComActivationType`.
pub const WCT_COM_ACTIVATION_TYPE: u32 = 9;
/// `WctUnknownType`.
pub const WCT_UNKNOWN_TYPE: u32 = 10;
/// `WctSocketIoType`.
pub const WCT_SOCKET_IO_TYPE: u32 = 11;
/// `WctSmbIoType`.
pub const WCT_SMB_IO_TYPE: u32 = 12;

/// `WCT_OBJECT_STATUS` values.
pub const WCT_STATUS_NO_ACCESS: u32 = 1;
/// `WctStatusRunning`.
pub const WCT_STATUS_RUNNING: u32 = 2;
/// `WctStatusBlocked`.
pub const WCT_STATUS_BLOCKED: u32 = 3;
/// `WctStatusPidOnly`.
pub const WCT_STATUS_PID_ONLY: u32 = 4;
/// `WctStatusPidOnlyRpcss`.
pub const WCT_STATUS_PID_ONLY_RPCSS: u32 = 5;
/// `WctStatusOwned`.
pub const WCT_STATUS_OWNED: u32 = 6;
/// `WctStatusNotOwned`.
pub const WCT_STATUS_NOT_OWNED: u32 = 7;
/// `WctStatusAbandoned`.
pub const WCT_STATUS_ABANDONED: u32 = 8;
/// `WctStatusUnknown`.
pub const WCT_STATUS_UNKNOWN: u32 = 9;
/// `WctStatusError`.
pub const WCT_STATUS_ERROR: u32 = 10;

/// Lock-object branch of `WAITCHAIN_NODE_INFO`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct WAITCHAIN_LOCK_OBJECT {
    /// Object name (empty when unnamed).
    pub ObjectName: [u16; WCT_OBJNAME_LENGTH],
    /// Reserved for future use.
    pub Timeout: LARGE_INTEGER,
    /// Reserved for future use.
    pub Alertable: BOOL,
}

/// Thread-object branch of `WAITCHAIN_NODE_INFO`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WAITCHAIN_THREAD_OBJECT {
    /// Process id.
    pub ProcessId: u32,
    /// Thread id.
    pub ThreadId: u32,
    /// Wait time.
    pub WaitTime: u32,
    /// Context switches.
    pub ContextSwitches: u32,
}

/// The union member of `WAITCHAIN_NODE_INFO`.
#[repr(C)]
#[derive(Clone, Copy)]
pub union WAITCHAIN_NODE_INFO_U {
    /// Populated for lock-like object types.
    pub LockObject: WAITCHAIN_LOCK_OBJECT,
    /// Populated for thread-like object types.
    pub ThreadObject: WAITCHAIN_THREAD_OBJECT,
}

/// `WAITCHAIN_NODE_INFO`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct WAITCHAIN_NODE_INFO {
    /// `WCT_*_TYPE`.
    pub ObjectType: u32,
    /// `WCT_STATUS_*`.
    pub ObjectStatus: u32,
    /// Type-dependent payload.
    pub u: WAITCHAIN_NODE_INFO_U,
}

// ------------------------------------------------------- restart manager ----

/// `CCH_RM_SESSION_KEY`.
pub const CCH_RM_SESSION_KEY: usize = 32;
/// `CCH_RM_MAX_APP_NAME`.
pub const CCH_RM_MAX_APP_NAME: usize = 255;
/// `CCH_RM_MAX_SVC_NAME`.
pub const CCH_RM_MAX_SVC_NAME: usize = 63;
/// `RM_INVALID_SESSION`.
pub const RM_INVALID_SESSION: u32 = u32::MAX;

/// `RM_UNIQUE_PROCESS`: pid plus creation time.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RM_UNIQUE_PROCESS {
    /// Process id.
    pub dwProcessId: u32,
    /// Creation time as returned by `GetProcessTimes`.
    pub ProcessStartTime: FILETIME,
}

/// `RM_PROCESS_INFO`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RM_PROCESS_INFO {
    /// Process identity.
    pub Process: RM_UNIQUE_PROCESS,
    /// Friendly application name.
    pub strAppName: [u16; CCH_RM_MAX_APP_NAME + 1],
    /// Service short name.
    pub strServiceShortName: [u16; CCH_RM_MAX_SVC_NAME + 1],
    /// `RM_APP_TYPE`.
    pub ApplicationType: u32,
    /// `RM_APP_STATUS` bit mask.
    pub AppStatus: u32,
    /// Terminal services session id.
    pub TSSessionId: u32,
    /// Non-zero when the application can be restarted.
    pub bRestartable: BOOL,
}

/// `RmUnknownApp`.
pub const RM_UNKNOWN_APP: u32 = 0;
/// `RmMainWindow`.
pub const RM_MAIN_WINDOW: u32 = 1;
/// `RmOtherWindow`.
pub const RM_OTHER_WINDOW: u32 = 2;
/// `RmService`.
pub const RM_SERVICE: u32 = 3;
/// `RmExplorer`.
pub const RM_EXPLORER: u32 = 4;
/// `RmConsole`.
pub const RM_CONSOLE: u32 = 5;
/// `RmCritical`.
pub const RM_CRITICAL: u32 = 1000;

// --------------------------------------------------------------- socket ----

/// `AF_INET`.
pub const AF_INET: u32 = 2;
/// `TCP_TABLE_OWNER_PID_ALL`.
pub const TCP_TABLE_OWNER_PID_ALL: u32 = 5;
/// `TCP_TABLE_OWNER_PID_LISTENER`.
pub const TCP_TABLE_OWNER_PID_LISTENER: u32 = 3;
/// `MIB_TCP_STATE_LISTEN`.
pub const MIB_TCP_STATE_LISTEN: u32 = 2;

// --------------------------------------------------------------- SQLite ----

/// Opaque `sqlite3` connection.
#[repr(C)]
pub struct sqlite3 {
    _private: [u8; 0],
}

/// Opaque `sqlite3_stmt`.
#[repr(C)]
pub struct sqlite3_stmt {
    _private: [u8; 0],
}

// ------------------------------------------------------- raw-dylib APIs ----

/// `kernel32.dll` imports.
pub mod kernel32 {
    use super::*;

    #[link(name = "kernel32", kind = "raw-dylib")]
    extern "system" {
        /// See <https://learn.microsoft.com/windows/win32/api/processthreadsapi/nf-processthreadsapi-createprocessw>.
        pub fn CreateProcessW(
            lpApplicationName: *const u16,
            lpCommandLine: *mut u16,
            lpProcessAttributes: *const SECURITY_ATTRIBUTES,
            lpThreadAttributes: *const SECURITY_ATTRIBUTES,
            bInheritHandles: BOOL,
            dwCreationFlags: u32,
            lpEnvironment: *const c_void,
            lpCurrentDirectory: *const u16,
            lpStartupInfo: *const STARTUPINFOW,
            lpProcessInformation: *mut PROCESS_INFORMATION,
        ) -> BOOL;
        /// Resume a suspended thread and return its previous suspend count.
        pub fn ResumeThread(hThread: Handle) -> u32;
        /// Terminate a single process.
        pub fn TerminateProcess(hProcess: Handle, uExitCode: u32) -> BOOL;
        /// Exit code, or `STILL_ACTIVE`.
        pub fn GetExitCodeProcess(hProcess: Handle, lpExitCode: *mut u32) -> BOOL;
        /// Open a process with the requested access mask.
        pub fn OpenProcess(dwDesiredAccess: u32, bInheritHandle: BOOL, dwProcessId: u32) -> Handle;
        /// Close one kernel handle.
        pub fn CloseHandle(hObject: Handle) -> BOOL;
        /// Duplicate a handle, optionally across processes.
        pub fn DuplicateHandle(
            hSourceProcessHandle: Handle,
            hSourceHandle: Handle,
            hTargetProcessHandle: Handle,
            lpTargetHandle: *mut Handle,
            dwDesiredAccess: u32,
            bInheritHandle: BOOL,
            dwOptions: u32,
        ) -> BOOL;
        /// Change inheritance/protection bits on a handle.
        pub fn SetHandleInformation(hObject: Handle, dwMask: u32, dwFlags: u32) -> BOOL;
        /// Query a handle's flags; fails when the value is not an open handle of this process.
        pub fn GetHandleInformation(hObject: Handle, lpdwFlags: *mut u32) -> BOOL;
        /// Pseudo handle for this process; never close it.
        pub fn GetCurrentProcess() -> Handle;
        /// Current process id.
        pub fn GetCurrentProcessId() -> u32;
        /// Current thread id.
        pub fn GetCurrentThreadId() -> u32;
        /// Create or open a named job object.
        pub fn CreateJobObjectW(lpJobAttributes: *const SECURITY_ATTRIBUTES, lpName: *const u16) -> Handle;
        /// Add one process to a job.
        pub fn AssignProcessToJobObject(hJob: Handle, hProcess: Handle) -> BOOL;
        /// Set one job information class.
        pub fn SetInformationJobObject(hJob: Handle, JobObjectInformationClass: u32, lpJobObjectInformation: *const c_void, cbJobObjectInformationLength: u32) -> BOOL;
        /// Query one job information class.
        pub fn QueryInformationJobObject(hJob: Handle, JobObjectInformationClass: u32, lpJobObjectInformation: *mut c_void, cbJobObjectInformationLength: u32, lpReturnLength: *mut u32) -> BOOL;
        /// Terminate every process in the job.
        pub fn TerminateJobObject(hJob: Handle, uExitCode: u32) -> BOOL;
        /// Test job membership.
        pub fn IsProcessInJob(ProcessHandle: Handle, JobHandle: Handle, Result: *mut BOOL) -> BOOL;
        /// Create an anonymous pipe.
        pub fn CreatePipe(hReadPipe: *mut Handle, hWritePipe: *mut Handle, lpPipeAttributes: *const SECURITY_ATTRIBUTES, nSize: u32) -> BOOL;
        /// Create one named-pipe instance.
        pub fn CreateNamedPipeW(
            lpName: *const u16,
            dwOpenMode: u32,
            dwPipeMode: u32,
            nMaxInstances: u32,
            nOutBufferSize: u32,
            nInBufferSize: u32,
            nDefaultTimeOut: u32,
            lpSecurityAttributes: *const SECURITY_ATTRIBUTES,
        ) -> Handle;
        /// Wait for a client to connect.
        pub fn ConnectNamedPipe(hNamedPipe: Handle, lpOverlapped: *mut OVERLAPPED) -> BOOL;
        /// Disconnect the current client.
        pub fn DisconnectNamedPipe(hNamedPipe: Handle) -> BOOL;
        /// Read bytes, optionally overlapped.
        pub fn ReadFile(hFile: Handle, lpBuffer: *mut c_void, nNumberOfBytesToRead: u32, lpNumberOfBytesRead: *mut u32, lpOverlapped: *mut OVERLAPPED) -> BOOL;
        pub fn PeekNamedPipe(
            hNamedPipe: Handle,
            lpBuffer: *mut c_void,
            nBufferSize: u32,
            lpBytesRead: *mut u32,
            lpTotalBytesAvail: *mut u32,
            lpBytesLeftThisMessage: *mut u32,
        ) -> BOOL;
        /// Write bytes, optionally overlapped.
        pub fn WriteFile(hFile: Handle, lpBuffer: *const c_void, nNumberOfBytesToWrite: u32, lpNumberOfBytesWritten: *mut u32, lpOverlapped: *mut OVERLAPPED) -> BOOL;
        /// Create or open a file, pipe or device.
        pub fn CreateFileW(
            lpFileName: *const u16,
            dwDesiredAccess: u32,
            dwShareMode: u32,
            lpSecurityAttributes: *const SECURITY_ATTRIBUTES,
            dwCreationDisposition: u32,
            dwFlagsAndAttributes: u32,
            hTemplateFile: Handle,
        ) -> Handle;
        /// Move a file pointer.
        pub fn SetFilePointerEx(hFile: Handle, liDistanceToMove: LARGE_INTEGER, lpNewFilePointer: *mut LARGE_INTEGER, dwMoveMethod: u32) -> BOOL;
        /// Collect the result of an overlapped operation.
        pub fn GetOverlappedResult(hFile: Handle, lpOverlapped: *mut OVERLAPPED, lpNumberOfBytesTransferred: *mut u32, bWait: BOOL) -> BOOL;
        /// Cancel one or all overlapped operations on a handle.
        pub fn CancelIoEx(hFile: Handle, lpOverlapped: *const OVERLAPPED) -> BOOL;
        /// Create a completion port or attach a handle to one.
        pub fn CreateIoCompletionPort(FileHandle: Handle, ExistingCompletionPort: Handle, CompletionKey: usize, NumberOfConcurrentThreads: u32) -> Handle;
        /// Dequeue one completion packet.
        pub fn GetQueuedCompletionStatus(
            CompletionPort: Handle,
            lpNumberOfBytesTransferred: *mut u32,
            lpCompletionKey: *mut usize,
            lpOverlapped: *mut *mut OVERLAPPED,
            dwMilliseconds: u32,
        ) -> BOOL;
        /// Thread-local last error code.
        pub fn GetLastError() -> u32;
        /// Wait on one handle.
        pub fn WaitForSingleObject(hHandle: Handle, dwMilliseconds: u32) -> u32;
        /// Wait on several handles.
        pub fn WaitForMultipleObjects(nCount: u32, lpHandles: *const Handle, bWaitAll: BOOL, dwMilliseconds: u32) -> u32;
        /// Create or open a mutex.
        pub fn CreateMutexW(lpMutexAttributes: *const SECURITY_ATTRIBUTES, bInitialOwner: BOOL, lpName: *const u16) -> Handle;
        /// Release mutex ownership.
        pub fn ReleaseMutex(hMutex: Handle) -> BOOL;
        /// Create or open an event.
        pub fn CreateEventW(lpEventAttributes: *const SECURITY_ATTRIBUTES, bManualReset: BOOL, bInitialState: BOOL, lpName: *const u16) -> Handle;
        /// Set an event to signaled.
        pub fn SetEvent(hEvent: Handle) -> BOOL;
        /// Reset an event to nonsignaled.
        pub fn ResetEvent(hEvent: Handle) -> BOOL;
        /// Create a waitable timer.
        pub fn CreateWaitableTimerExW(lpTimerAttributes: *const SECURITY_ATTRIBUTES, lpTimerName: *const u16, dwFlags: u32, dwDesiredAccess: u32) -> Handle;
        /// Arm a timer with an absolute or relative due time.
        pub fn SetWaitableTimer(hTimer: Handle, lpDueTime: *const LARGE_INTEGER, lPeriod: i32, pfnCompletionRoutine: *const c_void, lpArgToCompletionRoutine: *const c_void, fResume: BOOL) -> BOOL;
        /// Disarm a timer.
        pub fn CancelWaitableTimer(hTimer: Handle) -> BOOL;
        /// Per-process CPU times.
        pub fn GetProcessTimes(hProcess: Handle, lpCreationTime: *mut FILETIME, lpExitTime: *mut FILETIME, lpKernelTime: *mut FILETIME, lpUserTime: *mut FILETIME) -> BOOL;
        /// Current handle count of a process.
        pub fn GetProcessHandleCount(hProcess: Handle, pdwHandleCount: *mut u32) -> BOOL;
        /// Console input mode.
        pub fn GetConsoleMode(hConsoleHandle: Handle, lpMode: *mut u32) -> BOOL;
        /// Install or remove a console control handler.
        pub fn SetConsoleCtrlHandler(HandlerRoutine: Option<unsafe extern "system" fn(u32) -> BOOL>, Add: BOOL) -> BOOL;
        /// Raise a console control event for a process group.
        pub fn GenerateConsoleCtrlEvent(dwCtrlEvent: u32, dwProcessGroupId: u32) -> BOOL;
        /// Standard device handle.
        pub fn GetStdHandle(nStdHandle: u32) -> Handle;
        /// Size the attribute list buffer.
        pub fn InitializeProcThreadAttributeList(lpAttributeList: *mut c_void, dwAttributeCount: u32, dwFlags: u32, lpSize: *mut usize) -> BOOL;
        /// Add or replace one attribute.
        pub fn UpdateProcThreadAttribute(
            lpAttributeList: *mut c_void,
            dwFlags: u32,
            Attribute: usize,
            lpValue: *const c_void,
            cbSize: usize,
            lpPreviousValue: *mut c_void,
            lpReturnSize: *mut usize,
        ) -> BOOL;
        /// Free an attribute list.
        pub fn DeleteProcThreadAttributeList(lpAttributeList: *mut c_void);
        /// Allocate a pseudo console.
        pub fn CreatePseudoConsole(size: COORD, hInput: Handle, hOutput: Handle, dwFlags: u32, phPC: *mut Handle) -> i32;
        /// Resize a pseudo console.
        pub fn ResizePseudoConsole(hPC: Handle, size: COORD) -> i32;
        /// Destroy a pseudo console (blocking; call it off the reader thread).
        pub fn ClosePseudoConsole(hPC: Handle);
        /// Current UTC time as `FILETIME`.
        pub fn GetSystemTimeAsFileTime(lpSystemTimeAsFileTime: *mut FILETIME);
        /// Format a message string.
        pub fn FormatMessageW(
            dwFlags: u32,
            lpSource: *const c_void,
            dwMessageId: u32,
            dwLanguageId: u32,
            lpBuffer: *mut u16,
            nSize: u32,
            Arguments: *const c_void,
        ) -> u32;
        /// Free a `LocalAlloc` block (also used for formatted messages).
        pub fn LocalFree(hMem: *mut c_void) -> *mut c_void;
        /// Snapshot of the process environment.
        pub fn GetEnvironmentStringsW() -> *mut u16;
        /// Release the environment block.
        pub fn FreeEnvironmentStringsW(penv: *mut u16) -> BOOL;
        /// Load one module with explicit search flags; `NULL` on failure.
        pub fn LoadLibraryExW(lpLibFileName: *const u16, hFile: Handle, dwFlags: u32) -> Handle;
        /// Release one module reference taken by `LoadLibraryExW`.
        pub fn FreeLibrary(hModule: Handle) -> BOOL;
        /// Resolve one exported function by ANSI name.
        pub fn GetProcAddress(hModule: Handle, lpProcName: *const u8) -> *mut c_void;
        /// Full path of the file a module was loaded from.
        pub fn GetModuleFileNameW(hModule: Handle, lpFilename: *mut u16, nSize: u32) -> u32;
    }
}

/// `ntdll.dll` imports.
pub mod ntdll {
    use super::*;

    #[link(name = "ntdll", kind = "raw-dylib")]
    extern "system" {
        /// Native process query; see `PROCESS_*_CLASS`.
        pub fn NtQueryInformationProcess(ProcessHandle: Handle, ProcessInformationClass: u32, ProcessInformation: *mut c_void, ProcessInformationLength: u32, ReturnLength: *mut u32) -> i32;
        /// Native system query; see `SYSTEM_*_INFORMATION`.
        pub fn NtQuerySystemInformation(SystemInformationClass: u32, SystemInformation: *mut c_void, SystemInformationLength: u32, ReturnLength: *mut u32) -> i32;
        /// Native object query.
        pub fn NtQueryObject(ObjectHandle: Handle, ObjectInformationClass: u32, ObjectInformation: *mut c_void, ObjectInformationLength: u32, ReturnLength: *mut u32) -> i32;
        /// Map an `NTSTATUS` to a Win32 error code.
        pub fn RtlNtStatusToDosError(Status: i32) -> u32;
    }
}

/// `advapi32.dll` imports.
pub mod advapi32 {
    use super::*;

    #[link(name = "advapi32", kind = "raw-dylib")]
    extern "system" {
        /// Create a process under a caller-supplied token.
        pub fn CreateProcessAsUserW(
            hToken: Handle,
            lpApplicationName: *const u16,
            lpCommandLine: *mut u16,
            lpProcessAttributes: *const SECURITY_ATTRIBUTES,
            lpThreadAttributes: *const SECURITY_ATTRIBUTES,
            bInheritHandles: BOOL,
            dwCreationFlags: u32,
            lpEnvironment: *const c_void,
            lpCurrentDirectory: *const u16,
            lpStartupInfo: *const STARTUPINFOW,
            lpProcessInformation: *mut PROCESS_INFORMATION,
        ) -> BOOL;
        /// Open the token of a process.
        pub fn OpenProcessToken(ProcessHandle: Handle, DesiredAccess: u32, TokenHandle: *mut Handle) -> BOOL;
        /// Query one token information class.
        pub fn GetTokenInformation(TokenHandle: Handle, TokenInformationClass: u32, TokenInformation: *mut c_void, TokenInformationLength: u32, ReturnLength: *mut u32) -> BOOL;
        /// SID to "S-1-5-..." string.
        pub fn ConvertSidToStringSidW(Sid: *mut c_void, StringSid: *mut *mut u16) -> BOOL;
        /// SDDL to a self-relative security descriptor (free with `LocalFree`).
        pub fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
            StringSecurityDescriptor: *const u16,
            StringSDRevision: u32,
            SecurityDescriptor: *mut *mut c_void,
            SecurityDescriptorSize: *mut u32,
        ) -> BOOL;
        // Wait-chain traversal. MSDN names kernel32 as the library, but the exports are in
        // advapi32.dll on Windows 11 26300 (verified with GetProcAddress; see PROBES.md).
        /// Open a wait-chain traversal session.
        pub fn OpenThreadWaitChainSession(Flags: u32, callback: *const c_void) -> *mut c_void;
        /// Walk the wait chain of one thread.
        pub fn GetThreadWaitChain(
            WctHandle: *mut c_void,
            Context: usize,
            Flags: u32,
            ThreadId: u32,
            NodeCount: *mut u32,
            NodeInfoArray: *mut WAITCHAIN_NODE_INFO,
            IsCycle: *mut BOOL,
        ) -> BOOL;
        /// Close a wait-chain traversal session.
        pub fn CloseThreadWaitChainSession(WctHandle: *mut c_void);
    }
}

/// `rstrtmgr.dll` imports; these return `RmErrors` codes, not `GetLastError`.
pub mod rstrtmgr {
    use super::*;

    #[link(name = "rstrtmgr", kind = "raw-dylib")]
    extern "system" {
        /// Start a Restart Manager session.
        pub fn RmStartSession(pSessionHandle: *mut u32, dwSessionFlags: u32, strSessionKey: *mut u16) -> u32;
        /// Register files, processes or services with a session.
        pub fn RmRegisterResources(
            dwSessionHandle: u32,
            nFiles: u32,
            rgsFilenames: *const *const u16,
            nApplications: u32,
            rgApplications: *const RM_UNIQUE_PROCESS,
            nServices: u32,
            rgsServiceNames: *const *const u16,
        ) -> u32;
        /// List the applications using the registered resources.
        pub fn RmGetList(
            dwSessionHandle: u32,
            pnProcInfoNeeded: *mut u32,
            pnProcInfo: *mut u32,
            rgAffectedApps: *mut RM_PROCESS_INFO,
            lpdwRebootReasons: *mut u32,
        ) -> u32;
        /// Close a session.
        pub fn RmEndSession(dwSessionHandle: u32) -> u32;
    }
}

/// `iphlpapi.dll` imports.
pub mod iphlpapi {
    use super::*;

    #[link(name = "iphlpapi", kind = "raw-dylib")]
    extern "system" {
        /// Owner-PID TCP table (returns a Win32 error code directly).
        pub fn GetExtendedTcpTable(
            pTcpTable: *mut c_void,
            pdwSize: *mut u32,
            bOrder: BOOL,
            ulAf: u32,
            TableClass: u32,
            Reserved: u32,
        ) -> u32;
    }
}

/// `winsqlite3.dll` ABI: function-pointer types, not imports.
///
/// The module is loaded at first use (see `crate::sqlite`) so the process can force
/// `LOAD_LIBRARY_SEARCH_SYSTEM32` and then prove with `GetModuleFileNameW` that the answering file
/// really is the `System32` copy before the first SQLite call. A `#[link]` import block would
/// resolve the module while the process starts, before either guarantee exists.
///
/// The aliases below are exactly the 26 exports the safe wrapper calls. Each one is resolved by
/// name at load time, so a missing export is reported as a named error instead of a load failure
/// of the whole process.
pub mod winsqlite3 {
    use super::*;

    /// `sqlite3_open_v2`.
    pub type FnOpenV2 =
        unsafe extern "C" fn(filename: *const i8, ppDb: *mut *mut sqlite3, flags: i32, zVfs: *const i8) -> i32;
    /// `sqlite3_close_v2` (deferred until the last statement finalizes).
    pub type FnCloseV2 = unsafe extern "C" fn(db: *mut sqlite3) -> i32;
    /// `sqlite3_exec`.
    pub type FnExec = unsafe extern "C" fn(
        db: *mut sqlite3,
        sql: *const i8,
        callback: *const c_void,
        arg: *mut c_void,
        errmsg: *mut *mut i8,
    ) -> i32;
    /// `sqlite3_prepare_v2`.
    pub type FnPrepareV2 = unsafe extern "C" fn(
        db: *mut sqlite3,
        zSql: *const i8,
        nByte: i32,
        ppStmt: *mut *mut sqlite3_stmt,
        pzTail: *mut *const i8,
    ) -> i32;
    /// `sqlite3_bind_int64`.
    pub type FnBindInt64 = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, index: i32, value: i64) -> i32;
    /// `sqlite3_bind_int`.
    pub type FnBindInt = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, index: i32, value: i32) -> i32;
    /// `sqlite3_bind_double`.
    pub type FnBindDouble = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, index: i32, value: f64) -> i32;
    /// `sqlite3_bind_text`; `destructor` is `SQLITE_TRANSIENT` to copy immediately.
    pub type FnBindText = unsafe extern "C" fn(
        stmt: *mut sqlite3_stmt,
        index: i32,
        value: *const i8,
        len: i32,
        destructor: isize,
    ) -> i32;
    /// `sqlite3_bind_blob`.
    pub type FnBindBlob = unsafe extern "C" fn(
        stmt: *mut sqlite3_stmt,
        index: i32,
        value: *const c_void,
        len: i32,
        destructor: isize,
    ) -> i32;
    /// `sqlite3_bind_null`.
    pub type FnBindNull = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, index: i32) -> i32;
    /// `sqlite3_step`.
    pub type FnStep = unsafe extern "C" fn(stmt: *mut sqlite3_stmt) -> i32;
    /// `sqlite3_reset`.
    pub type FnReset = unsafe extern "C" fn(stmt: *mut sqlite3_stmt) -> i32;
    /// `sqlite3_column_int64`.
    pub type FnColumnInt64 = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> i64;
    /// `sqlite3_column_double`.
    pub type FnColumnDouble = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> f64;
    /// `sqlite3_column_text` (valid until the next step or finalize).
    pub type FnColumnText = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> *const i8;
    /// `sqlite3_column_blob`.
    pub type FnColumnBlob = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> *const c_void;
    /// `sqlite3_column_bytes`.
    pub type FnColumnBytes = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> i32;
    /// `sqlite3_column_type`.
    pub type FnColumnType = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> i32;
    /// `sqlite3_column_count`.
    pub type FnColumnCount = unsafe extern "C" fn(stmt: *mut sqlite3_stmt) -> i32;
    /// `sqlite3_column_name`.
    pub type FnColumnName = unsafe extern "C" fn(stmt: *mut sqlite3_stmt, column: i32) -> *const i8;
    /// `sqlite3_finalize`.
    pub type FnFinalize = unsafe extern "C" fn(stmt: *mut sqlite3_stmt) -> i32;
    /// `sqlite3_errmsg`.
    pub type FnErrmsg = unsafe extern "C" fn(db: *mut sqlite3) -> *const i8;
    /// `sqlite3_changes`.
    pub type FnChanges = unsafe extern "C" fn(db: *mut sqlite3) -> i32;
    /// `sqlite3_busy_timeout`.
    pub type FnBusyTimeout = unsafe extern "C" fn(db: *mut sqlite3, ms: i32) -> i32;
    /// `sqlite3_libversion`.
    pub type FnLibversion = unsafe extern "C" fn() -> *const i8;
    /// `sqlite3_free`.
    pub type FnFree = unsafe extern "C" fn(ptr: *mut c_void);
}

// ------------------------------------------------------- safe wrappers ----

/// Pseudo handle for the current process; never close it.
pub fn current_process() -> Handle {
    unsafe { kernel32::GetCurrentProcess() }
}

/// Current process id.
pub fn current_process_id() -> u32 {
    unsafe { kernel32::GetCurrentProcessId() }
}

/// Current thread id.
pub fn current_thread_id() -> u32 {
    unsafe { kernel32::GetCurrentThreadId() }
}

/// True when `handle` names an open handle of this process.
///
/// `GetHandleInformation` rejects closed, forged and foreign values, which is what a wire request
/// must be checked against before its integer is used as a `HANDLE`.
pub fn handle_is_open(handle: Handle) -> bool {
    if !handle.is_valid() {
        return false;
    }
    let mut flags: u32 = 0;
    unsafe { kernel32::GetHandleInformation(handle, &mut flags) != 0 }
}

/// Current thread's last error code.
pub fn last_error_code() -> u32 {
    unsafe { kernel32::GetLastError() }
}

/// Close a raw handle (does nothing for `NULL`/`INVALID_HANDLE_VALUE`).
pub fn close_handle(handle: Handle) -> Win32Result<()> {
    if handle.is_invalid() {
        return Ok(());
    }
    let ok = unsafe { kernel32::CloseHandle(handle) };
    if ok == FALSE {
        return Err(Win32Error::last_error());
    }
    Ok(())
}

/// Wait on one handle.
pub fn wait_for_single(handle: Handle, timeout_ms: u32) -> Win32Result<WaitOutcome> {
    let rc = unsafe { kernel32::WaitForSingleObject(handle, timeout_ms) };
    match rc {
        WAIT_OBJECT_0 => Ok(WaitOutcome::Signaled(0)),
        WAIT_ABANDONED_0 => Ok(WaitOutcome::Abandoned(0)),
        WAIT_TIMEOUT => Ok(WaitOutcome::Timeout),
        WAIT_FAILED => Err(Win32Error::last_error()),
        other => Err(Win32Error::from_code(other)),
    }
}

/// Wait on several handles.
pub fn wait_for_multiple(handles: &[Handle], wait_all: bool, timeout_ms: u32) -> Win32Result<WaitOutcome> {
    if handles.is_empty() || handles.len() > MAXIMUM_WAIT_OBJECTS {
        return Err(Win32Error::from_code(ERROR_INVALID_PARAMETER));
    }
    let rc = unsafe {
        kernel32::WaitForMultipleObjects(
            handles.len() as u32,
            handles.as_ptr(),
            if wait_all { TRUE } else { FALSE },
            timeout_ms,
        )
    };
    if rc == WAIT_FAILED {
        return Err(Win32Error::last_error());
    }
    if rc == WAIT_TIMEOUT {
        return Ok(WaitOutcome::Timeout);
    }
    if rc >= WAIT_ABANDONED_0 && rc < WAIT_ABANDONED_0 + handles.len() as u32 {
        return Ok(WaitOutcome::Abandoned((rc - WAIT_ABANDONED_0) as usize));
    }
    if rc < handles.len() as u32 {
        return Ok(WaitOutcome::Signaled(rc as usize));
    }
    Err(Win32Error::from_code(rc))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abi_sizes_match_windows_x64() {
        assert_eq!(core::mem::size_of::<Handle>(), 8);
        assert_eq!(core::mem::size_of::<LARGE_INTEGER>(), 8);
        assert_eq!(core::mem::size_of::<FILETIME>(), 8);
        assert_eq!(core::mem::size_of::<SECURITY_ATTRIBUTES>(), 24);
        assert_eq!(core::mem::size_of::<OVERLAPPED>(), 32);
        assert_eq!(core::mem::size_of::<STARTUPINFOW>(), 104);
        assert_eq!(core::mem::size_of::<STARTUPINFOEXW>(), 112);
        assert_eq!(core::mem::size_of::<PROCESS_INFORMATION>(), 24);
        assert_eq!(core::mem::size_of::<IO_COUNTERS>(), 48);
        assert_eq!(core::mem::size_of::<JOBOBJECT_BASIC_LIMIT_INFORMATION>(), 64);
        assert_eq!(core::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>(), 144);
        assert_eq!(core::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>(), 48);
        assert_eq!(core::mem::size_of::<JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION>(), 96);
        assert_eq!(core::mem::size_of::<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION>(), 8);
        assert_eq!(core::mem::size_of::<PROCESS_BASIC_INFORMATION>(), 48);
        assert_eq!(core::mem::size_of::<SYSTEM_HANDLE_TABLE_ENTRY_INFO_EX>(), 40);
        assert_eq!(core::mem::size_of::<SYSTEM_HANDLE_INFORMATION_EX>(), 16 + 40);
        assert_eq!(core::mem::size_of::<OBJECT_BASIC_INFORMATION>(), 56);
        assert_eq!(core::mem::size_of::<MIB_TCPROW_OWNER_PID>(), 24);
        assert_eq!(core::mem::size_of::<WAITCHAIN_LOCK_OBJECT>(), 272);
        assert_eq!(core::mem::size_of::<WAITCHAIN_NODE_INFO>(), 280);
        assert_eq!(core::mem::size_of::<RM_UNIQUE_PROCESS>(), 12);
        assert_eq!(core::mem::size_of::<RM_PROCESS_INFO>(), 668);
        assert_eq!(core::mem::size_of::<COORD>(), 4);
    }

    #[test]
    fn filetime_roundtrips_unix_millis() {
        let now_ms = 1_700_000_000_123i64;
        let ticks = ticks_from_unix_ms(now_ms);
        assert_eq!(unix_ms_from_ticks(ticks), now_ms);
        assert_eq!(FILETIME::from_ticks(ticks).ticks(), ticks);
    }

    #[test]
    fn handle_invalidity_is_distinct_from_null() {
        assert!(Handle::NULL.is_null());
        assert!(!Handle::NULL.is_valid());
        assert!(Handle::INVALID.is_invalid());
        assert!(Handle::new(16).is_valid());
    }

    #[test]
    fn current_process_identity_is_stable() {
        assert_eq!(current_process_id(), std::process::id());
        assert_eq!(current_process().raw(), -1);
    }

    #[test]
    fn event_wait_roundtrip() {
        let event = unsafe { kernel32::CreateEventW(core::ptr::null(), TRUE, FALSE, core::ptr::null()) };
        assert!(event.is_valid());
        let owned = OwnedHandle::adopt(event);
        assert_eq!(wait_for_single(owned.handle(), 0).unwrap(), WaitOutcome::Timeout);
        unsafe {
            kernel32::SetEvent(owned.handle());
        }
        assert_eq!(wait_for_single(owned.handle(), 0).unwrap(), WaitOutcome::Signaled(0));
        assert_eq!(wait_for_multiple(&[owned.handle()], false, 0).unwrap(), WaitOutcome::Signaled(0));
    }
}
