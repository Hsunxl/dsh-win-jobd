//! Listening TCP endpoints owned by a process id.
//!
//! `GetExtendedTcpTable` with `TCP_TABLE_OWNER_PID_LISTENER` returns a header (`dwNumEntries`)
//! followed by packed 20-byte rows; rows are read with unaligned loads because the header is only
//! four bytes wide.

use core::ffi::c_void;
use std::net::Ipv4Addr;

use crate::errors::{Win32Error, Win32Result};
use crate::sys::{self, MIB_TCPROW_OWNER_PID};

pub use crate::sys::{MIB_TCP_STATE_LISTEN, TCP_TABLE_OWNER_PID_ALL, TCP_TABLE_OWNER_PID_LISTENER};

const ROW_HEADER_BYTES: usize = core::mem::size_of::<u32>();
const ROW_BYTES: usize = core::mem::size_of::<MIB_TCPROW_OWNER_PID>();

/// One row of the owner-PID TCP table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TcpRow {
    /// `MIB_TCP_STATE_*`.
    pub state: u32,
    /// Local address.
    pub local_addr: Ipv4Addr,
    /// Local port, host byte order.
    pub local_port: u16,
    /// Remote address.
    pub remote_addr: Ipv4Addr,
    /// Remote port, host byte order.
    pub remote_port: u16,
    /// Owning process id.
    pub pid: u32,
}

impl TcpRow {
    /// True for a listening socket.
    pub fn is_listening(&self) -> bool {
        self.state == sys::MIB_TCP_STATE_LISTEN
    }
}

fn fetch_table(table_class: u32) -> Win32Result<Vec<u8>> {
    let mut size: u32 = 0;
    let rc = unsafe {
        sys::iphlpapi::GetExtendedTcpTable(
            core::ptr::null_mut(),
            &mut size,
            sys::FALSE,
            sys::AF_INET,
            table_class,
            0,
        )
    };
    if rc != sys::ERROR_INSUFFICIENT_BUFFER && rc != sys::ERROR_SUCCESS {
        return Err(Win32Error::from_code(rc));
    }
    if size == 0 {
        size = 64 * 1024;
    }

    for _ in 0..4 {
        let mut buffer = vec![0u8; size as usize];
        let mut actual = size;
        let rc = unsafe {
            sys::iphlpapi::GetExtendedTcpTable(
                buffer.as_mut_ptr() as *mut c_void,
                &mut actual,
                sys::FALSE,
                sys::AF_INET,
                table_class,
                0,
            )
        };
        if rc == sys::ERROR_SUCCESS {
            return Ok(buffer);
        }
        if rc != sys::ERROR_INSUFFICIENT_BUFFER {
            return Err(Win32Error::from_code(rc));
        }
        size = actual.max(size.saturating_mul(2));
    }
    Err(Win32Error::from_code(sys::ERROR_INSUFFICIENT_BUFFER))
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ])
}

fn ipv4_from_network(addr: u32) -> Ipv4Addr {
    Ipv4Addr::from(u32::from_be(addr))
}

fn port_from_network(port: u32) -> u16 {
    u16::from_be((port & 0xFFFF) as u16)
}

/// All IPv4 TCP rows owned by a process, for one table class.
pub fn tcp_rows(table_class: u32) -> Win32Result<Vec<TcpRow>> {
    let buffer = fetch_table(table_class)?;
    if buffer.len() < ROW_HEADER_BYTES {
        return Ok(Vec::new());
    }
    let declared = read_u32(&buffer, 0) as usize;
    let available = (buffer.len() - ROW_HEADER_BYTES) / ROW_BYTES;
    let count = declared.min(available);

    let mut rows = Vec::with_capacity(count);
    for index in 0..count {
        let offset = ROW_HEADER_BYTES + index * ROW_BYTES;
        rows.push(TcpRow {
            state: read_u32(&buffer, offset),
            local_addr: ipv4_from_network(read_u32(&buffer, offset + 4)),
            local_port: port_from_network(read_u32(&buffer, offset + 8)),
            remote_addr: ipv4_from_network(read_u32(&buffer, offset + 12)),
            remote_port: port_from_network(read_u32(&buffer, offset + 16)),
            pid: read_u32(&buffer, offset + 20),
        });
    }
    Ok(rows)
}

/// Every listening IPv4 endpoint on the machine.
pub fn listening_endpoints() -> Win32Result<Vec<TcpRow>> {
    let mut rows = tcp_rows(sys::TCP_TABLE_OWNER_PID_LISTENER)?;
    rows.retain(TcpRow::is_listening);
    rows.sort_by_key(|row| (row.local_port, row.pid));
    Ok(rows)
}

/// Distinct listening ports on the machine.
pub fn listening_ports() -> Win32Result<Vec<u16>> {
    let mut ports: Vec<u16> = listening_endpoints()?
        .into_iter()
        .map(|row| row.local_port)
        .collect();
    ports.sort_unstable();
    ports.dedup();
    Ok(ports)
}

/// Distinct listening ports owned by one pid.
pub fn listening_ports_for_pid(pid: u32) -> Win32Result<Vec<u16>> {
    let mut ports: Vec<u16> = listening_endpoints()?
        .into_iter()
        .filter(|row| row.pid == pid)
        .map(|row| row.local_port)
        .collect();
    ports.sort_unstable();
    ports.dedup();
    Ok(ports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn own_listener_is_visible() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let ports = listening_ports_for_pid(std::process::id()).expect("table");
        assert!(
            ports.contains(&port),
            "port {port} missing from {ports:?}"
        );
        let endpoints = listening_endpoints().expect("endpoints");
        let row = endpoints
            .iter()
            .find(|row| row.local_port == port && row.pid == std::process::id())
            .expect("row");
        assert_eq!(row.local_addr, Ipv4Addr::LOCALHOST);
        drop(listener);
    }
}
