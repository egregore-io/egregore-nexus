//! Validate the creation times of the three processes involved in tray startup.
use super::WindowsDesktopPeer;
use std::mem::{offset_of, size_of};
use windows_sys::{
    Wdk::System::SystemInformation::{NtQuerySystemInformation, SystemProcessInformation},
    Win32::{
        Foundation::STATUS_INFO_LENGTH_MISMATCH,
        System::WindowsProgramming::SYSTEM_PROCESS_INFORMATION as Entry,
    },
};

// Windows exposes CreateTime in the native process record, but the public SDK
// labels this part of the header Reserved1. Never rely on the layout alone:
// both held process times must match GetProcessTimes to the tick on each read.
const CREATED: usize = offset_of!(Entry, Reserved1) + 24;

fn field<const N: usize>(record: &[u8], offset: usize) -> Option<[u8; N]> {
    record.get(offset..offset + N)?.try_into().ok()
}

fn service_birth(mut bytes: &[u8], ids: [u32; 3], session_id: u32, times: [u64; 2]) -> Option<u64> {
    if ids.contains(&0) {
        return None;
    }
    let mut found = [None; 3];
    loop {
        let record = bytes.get(..size_of::<Entry>())?;
        let pid = usize::from_le_bytes(field(record, offset_of!(Entry, UniqueProcessId))?);
        if let Some(index) = ids.iter().position(|&id| pid == id as usize) {
            let session = u32::from_le_bytes(field(record, offset_of!(Entry, SessionId))?);
            let birth = u64::from_le_bytes(field(record, CREATED)?);
            let expected_session = if index == 0 { 0 } else { session_id };
            if session != expected_session || birth == 0 || found[index].replace(birth).is_some() {
                return None;
            }
        }
        let next = u32::from_le_bytes(field(record, offset_of!(Entry, NextEntryOffset))?) as usize;
        if next == 0 {
            break;
        }
        if next < size_of::<Entry>() || next % size_of::<usize>() != 0 {
            return None;
        }
        bytes = bytes.get(next..)?;
    }
    let [Some(birth), Some(parent), Some(child)] = found else {
        return None;
    };
    (birth < parent && parent < child && [parent, child] == times).then_some(birth)
}

pub(super) fn snapshot(
    service: u32,
    tray: &WindowsDesktopPeer,
    daemon: &WindowsDesktopPeer,
) -> Option<u64> {
    if tray.session_id() != daemon.session_id() {
        return None;
    }
    let mut capacity = 512 * 1024u32;
    for _ in 0..4 {
        if capacity > 32 * 1024 * 1024 {
            return None;
        }
        let mut storage = vec![0u64; (capacity as usize).div_ceil(8)];
        let mut written = 0;
        // SAFETY: storage is aligned, writable for capacity bytes and held for
        // the entire call. No pointer in the returned records is dereferenced.
        let status = unsafe {
            NtQuerySystemInformation(
                SystemProcessInformation,
                storage.as_mut_ptr().cast(),
                capacity,
                &mut written,
            )
        };
        if status == STATUS_INFO_LENGTH_MISMATCH {
            capacity = capacity.checked_mul(2)?.max(written);
            continue;
        }
        if status != 0 || written == 0 || written > capacity {
            return None;
        }
        // SAFETY: the buffer is initialized and the reported length checked.
        let bytes =
            unsafe { std::slice::from_raw_parts(storage.as_ptr().cast::<u8>(), written as usize) };
        return service_birth(
            bytes,
            [service, tray.pid(), daemon.pid()],
            tray.session_id(),
            [tray.start_ticks(), daemon.start_ticks()],
        );
    }
    None
}

#[path = "../../../tests/unit/windows_schedule.rs"]
mod contracts;
