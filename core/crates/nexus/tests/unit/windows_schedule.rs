#![cfg(test)]
use super::*;

#[test]
fn windows_desktop_schedule_requires_complete_matching_generations() {
    let stride = size_of::<Entry>();
    let mut rows = vec![0u8; stride * 3];
    for (i, row) in rows.chunks_exact_mut(stride).enumerate() {
        if i != 2 {
            row[..4].copy_from_slice(&(stride as u32).to_le_bytes());
        }
        let pid = offset_of!(Entry, UniqueProcessId);
        row[pid..pid + 4].copy_from_slice(&(i as u32 + 1).to_le_bytes());
        row[CREATED..CREATED + 8].copy_from_slice(&((i as u64 + 1) * 10).to_le_bytes());
        row[offset_of!(Entry, SessionId)] = u8::from(i != 0);
    }
    let check = |bytes: &[u8]| service_birth(bytes, [1, 2, 3], 1, [20, 30]);
    assert_eq!(check(&rows), Some(10));
    assert_eq!(check(&rows[..rows.len() - 1]), None);
    assert_eq!(service_birth(&rows, [1, 2, 3], 1, [21, 30]), None);
    assert_eq!(service_birth(&rows, [1, 2, 3], 1, [20, 31]), None);
    for (offset, value) in [
        (0, 1),
        (CREATED, 0),
        (CREATED, 20),
        (CREATED, 21),
        (offset_of!(Entry, SessionId), 1),
        (stride + offset_of!(Entry, SessionId), 0),
        (stride + offset_of!(Entry, UniqueProcessId), 1),
        (stride + offset_of!(Entry, UniqueProcessId), 9),
    ] {
        let mut bad = rows.clone();
        bad[offset] = value;
        assert_eq!(check(&bad), None);
    }
}

#[test]
fn windows_desktop_schedule_matches_live_process_times() {
    use std::process::{Command, Stdio};
    let service = super::super::schedule_pid().unwrap();
    let parent = WindowsDesktopPeer::capture(std::process::id()).unwrap();
    let mut child = Command::new("cmd.exe")
        .args(["/D", "/Q"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let peer = WindowsDesktopPeer::capture(child.id()).unwrap();
    let first = snapshot(service, &parent, &peer);
    let second = snapshot(service, &parent, &peer);
    drop(child.stdin.take());
    child.wait().unwrap();
    assert!(first.is_some());
    assert_eq!(first, second);
}
