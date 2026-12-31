//! Linux executable policy for an already identified Gateway service or supervised child.
use std::ffi::{CStr, CString, OsStr};
use std::fs;
use std::os::unix::{ffi::OsStrExt, fs::MetadataExt};
use std::path::{Path, PathBuf};

pub(super) fn accepted(runtime: &Path, node: &Path, uid: u32, pid: u32) -> bool {
    if node == Path::new("/usr/bin/node")
        || node == Path::new("/usr/local/bin/node")
        || (!runtime.ends_with("resources/nexus") && node == runtime.join("node-runtime/node"))
        || node == runtime.join("node/node")
    {
        return true;
    }
    if node.file_name() == Some(OsStr::new("egregore-lens")) {
        let shim = runtime.join("node-runtime/node");
        return packaged_image(runtime, &shim, node, pid).is_some();
    }
    let Some(account) = Account::lookup(uid) else {
        return false;
    };
    let Ok(image) = fs::metadata(format!("/proc/{pid}/exe")) else {
        return false;
    };
    account.accepts(node, &image, || account.private_group())
}

// This is the literal launcher emitted by bundle-electron-nexus.mjs. Never
// evaluate a shell file or infer Electron's role from its environment.
const LENS_SHIM: &[u8] = br#"#!/bin/sh
export ELECTRON_RUN_AS_NODE=1
exec "${0%/*}/../../../egregore-lens" "$@"
"#;

/// The runtime comes from the canonical running daemon, never from the launcher.
/// The package root can move between AppImage mounts.
pub(in crate::daemon) fn packaged_image(
    runtime: &Path,
    launcher: &Path,
    exe: &Path,
    pid: u32,
) -> Option<PathBuf> {
    let root = runtime.parent()?.parent()?;
    if !runtime.ends_with("resources/nexus")
        || launcher != runtime.join("node-runtime/node")
        || exe != root.join("egregore-lens")
        || !launcher.parent()?.symlink_metadata().ok()?.is_dir()
        || !exe.symlink_metadata().ok()?.is_file()
    {
        return None;
    }
    let bytes =
        crate::cli::plugin_registry::read_regular_file_bounded(launcher, LENS_SHIM.len() as u64)
            .ok()?;
    if bytes != LENS_SHIM {
        return None;
    }
    crate::daemon::daemon_ipc::desktop_peer::packaged_entry(exe)?;
    let running = fs::metadata(format!("/proc/{pid}/exe")).ok()?;
    let installed = fs::metadata(exe).ok()?;
    ((running.dev(), running.ino()) == (installed.dev(), installed.ino())).then(|| exe.to_owned())
}

struct Account {
    uid: u32,
    gid: u32,
    home: PathBuf,
    name: Vec<u8>,
}

impl Account {
    fn lookup(uid: u32) -> Option<Self> {
        let mut buf = vec![0; 65536];
        let mut result = std::ptr::null_mut();
        // SAFETY: NSS writes to our record and buffer. Copy both strings before dropping them.
        unsafe {
            let mut user: libc::passwd = std::mem::zeroed();
            if libc::getpwuid_r(uid, &mut user, buf.as_mut_ptr(), buf.len(), &mut result) != 0
                || result.is_null()
                || user.pw_uid != uid
                || user.pw_dir.is_null()
                || user.pw_name.is_null()
            {
                return None;
            }
            let home = PathBuf::from(OsStr::from_bytes(CStr::from_ptr(user.pw_dir).to_bytes()));
            if !home.is_absolute() || home.parent().is_none() {
                return None;
            }
            Some(Self {
                uid,
                gid: user.pw_gid,
                home: home.canonicalize().ok()?,
                name: CStr::from_ptr(user.pw_name).to_bytes().to_vec(),
            })
        }
    }

    #[cfg(target_env = "gnu")]
    fn private_group(&self) -> bool {
        // getpwent_r still shares an enumeration cursor. Serialize the complete scan.
        static SCAN: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let Ok(_guard) = SCAN.lock() else {
            return false;
        };
        let mut buf = vec![0; 65536];
        // SAFETY: use each NSS record only on success and before reusing its buffer.
        // gr_mem is a null-terminated array of C strings.
        unsafe {
            let mut group: libc::group = std::mem::zeroed();
            let mut out = std::ptr::null_mut();
            if libc::getgrgid_r(self.gid, &mut group, buf.as_mut_ptr(), buf.len(), &mut out) != 0
                || out.is_null()
                || group.gr_gid != self.gid
                || group.gr_mem.is_null()
            {
                return false;
            }
            let mut member = group.gr_mem;
            while !(*member).is_null() {
                if CStr::from_ptr(*member).to_bytes() != self.name.as_slice() {
                    return false;
                }
                member = member.add(1);
            }
            libc::setpwent();
            let mut found = false;
            let private = loop {
                let mut user: libc::passwd = std::mem::zeroed();
                let mut entry = std::ptr::null_mut();
                let rc = libc::getpwent_r(&mut user, buf.as_mut_ptr(), buf.len(), &mut entry);
                if rc != 0 || entry.is_null() {
                    break rc == libc::ENOENT && found;
                }
                if user.pw_gid == self.gid {
                    if user.pw_uid != self.uid || found {
                        break false;
                    }
                    found = true;
                }
            };
            libc::endpwent();
            private
        }
    }

    #[cfg(not(target_env = "gnu"))]
    fn private_group(&self) -> bool {
        // No reentrant passwd enumeration available here.
        false
    }

    fn accepts(
        &self,
        node: &Path,
        image: &fs::Metadata,
        private_group: impl FnOnce() -> bool,
    ) -> bool {
        let Ok(relative) = node.strip_prefix(&self.home) else {
            return false;
        };
        let Some(relative) = relative.to_str() else {
            return false;
        };
        let Some(version) = relative
            .strip_prefix(".nvm/versions/node/v")
            .or_else(|| relative.strip_prefix(".config/nvm/versions/node/v"))
            .and_then(|tail| tail.strip_suffix("/bin/node"))
        else {
            return false;
        };
        let mut parts = version.split('.');
        if !(0..3).all(|_| {
            parts
                .next()
                .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        }) || parts.next().is_some()
        {
            return false;
        }

        let Ok(file) = fs::symlink_metadata(node) else {
            return false;
        };
        if !file.is_file()
            || file.uid() != self.uid
            || file.mode() & 0o022 != 0
            || (file.dev(), file.ino()) != (image.dev(), image.ino())
        {
            return false;
        }

        let private = std::cell::LazyCell::new(private_group);
        for dir in node.ancestors().skip(1).take_while(|p| *p != self.home) {
            let Ok(meta) = fs::symlink_metadata(dir) else {
                return false;
            };
            if !meta.is_dir()
                || meta.uid() != self.uid
                || meta.mode() & 0o002 != 0
                || (meta.mode() & 0o020 != 0
                    && (meta.gid() != self.gid || !*private || !no_access_acl(dir)))
            {
                tracing::error!(folder = %dir.display(), "Gateway refused unsafe nvm directory ownership or write access");
                return false;
            }
        }
        true
    }
}

// With an extended ACL the group mode bits represent a mask for named users/groups too.
fn no_access_acl(dir: &Path) -> bool {
    let Ok(path) = CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: valid C strings and a zero-length attribute query with no output buffer.
    let rc = unsafe {
        libc::lgetxattr(
            path.as_ptr(),
            c"system.posix_acl_access".as_ptr(),
            std::ptr::null_mut(),
            0,
        )
    };
    rc < 0
        && matches!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ENODATA | libc::ENOTSUP)
        )
}
