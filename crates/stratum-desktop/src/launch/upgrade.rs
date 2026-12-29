//! A regular close request may hide the window in the tray. Setup may ask
//! the running owner of this profile and installation for a normal Exit.
//! Keep the document pipe protocol unchanged for older copies of the client.
use sha2::{Digest, Sha256};

fn event_name(exe: &str, session: &[u8; 48]) -> String {
    // See installer/Shardis.iss. Use the exact path and fresh profile nonce.
    // A path alias or inaccessible session falls back to manual exit.
    let exe = exe.strip_prefix(r"\\?\").unwrap_or(exe);
    format!(
        r"Local\Shardis.Setup.{:x}.{:x}",
        Sha256::digest(exe.as_bytes()),
        Sha256::digest(session)
    )
}

#[cfg(windows)]
pub(super) use native::listen;

#[cfg(windows)]
#[allow(unsafe_code)]
mod native {
    use std::{ffi::c_void, os::windows::io::FromRawHandle, os::windows::io::OwnedHandle, ptr};
    use windows_sys::Win32::{
        Foundation::{ERROR_ALREADY_EXISTS, GetLastError, HANDLE, INVALID_HANDLE_VALUE},
        System::Threading::{
            CreateEventW, INFINITE, RegisterWaitForSingleObject, UnregisterWaitEx,
            WT_EXECUTEONLYONCE,
        },
    };

    pub(crate) struct Listener {
        _event: OwnedHandle,
        wait: HANDLE,
    }

    // SAFETY: the OS wait registration has no thread affinity, points to no
    // Rust state, and is owned by a single task which unregisters it on drop.
    unsafe impl Send for Listener {}

    impl Drop for Listener {
        fn drop(&mut self) {
            // SAFETY: wait comes from a successful registration. Wait for any
            // callback to finish before the event handle can be closed.
            unsafe { UnregisterWaitEx(self.wait, INVALID_HANDLE_VALUE) };
        }
    }

    unsafe extern "system" fn quit(_: *mut c_void, _: bool) {
        // Same as the tray's Exit command. The main thread still joins the
        // service, which shuts down the engines and persists the queue.
        let _ = slint::quit_event_loop();
    }

    pub(crate) fn listen(session: &[u8; 48]) -> Option<Listener> {
        let exe = std::env::current_exe().ok()?;
        let name = super::event_name(exe.to_str()?, session);
        let wide: Vec<_> = name.encode_utf16().chain([0]).collect();
        let mut wait = ptr::null_mut();
        // SAFETY: the name is NUL-terminated. Use the default ACL and never
        // adopt a pre-existing, possibly pre-signalled event. The callback
        // uses no context and the listener keeps the handle alive.
        unsafe {
            let raw = CreateEventW(ptr::null(), 0, 0, wide.as_ptr());
            if raw.is_null() {
                return None;
            }
            let existed = GetLastError() == ERROR_ALREADY_EXISTS;
            let event = OwnedHandle::from_raw_handle(raw);
            if existed
                || RegisterWaitForSingleObject(
                    &mut wait,
                    raw,
                    Some(quit),
                    ptr::null(),
                    INFINITE,
                    WT_EXECUTEONLYONCE,
                ) == 0
            {
                return None;
            }
            Some(Listener {
                _event: event,
                wait,
            })
        }
    }
}

#[cfg(test)]
#[test]
fn setup_requires_the_same_installation_and_session() {
    let exe = r"C:\Программы\Shardis\shardis.exe";
    let key = event_name(exe, &[0; 48]);
    assert_eq!(
        key,
        concat!(
            r"Local\Shardis.Setup.",
            "c165b25f810421607e7ad1ca690a6f12bf63687884e8c4df94adf8f915febb91.",
            "17b0761f87b081d5cf10757ccc89f12be355c70e2e29df288b65b30710dcbcd1"
        )
    );
    assert_eq!(key, event_name(&format!(r"\\?\{exe}"), &[0; 48]));
    assert_ne!(key, event_name(r"D:\shardis.exe", &[0; 48]));
    assert_ne!(key, event_name(exe, &[1; 48]));
}
