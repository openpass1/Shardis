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

// A distinct request name prevents a missing acknowledgement handle
// from being mistaken for a client running the old (1.0.1) protocol.
fn events(exe: &str, session: &[u8; 48]) -> (String, String) {
    let name = event_name(exe, session);
    (format!("{name}.v2"), format!("{name}.saved"))
}

#[cfg(windows)]
pub(super) use native::listen;
#[cfg(windows)]
pub(crate) use native::{confirm_setup_exit, setup_requested};

#[cfg(windows)]
#[allow(unsafe_code)]
mod native {
    use std::{
        ffi::c_void,
        os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
        ptr,
        sync::Mutex,
    };
    use windows_sys::Win32::{
        Foundation::{ERROR_ALREADY_EXISTS, GetLastError, HANDLE, INVALID_HANDLE_VALUE},
        System::Threading::{
            CreateEventW, INFINITE, RegisterWaitForSingleObject, SetEvent, UnregisterWaitEx,
            WT_EXECUTEONLYONCE,
        },
    };

    // Preserve the exact requesting session across pipe replacement and
    // runtime teardown. Never re-read open.session to decide whom to notify.
    static PENDING: Mutex<Option<OwnedHandle>> = Mutex::new(None);

    pub(crate) struct Listener {
        _event: OwnedHandle,
        _saved: OwnedHandle,
        wait: HANDLE,
    }

    // SAFETY: the OS wait registration has no thread affinity, points to no
    // Rust state, and is owned by a single task which unregisters it on drop.
    unsafe impl Send for Listener {}

    impl Drop for Listener {
        fn drop(&mut self) {
            // SAFETY: wait comes from a successful registration. Wait for any
            // callback to finish before the event handles can be closed.
            unsafe { UnregisterWaitEx(self.wait, INVALID_HANDLE_VALUE) };
        }
    }

    unsafe extern "system" fn quit(saved: *mut c_void, _: bool) {
        // SAFETY: the context is the event handle kept alive by Listener.
        // The duplicate survives dropping the worker's Tokio runtime.
        let saved = unsafe { BorrowedHandle::borrow_raw(saved) };
        let Ok(ack) = saved.try_clone_to_owned() else {
            return;
        };
        let Ok(mut pending) = PENDING.lock() else {
            return;
        };
        pending.get_or_insert(ack);
        drop(pending);
        let _ = slint::quit_event_loop();
    }

    pub(crate) fn setup_requested() -> bool {
        PENDING.lock().is_ok_and(|pending| pending.is_some())
    }

    /// The main thread calls this only after the clean worker exit and UI
    /// join. Setup holds an independent handle until it checks the signal.
    pub(crate) fn confirm_setup_exit() {
        if let Ok(mut pending) = PENDING.lock()
            && let Some(saved) = pending.take()
        {
            // SAFETY: saved owns the live manual-reset event. A signal
            // failure leaves Setup without permission to replace the app.
            unsafe { SetEvent(saved.as_raw_handle()) };
        }
    }

    fn create(name: &str, manual: bool) -> Option<OwnedHandle> {
        let wide: Vec<_> = name.encode_utf16().chain([0]).collect();
        // SAFETY: use a NUL-terminated name and the default ACL. Never
        // adopt a pre-existing, possibly pre-signalled event.
        unsafe {
            let raw = CreateEventW(ptr::null(), i32::from(manual), 0, wide.as_ptr());
            if raw.is_null() {
                return None;
            }
            let existed = GetLastError() == ERROR_ALREADY_EXISTS;
            let event = OwnedHandle::from_raw_handle(raw);
            (!existed).then_some(event)
        }
    }

    pub(crate) fn listen(session: &[u8; 48]) -> Option<Listener> {
        let exe = std::env::current_exe().ok()?;
        let (request, response) = super::events(exe.to_str()?, session);
        let saved = create(&response, true)?;
        let event = create(&request, false)?;
        let mut wait = ptr::null_mut();
        // SAFETY: the callback borrows only the OS handle. Both handles
        // outlive the wait, including a callback racing with Drop.
        let ok = unsafe {
            RegisterWaitForSingleObject(
                &mut wait,
                event.as_raw_handle(),
                Some(quit),
                saved.as_raw_handle(),
                INFINITE,
                WT_EXECUTEONLYONCE,
            )
        };
        if ok == 0 {
            return None;
        }
        Some(Listener {
            _event: event,
            _saved: saved,
            wait,
        })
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
    let (request, saved) = events(exe, &[0; 48]);
    assert_eq!(request, format!("{key}.v2"));
    assert_eq!(saved, format!("{key}.saved"));
    assert_ne!(saved, events(exe, &[1; 48]).1);
}
