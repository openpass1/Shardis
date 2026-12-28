//! Cumulative process counters. An unavailable measurement is not a zero.
#[derive(Default, serde::Serialize)]
pub(super) struct Process {
    pub working_set_bytes: Option<usize>,
    pub cpu_ms: Option<u64>,
    pub io_read_bytes: Option<u64>,
    pub io_write_bytes: Option<u64>,
    pub handles: Option<u32>,
}

#[cfg(not(windows))]
pub(super) fn read() -> Process {
    Process::default()
}

#[cfg(windows)]
#[allow(unsafe_code)]
pub(super) fn read() -> Process {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::{
            ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
            Threading::{
                GetCurrentProcess, GetProcessHandleCount, GetProcessIoCounters, GetProcessTimes,
                IO_COUNTERS,
            },
        },
    };

    let ticks = |v: FILETIME| (u64::from(v.dwHighDateTime) << 32) | u64::from(v.dwLowDateTime);
    let mut memory = PROCESS_MEMORY_COUNTERS::default();
    let mut io = IO_COUNTERS::default();
    let [mut start, mut end, mut kernel, mut user] = [FILETIME::default(); 4];
    let mut handles = 0;
    // SAFETY: the pseudo-handle always refers to this process and is not owned.
    // All output buffers are writable, sized for the requested structure and
    // live across the synchronous calls. Ignore results from failed queries.
    unsafe {
        let handle = GetCurrentProcess();
        let size = size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        let has_io = GetProcessIoCounters(handle, &mut io) != 0;
        Process {
            working_set_bytes: (K32GetProcessMemoryInfo(handle, &mut memory, size) != 0)
                .then_some(memory.WorkingSetSize),
            cpu_ms: (GetProcessTimes(handle, &mut start, &mut end, &mut kernel, &mut user) != 0)
                .then(|| (ticks(kernel) + ticks(user)) / 10_000),
            io_read_bytes: has_io.then_some(io.ReadTransferCount),
            io_write_bytes: has_io.then_some(io.WriteTransferCount),
            handles: (GetProcessHandleCount(handle, &mut handles) != 0).then_some(handles),
        }
    }
}

#[cfg(all(test, windows))]
#[test]
fn own_counters_available_without_elevation() {
    let p = read();
    assert!(p.working_set_bytes.unwrap() > 0);
    assert!(p.cpu_ms.is_some() && p.io_read_bytes.is_some() && p.io_write_bytes.is_some());
    assert!(p.handles.unwrap() > 0);
}
