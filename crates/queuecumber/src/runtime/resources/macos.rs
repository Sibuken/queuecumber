use super::{MIB, Resources};
use std::sync::OnceLock;

pub(super) fn probe(r: &mut Resources) {
    // Retain a single send right for the lifetime of the supervisor.
    static HOST: OnceLock<libc::mach_port_t> = OnceLock::new();
    #[allow(deprecated)]
    let host = *HOST.get_or_init(|| unsafe { libc::mach_host_self() });
    // SAFETY: the count and buffer are both for HOST_VM_INFO64. All integer
    // fields are initialized, including when the kernel returns a short reply.
    unsafe {
        let mut stats: libc::vm_statistics64 = std::mem::zeroed();
        let mut count = libc::HOST_VM_INFO64_COUNT;
        let size = libc::sysconf(libc::_SC_PAGESIZE);
        if size > 0
            && libc::host_statistics64(
                host,
                libc::HOST_VM_INFO64,
                std::ptr::from_mut(&mut stats).cast(),
                &mut count,
            ) == 0
        {
            let pages = u64::from(stats.free_count) + u64::from(stats.inactive_count);
            r.cap_ram(pages * size as u64 / MIB, "macOS free + inactive");
        }
    }
}

// PROC_PIDTASKINFO counts Mach absolute ticks. The ratio depends on the CPU.
fn tick_seconds(numer: u32, denom: u32) -> Option<f64> {
    (numer != 0 && denom != 0).then(|| f64::from(numer) / f64::from(denom) / 1e9)
}

#[allow(deprecated)]
fn timebase() -> Option<f64> {
    static SECONDS: OnceLock<Option<f64>> = OnceLock::new();
    *SECONDS.get_or_init(|| {
        let mut info = libc::mach_timebase_info { numer: 0, denom: 0 };
        // SAFETY: the kernel writes to a valid, correctly sized timebase struct.
        if unsafe { libc::mach_timebase_info(&mut info) } != 0 {
            return None;
        }
        tick_seconds(info.numer, info.denom)
    })
}

pub(super) fn usage(pid: u32) -> Option<(f64, u64)> {
    if pid == 0 {
        return None;
    }
    let size = std::mem::size_of::<libc::proc_taskinfo>() as i32;
    // SAFETY: PROC_PIDTASKINFO writes at most size bytes to this matching struct.
    unsafe {
        let mut info: libc::proc_taskinfo = std::mem::zeroed();
        if libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTASKINFO,
            0,
            std::ptr::from_mut(&mut info).cast(),
            size,
        ) != size
        {
            return None;
        }
        Some((
            (info.pti_total_user + info.pti_total_system) as f64 * timebase()?,
            info.pti_resident_size,
        ))
    }
}

#[test]
fn cpu_ticks_follow_the_host_timebase() {
    assert_eq!(usage(0), None);
    assert_eq!(tick_seconds(1, 0), None);
    assert_eq!(tick_seconds(1, 1).unwrap() * 1e9, 1.);
    assert!((tick_seconds(125, 3).unwrap() * 24_000_000. - 1.).abs() < 1e-10);
    assert!(timebase().is_some());
}
