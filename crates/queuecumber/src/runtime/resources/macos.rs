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

pub(super) fn usage(pid: u32) -> Option<(f64, u64)> {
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
            (info.pti_total_user + info.pti_total_system) as f64 / 1e9,
            info.pti_resident_size,
        ))
    }
}
