//! Recent host CPU use, sampled independently of worker health requests.

use crate::context::{Context, blocking};
use std::{
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

const INTERVAL: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(3);

#[derive(Default)]
pub(super) struct CpuUsage(Mutex<Option<(Instant, u8)>>);

impl CpuUsage {
    pub fn percent(&self) -> Option<u8> {
        let sample = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (time, percent) = sample?;
        (time.elapsed() <= MAX_AGE).then_some(percent)
    }

    pub async fn sample(&self, context: &Context) {
        let mut previous = blocking(counters).await;
        while context.run(tokio::time::sleep(INTERVAL)).await.is_ok() {
            let (time, current) = blocking(|| (Instant::now(), counters())).await;
            let sample = previous
                .zip(current)
                .and_then(|(previous, current)| current.percent_since(previous))
                .map(|percent| (time, percent));
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = sample;
            previous = current;
        }
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Counters {
    active: u64,
    idle: u64,
}

impl Counters {
    fn percent_since(self, previous: Self) -> Option<u8> {
        let active = u128::from(self.active.checked_sub(previous.active)?);
        let idle = u128::from(self.idle.checked_sub(previous.idle)?);
        let percent = (active * 100).checked_div(active + idle)?;
        u8::try_from(percent).ok()
    }
}

#[cfg(target_os = "linux")]
fn counters() -> Option<Counters> {
    use std::io::{BufRead, BufReader};

    let mut stat = BufReader::new(std::fs::File::open("/proc/stat").ok()?);
    let mut line = String::new();
    stat.read_line(&mut line).ok()?;
    parse_linux(&line)
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux(line: &str) -> Option<Counters> {
    let mut fields = line.split_ascii_whitespace();
    if fields.next()? != "cpu" {
        return None;
    }
    let mut ticks = [0u64; 8];
    for tick in &mut ticks {
        *tick = fields.next()?.parse().ok()?;
    }
    // Guest ticks are already included in user and nice. Treat I/O wait as idle.
    let [user, nice, system, idle, iowait, irq, softirq, steal] = ticks;
    Some(Counters {
        active: [user, nice, system, irq, softirq, steal]
            .into_iter()
            .try_fold(0u64, u64::checked_add)?,
        idle: idle.checked_add(iowait)?,
    })
}

#[cfg(target_os = "macos")]
fn counters() -> Option<Counters> {
    use libc::{HOST_CPU_LOAD_INFO, HOST_CPU_LOAD_INFO_COUNT, mach_port_t};

    unsafe extern "C" {
        fn mach_port_deallocate(task: mach_port_t, name: mach_port_t) -> libc::kern_return_t;
    }

    let mut ticks = [0u32; HOST_CPU_LOAD_INFO_COUNT as usize];
    let mut count = HOST_CPU_LOAD_INFO_COUNT;
    // SAFETY: HOST_CPU_LOAD_INFO writes at most count integer words into ticks.
    // mach_host_self creates one send right and deallocate releases it in our task.
    #[allow(deprecated)]
    let status = unsafe {
        let host = libc::mach_host_self();
        let status = libc::host_statistics(
            host,
            HOST_CPU_LOAD_INFO,
            ticks.as_mut_ptr().cast(),
            &mut count,
        );
        mach_port_deallocate(libc::mach_task_self(), host);
        status
    };
    if status != libc::KERN_SUCCESS || count != HOST_CPU_LOAD_INFO_COUNT {
        return None;
    }
    let idle = u64::from(ticks[libc::CPU_STATE_IDLE as usize]);
    let total: u64 = ticks.into_iter().map(u64::from).sum();
    Some(Counters {
        active: total - idle,
        idle,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculates_host_usage_from_counter_deltas() {
        let before = parse_linux("cpu  100 20 30 40 50 60 70 80 2 3").unwrap();
        assert_eq!(
            before,
            Counters {
                active: 360,
                idle: 90
            }
        );
        let after = parse_linux("cpu  125 20 30 65 50 60 70 80 12 8").unwrap();
        assert_eq!(after.percent_since(before), Some(50));
        assert_eq!(before.percent_since(after), None);
        assert_eq!(after.percent_since(after), None);
        assert_eq!(parse_linux("cpu0 125 20 30 65 50 60 70 80"), None);
        assert_eq!(parse_linux("cpu 125 20 30 65 50 60 70"), None);
        assert_eq!(parse_linux("cpu 125 20 30 65 50 60 70 x"), None);
    }
}
