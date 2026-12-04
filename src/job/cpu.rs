//! Recent host CPU use, sampled independently of worker health requests.

use crate::context::{Context, blocking};
use std::{
    collections::VecDeque,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

const INTERVAL: Duration = Duration::from_secs(1);
const WINDOW: Duration = Duration::from_secs(15);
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
        let mut history = History::default();
        let mut timer = tokio::time::interval(INTERVAL);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while context.run(timer.tick()).await.is_ok() {
            let (time, current) = blocking(|| (Instant::now(), counters())).await;
            let sample = history.record(time, current).map(|percent| (time, percent));
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = sample;
        }
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

#[derive(Default)]
struct History(VecDeque<(Instant, Counters)>);

impl History {
    fn record(&mut self, time: Instant, current: Option<Counters>) -> Option<u8> {
        let Some(current) = current else {
            self.0.clear();
            return None;
        };
        if self.0.back().is_some_and(|&(previous_time, previous)| {
            time.duration_since(previous_time) > MAX_AGE
                || current.active < previous.active
                || current.idle < previous.idle
        }) {
            self.0.clear();
        }
        self.0.push_back((time, current));
        // Keep the closest snapshot at or before the start of the window.
        while self
            .0
            .get(1)
            .is_some_and(|&(next, _)| time.duration_since(next) >= WINDOW)
        {
            self.0.pop_front();
        }
        current.percent_since(self.0.front()?.1)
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
    fn averages_recent_ticks_and_drops_old_load() {
        let mut history = History::default();
        let start = Instant::now();
        let mut record = |seconds, active, idle| {
            history.record(
                start + Duration::from_secs(seconds),
                Some(Counters { active, idle }),
            )
        };
        assert_eq!(record(0, 0, 0), None);
        for second in 1..15 {
            assert_eq!(record(second, 0, second * 100), Some(0));
        }
        assert_eq!(record(15, 100, 1400), Some(6));
        assert_eq!(record(16, 200, 1400), Some(13));
        for second in 17..29 {
            record(second, (second - 14) * 100, 1400);
        }
        assert_eq!(record(29, 1500, 1400), Some(100));
    }

    #[test]
    fn starts_a_fresh_window_after_an_interruption() {
        let mut history = History::default();
        let start = Instant::now();
        let mut record =
            |seconds, counters| history.record(start + Duration::from_secs(seconds), counters);
        let ticks = |active, idle| Some(Counters { active, idle });
        assert_eq!(record(0, ticks(0, 0)), None);
        assert_eq!(record(1, ticks(100, 0)), Some(100));
        assert_eq!(record(2, None), None);
        assert_eq!(record(3, ticks(300, 0)), None);
        assert_eq!(record(4, ticks(300, 100)), Some(0));
        assert_eq!(record(8, ticks(700, 100)), None);
        assert_eq!(record(9, ticks(800, 100)), Some(100));
        assert_eq!(record(10, ticks(0, 0)), None);
        assert_eq!(record(11, ticks(0, 100)), Some(0));
    }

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
