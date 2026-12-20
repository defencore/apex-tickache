//! Best-effort cgroup v2 quota measurements. Files are read only by the
//! existing host monitor, never by a writer, API request or network reader.
use std::{
    fs,
    path::{Component, Path, PathBuf},
    time::Instant,
};

pub(super) struct Monitor {
    dir: PathBuf,
    previous: Option<(Instant, u64)>,
}

fn counter(table: &str, key: &str) -> Option<u64> {
    table
        .lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(name, _)| *name == key)?
        .1
        .parse()
        .ok()
}

fn usage(current: u64, limit: u64, stats: &str) -> Option<f32> {
    if limit == 0 {
        return None;
    }
    // Exported files can fill the entire page cache. Count dirty pages,
    // writeback and tmpfs, but don't stall the worker on reclaimable files.
    let cache = counter(stats, "file")?
        .saturating_sub(counter(stats, "shmem")?)
        .saturating_sub(counter(stats, "file_dirty")?)
        .saturating_sub(counter(stats, "file_writeback")?);
    Some(100.0 * current.saturating_sub(cache) as f32 / limit as f32)
}

impl Monitor {
    pub(super) fn new() -> Self {
        let table = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        let delegated = std::env::var("TICKACHE_HISTORY_CGROUP").as_deref() == Ok("1");
        Self::from_membership(&table, delegated)
    }

    fn from_membership(table: &str, delegated: bool) -> Self {
        // A private cgroup namespace presents the current group as "/".
        // Do not follow parent components outside this mount.
        let mount = Path::new("/sys/fs/cgroup");
        let path = table
            .lines()
            .find_map(|s| s.strip_prefix("0::/"))
            .map(Path::new)
            .filter(|p| p.components().all(|c| matches!(c, Component::Normal(_))))
            .unwrap_or(Path::new(""));
        let mut dir = mount.join(path);
        // With DelegateSubgroup=recorder, unit-wide CPU and memory limits
        // cover both the recorder and its sibling conversion workers.
        if delegated && path.ends_with("recorder") {
            dir.pop();
        }
        Self {
            dir,
            previous: None,
        }
    }

    pub(super) fn sample(&mut self, now: Instant) -> (Option<f32>, Option<f32>) {
        (self.cpu(now), self.memory())
    }

    fn cpu(&mut self, now: Instant) -> Option<f32> {
        let previous = self.previous.take();
        let limits = fs::read_to_string(self.dir.join("cpu.max")).ok()?;
        let (quota, period) = limits.trim().split_once(' ')?;
        let quota: u64 = quota.parse().ok()?;
        let period: u64 = period.parse().ok()?;
        let current = counter(
            &fs::read_to_string(self.dir.join("cpu.stat")).ok()?,
            "usage_usec",
        )?;
        self.previous = Some((now, current));
        let (at, previous) = previous?;
        let elapsed = now.duration_since(at).as_secs_f64() * 1e6;
        if quota == 0 || period == 0 || elapsed == 0.0 {
            return None;
        }
        Some(
            (100.0 * current.checked_sub(previous)? as f64 * period as f64
                / (quota as f64 * elapsed)) as f32,
        )
    }

    fn memory(&self) -> Option<f32> {
        let number = |name| {
            fs::read_to_string(self.dir.join(name))
                .ok()?
                .trim()
                .parse()
                .ok()
        };
        let limit = number("memory.max")?;
        let current = number("memory.current")?;
        let stats = fs::read_to_string(self.dir.join("memory.stat")).ok()?;
        usage(current, limit, &stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delegated_monitor_follows_service_quota_without_escaping_the_mount() {
        let table = "0::/system.slice/apex-tickache.service/recorder\n";
        let service = Path::new("/sys/fs/cgroup/system.slice/apex-tickache.service");
        assert_eq!(Monitor::from_membership(table, true).dir, service);
        assert_eq!(
            Monitor::from_membership(table, false).dir,
            service.join("recorder")
        );
        for entry in ["0::/", "0::/../../recorder", "0:://outside/recorder"] {
            assert_eq!(
                Monitor::from_membership(entry, true).dir,
                Path::new("/sys/fs/cgroup")
            );
        }
    }

    #[test]
    fn clean_file_cache_does_not_pin_the_history_governor() {
        let stats = "file 500\nshmem 50\nfile_dirty 20\nfile_writeback 10\n";
        assert_eq!(usage(1000, 1000, stats), Some(58.0));
        assert_eq!(usage(1000, 1000, ""), None);
        assert_eq!(usage(1000, 0, stats), None);
    }

    #[test]
    fn quota_needs_two_readings_and_unlimited_cpu_is_ignored() -> std::io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut monitor = Monitor::new();
        monitor.dir = tmp.path().to_owned();
        fs::write(tmp.path().join("cpu.max"), "50000 100000\n")?;
        fs::write(tmp.path().join("cpu.stat"), "usage_usec 10000\n")?;
        let start = Instant::now();
        let elapsed = std::time::Duration::from_secs(1);
        assert_eq!(monitor.sample(start).0, None);
        fs::write(tmp.path().join("cpu.stat"), "usage_usec 510000\n")?;
        assert_eq!(monitor.sample(start + elapsed).0, Some(100.0));
        fs::write(tmp.path().join("cpu.max"), "max 100000\n")?;
        assert_eq!(monitor.sample(start + 2 * elapsed).0, None);
        Ok(())
    }
}
