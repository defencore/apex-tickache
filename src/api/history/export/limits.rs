//! Optional kernel limits for the archive decoder. The parent establishes
//! the policy at startup and admits a child before sending its first request.
//! Neither an API parameter nor an environment variable supplies a path.
use anyhow::{Context, Result, ensure};
use std::{
    env, fs,
    io::Write,
    path::{Path, PathBuf},
};

const ENABLE: &str = "TICKACHE_HISTORY_CGROUP";
const MEMORY: &str = "TICKACHE_HISTORY_MEMORY_BYTES";
const DEVICE: &str = "TICKACHE_HISTORY_IO_DEVICE";
const RATE: &str = "TICKACHE_HISTORY_IO_BPS";

struct Policy {
    cpu: String,
    memory: String,
    io: Option<(String, u64)>,
}

fn configured() -> Result<Option<Policy>> {
    policy(|name| match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    })
}

fn policy(get: impl Fn(&str) -> Result<Option<String>>) -> Result<Option<Policy>> {
    match get(ENABLE)?.as_deref() {
        None | Some("0") => {
            ensure!(
                get(MEMORY)?.is_none() && get(DEVICE)?.is_none() && get(RATE)?.is_none(),
                "History worker hard limits require {ENABLE}=1"
            );
            return Ok(None);
        }
        Some("1") => (),
        _ => anyhow::bail!("{ENABLE} expects 0 or 1"),
    }
    ensure!(
        get("TICKACHE_HISTORY_WORKER")?.as_deref() == Some("process"),
        "{ENABLE}=1 requires TICKACHE_HISTORY_WORKER=process"
    );
    let number = |name, default| -> Result<u64> {
        get(name)?
            .map(|v| v.parse().with_context(|| format!("Invalid {name}")))
            .unwrap_or(Ok(default))
    };
    let percent = number("TICKACHE_HISTORY_CPU_PERCENT", 40)?;
    ensure!(
        (1..=100).contains(&percent),
        "Invalid History CPU percentage"
    );
    let memory = number(MEMORY, 128 << 20)?;
    // Avoid rounding a requested cap up to a larger kernel page.
    ensure!(
        memory > 0 && memory.is_multiple_of(65536),
        "{MEMORY} must be a positive multiple of 65536"
    );
    let io = if let Some(device) = get(DEVICE)? {
        let (major, minor) = device.split_once(':').context("Expected MAJOR:MINOR")?;
        let major = major.parse::<u32>().context("Invalid IO device major")?;
        let minor = minor.parse::<u32>().context("Invalid IO device minor")?;
        let bps = number(RATE, 8 << 20)?;
        ensure!((1..u64::MAX).contains(&bps), "Invalid {RATE}");
        Some((format!("{major}:{minor}"), bps))
    } else {
        ensure!(get(RATE)?.is_none(), "{RATE} requires {DEVICE}");
        None
    };
    Ok(Some(Policy {
        cpu: format!("{} 100000", percent * 1000),
        memory: memory.to_string(),
        io,
    }))
}

fn service_path(table: &str) -> Result<PathBuf> {
    let path = table
        .lines()
        .find_map(|s| s.strip_prefix("0::/"))
        .context("History limits require unified cgroup v2")?;
    let unit = path
        .strip_suffix("/recorder")
        .context("Expected DelegateSubgroup=recorder")?;
    ensure!(
        unit.ends_with(".service") && unit.split('/').all(|s| !matches!(s, "" | "." | "..")),
        "Expected a delegated service cgroup"
    );
    Ok(Path::new("/sys/fs/cgroup").join(unit))
}

fn service() -> Result<PathBuf> {
    ensure!(
        cfg!(target_os = "linux"),
        "{ENABLE} requires Linux cgroup v2"
    );
    let root = service_path(&fs::read_to_string("/proc/self/cgroup")?)?;
    verify_directory(&root)?;
    let me = std::process::id().to_string();
    ensure!(
        fs::read_to_string(root.join("recorder/cgroup.procs"))?
            .lines()
            .any(|s| s == me),
        "Recorder membership mismatch"
    );
    Ok(root)
}

fn verify_directory(dir: &Path) -> Result<()> {
    ensure!(dir.canonicalize()? == dir, "Unexpected cgroup alias");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let uid = fs::metadata("/proc/self")?.uid();
        ensure!(
            uid != 0 && fs::metadata(dir)?.uid() == uid,
            "Expected an unprivileged service with its own delegated cgroup"
        );
    }
    Ok(())
}

// Never create or truncate controller files. A missing controller is an error.
fn set(path: &Path, value: &str) -> Result<()> {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|mut f| f.write_all(value.as_bytes()))
        .with_context(|| format!("Cannot set {}", path.display()))
}

impl Policy {
    fn check(&self, worker: &Path) -> Result<()> {
        for (name, expected) in [("cpu.max", &self.cpu), ("memory.max", &self.memory)] {
            ensure!(
                fs::read_to_string(worker.join(name))?.trim() == expected,
                "History worker {name} mismatch"
            );
        }
        let swap = worker.join("memory.swap.max");
        if swap.try_exists()? {
            ensure!(
                fs::read_to_string(swap)?.trim() == "0",
                "History worker swap limit changed"
            );
        }
        if let Some((device, bps)) = &self.io {
            let settings = fs::read_to_string(worker.join("io.max"))?;
            let read = format!("rbps={bps}");
            let write = format!("wbps={bps}");
            ensure!(
                settings.lines().any(|line| {
                    let mut fields = line.split_ascii_whitespace();
                    fields.next() == Some(device.as_str())
                        && fields.clone().any(|v| v == read)
                        && fields.any(|v| v == write)
                }),
                "History worker io.max mismatch"
            );
        }
        Ok(())
    }

    fn install(&self, root: &Path) -> Result<()> {
        // Migration between siblings requires write access to their common
        // ancestor's cgroup.procs as well as the destination's cgroup.procs.
        fs::OpenOptions::new()
            .write(true)
            .open(root.join("cgroup.procs"))?;
        set(
            &root.join("cgroup.subtree_control"),
            if self.io.is_some() {
                "+cpu +memory +io"
            } else {
                "+cpu +memory"
            },
        )?;
        let dir = root.join("history");
        if !dir.try_exists()? {
            fs::create_dir(&dir)?;
        }
        verify_directory(&dir)?;
        ensure!(
            fs::read_to_string(dir.join("cgroup.events"))?
                .lines()
                .any(|v| v == "populated 0"),
            "History worker cgroup is busy"
        );
        fs::OpenOptions::new()
            .write(true)
            .open(dir.join("cgroup.procs"))?;
        set(&dir.join("cpu.max"), &self.cpu)?;
        set(&dir.join("memory.max"), &self.memory)?;
        let swap = dir.join("memory.swap.max");
        if swap.try_exists()? {
            set(&swap, "0")?;
        }
        if let Some((device, bps)) = &self.io {
            set(
                &dir.join("io.max"),
                &format!("{device} rbps={bps} wbps={bps}"),
            )?;
        }
        self.check(&dir)
    }
}

pub(super) fn validate() -> Result<()> {
    if let Some(limits) = configured()? {
        limits
            .install(&service()?)
            .context("Cannot configure History worker cgroup")?;
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn attach(pid: u32) -> Result<()> {
    if let Some(limits) = configured()? {
        // cgroup.procs interprets PID zero as the writing process itself.
        ensure!(pid != 0 && pid != std::process::id(), "Invalid decoder PID");
        let root = service()?;
        let child = fs::read_to_string(format!("/proc/{pid}/cgroup"))?;
        ensure!(service_path(&child)? == root, "Unexpected decoder cgroup");
        let dir = root.join("history");
        verify_directory(&dir)?;
        limits.check(&dir)?;
        let procs = dir.join("cgroup.procs");
        let pid = pid.to_string();
        set(&procs, &pid)?;
        ensure!(
            fs::read_to_string(procs)?.lines().any(|s| s == pid),
            "Failed to isolate History decoder"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enabled(extra: &[(&str, &str)]) -> Result<Policy> {
        policy(|name| {
            let value = match name {
                ENABLE => Some("1"),
                "TICKACHE_HISTORY_WORKER" => Some("process"),
                _ => extra.iter().find_map(|&(k, v)| (name == k).then_some(v)),
            };
            Ok(value.map(String::from))
        })?
        .context("Missing policy")
    }

    #[test]
    fn optional_limits_need_a_process_and_valid_controller_values() {
        assert!(policy(|_| Ok(None)).unwrap().is_none());
        assert!(policy(|k| Ok((k == ENABLE).then(|| "1".into()))).is_err());
        assert!(policy(|k| Ok((k == MEMORY).then(|| "1048576".into()))).is_err());
        for bad in [
            (DEVICE, "8:0 rbps=max"),
            (DEVICE, "8:0\n8:1"),
            (RATE, "1024"),
            ("TICKACHE_HISTORY_CPU_PERCENT", "101"),
            (MEMORY, "0"),
            (MEMORY, "65537"),
        ] {
            assert!(enabled(&[bad]).is_err());
        }
    }

    #[test]
    fn only_a_recorder_leaf_inside_a_service_is_eligible() {
        assert_eq!(
            service_path("0::/system.slice/apex-tickache.service/recorder\n").unwrap(),
            Path::new("/sys/fs/cgroup/system.slice/apex-tickache.service")
        );
        for bad in [
            "0::/recorder",
            "0::/system.slice/recorder",
            "0::/a.service/history",
            "0:://a.service/recorder",
            "0::/../../a.service/recorder",
            "1:cpu:/a.service/recorder",
        ] {
            assert!(service_path(bad).is_err());
        }
    }

    #[test]
    fn admission_requires_all_caps_on_the_exact_device() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path();
        let limits = enabled(&[(DEVICE, "8:0"), (RATE, "1048576")])?;
        fs::write(base.join("cpu.max"), "40000 100000\n")?;
        fs::write(base.join("memory.max"), "134217728\n")?;
        assert!(limits.check(base).is_err());
        let io = base.join("io.max");
        fs::write(
            &io,
            "8:0 wbps=1048576 rbps=max\n8:1 rbps=1048576 wbps=1048576\n",
        )?;
        assert!(limits.check(base).is_err());
        fs::write(io, "8:0 wbps=1048576 rbps=1048576 wiops=max\n")?;
        limits.check(base)?;
        fs::write(base.join("cpu.max"), "max 100000\n")?;
        assert!(limits.check(base).is_err());
        Ok(())
    }
}
