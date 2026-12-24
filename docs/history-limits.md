# Linux limits for History workers

Use this optional profile when the recorder shares a small VPS with archive conversions. The standard unit leaves the cgroup filesystem read-only and hard limits disabled. The profile keeps the recorder in the service's `recorder` subgroup and puts archive workers in its sibling `history`. The worker waits for a request until its admission checks pass.

Start with a [low-priority sequential export](../README.md#queue-historical-exports) to limit temporary disk use and save progress after each complete period. Check [application limits](../README.md#protect-live-recording-during-exports) before adding kernel limits. All priorities share the same resource budget.

## What the limits cover

The kernel applies a single budget to all History processes in the worker subgroup, including any overlapping archive scans. The recorder keeps its own live streams, downloader, checksums, result file writes and HTTP transfers. Those operations still use Tickache's application limits. A worker block I/O cap only affects requests charged to the worker on the selected device. It cannot cap those parent writes, page cache hits or network traffic.

The recorder checks multi-file exports in groups of up to three archives. It yields the execution slot between groups to eligible waiting work. The 30-second preflight budget includes host permit waits and excludes time given to another job. If a job fails with status 504, reduce the range or retry later.

Public REST queries run in the recorder, outside the archive worker subgroup. Follow the [public History request limits](../README.md#download-historical-data) even when cgroup limits are enabled. Split MEXC Spot aggregate intervals at one hour. For Binance recent aggregates, follow `next_after_id` only after committing the returned rows. Check `id_gap` separately from the page limit. A full Bybit page can omit fills at its first millisecond, even with a matching lower bound.

The adaptive governor still backs off under pressure. With this profile it measures any service-wide CPU and memory quotas at the shared parent. A unit-wide `CPUQuota=` or `MemoryMax=` applies to both groups together. Leave enough headroom for live streams, journals, the downloader, page cache and the OS.

| Setting | Profile value | Effect |
| --- | --- | --- |
| `TICKACHE_HISTORY_WORKER` | `process` | Required for kernel limits. |
| `TICKACHE_HISTORY_CGROUP` | `1` | Opt in to the delegated cgroup. The application default is `0`. |
| `TICKACHE_HISTORY_CPU_PERCENT` | `40` | Maximum CPU time in each 100 ms period, as a percentage of one logical CPU. Accepts 1 to 100. Also used for application pacing. |
| `TICKACHE_HISTORY_MEMORY_BYTES` | `134217728` | 128 MiB of memory charged to the worker group. Accepts positive multiples of 65536 bytes. The worker's swap limit is zero where available. |
| `TICKACHE_HISTORY_IO_DEVICE` | Unset | Optional decimal block device number in `MAJOR:MINOR` form. Requires the `io` controller. |
| `TICKACHE_HISTORY_IO_BPS` | `8388608` | Per-direction bytes per second when a device is selected. Omit this setting when the device is unset. Short bursts are possible. |

The kernel can briefly exceed the memory cap during reclaim. A worker that runs out of memory can be killed, failing that export. Its in-flight output is discarded on a background job. For a direct download, discard the incomplete transfer. Existing charges incurred during process startup can remain with the recorder until freed. These limits manage resources within a trusted service. All processes use the same service identity.

## Prepare the host

Use systemd 254 or newer with a unified cgroup v2 mount at `/sys/fs/cgroup`. The sample expects the [standard service](../deploy/apex-tickache.service) in `system.slice`, an unprivileged service identity and an ordinary host cgroup namespace. A container with a read-only cgroup mount or no delegation cannot use this profile.

```sh
systemctl --version
stat -fc %T /sys/fs/cgroup
cat /sys/fs/cgroup/cgroup.controllers
systemctl show apex-tickache.service -p Slice -p ControlGroup
```

Look for `cgroup2fs`, the `cpu` and `memory` controllers, and `Slice=system.slice`. The [drop-in](../deploy/history-limits.conf) requests controller delegation and explicitly confines writable cgroup access to the service subtree. If you use a custom slice, match its unit path in `ReadWritePaths=`. Keep `DynamicUser=yes`, the empty capability set and `NoNewPrivileges=yes`.

For optional device limits, inspect the mounted filesystem and its underlying whole disk or mapped device. Check which device the kernel accounts for in `io.stat`. A partition's device number may differ from the throttling device. Some virtual disks and network filesystems do not support per-device throttling.

```sh
findmnt -T /var/lib/apex-tickache
lsblk -o NAME,MAJ:MIN,TYPE,MOUNTPOINTS
```

## Enable and verify

Run the following on a staging host from the repository root. Installing the drop-in requires an administrator. The recorder itself continues to run unprivileged. Schedule a maintenance window before restarting an active recorder. A restart interrupts live capture.

```sh
sudo install -D -m 0644 deploy/history-limits.conf \
  /etc/systemd/system/apex-tickache.service.d/history-limits.conf
```

For device limits, add `io` to the `Delegate=cpu memory` line of the installed drop-in and set `TICKACHE_HISTORY_IO_DEVICE` in `/etc/apex-tickache.env` using the confirmed device number. Set `TICKACHE_HISTORY_IO_BPS` there if the default rate is unsuitable. Check existing entries in that file because they take precedence over `Environment=` assignments.

```sh
sudo systemctl daemon-reload
sudo systemd-analyze verify "$(systemctl show -p FragmentPath --value apex-tickache.service)"
sudo systemctl restart apex-tickache.service
systemctl status apex-tickache.service
```

Tickache derives the unit path from its own membership, enables only the controllers it needs and validates the worker subgroup before startup completes. Invalid limits, unavailable delegation or an unsupported platform stop startup when this profile is requested. Before sending each archive request, Tickache checks the configured caps, moves the child and verifies membership. A failed check aborts that conversion.

Queue a real **Exchange archive** export for a period that has no ready output. Inspect the groups while conversion is active. A shared job ID (`reused: true`) or a period copied from an existing export (`reused_periods`) can skip conversion. Recent trades and exchange samples run in the recorder. They cannot verify the archive worker limits.

```sh
unit=$(systemctl show -p ControlGroup --value apex-tickache.service)
base="/sys/fs/cgroup${unit}"
cat "$base/recorder/cgroup.procs"
cat "$base/history/cgroup.procs"
cat "$base/history/cpu.max" "$base/history/memory.max"
cat "$base/history/cpu.stat" "$base/history/memory.events"
test ! -f "$base/history/io.max" || cat "$base/history/io.max" "$base/history/io.stat"
```

The main PID must remain under `recorder`. Expect `40000 100000` and `134217728` with the example settings. Worker PIDs come and go. Check `nr_throttled` in `cpu.stat`, `oom_kill` in `memory.events` and the selected device counters in `io.stat`. Check live queue depth, ID continuity and receive latency separately during the [soak test](soak.md).

Compare those counters with the queue using **API → History → Export queue** or the [reader helper](../README.md#read-only-access) and `jq`. Point the helper at an existing reader token for this instance. The standard Linux unit stores the file at `/var/lib/apex-tickache/reader-token` once a reader has been provisioned.

```sh
tickache_read "$API/history/jobs" | jq '{
  server_ms,
  limits: (.limits | {pressure, effective_cpu_percent, effective_download_bps,
                      output_bps, used_bytes, scratch_bytes}),
  jobs: [.jobs[] | {id, state, converted, reused_periods, checkpoint_files,
                    effective_to_ms, checkpoint_next_ms, error}]
}'
```

The queue reports application targets. The kernel caps remain in force when those targets change. At `critical` pressure the service holds new input and conversion automatically. A job may still say `running`. Wait for pressure to fall. Only a manually paused job needs **Resume**.

For Kline exports, compare `checkpoint_next_ms` with `effective_to_ms` to track the remaining range. Identical requests can share a waiting job before it selects its closing boundary. Once selected, that boundary survives retries and restarts, even if a missing or damaged file forces the download to start over. Submit a new request after rollover to include a newly closed candle. Use the recorder's `server_ms` as the UTC time reference.

If startup fails, inspect `journalctl -u apex-tickache.service -b`. To roll back, move the drop-in outside the unit's drop-in directory, clear the cgroup, memory and device settings from the environment file, reload systemd and restart the unit. The separate worker process can remain enabled without kernel caps.

See the [Linux cgroup v2 controller reference](https://docs.kernel.org/admin-guide/cgroup-v2.html), [systemd delegation guide](https://systemd.io/CGROUP_DELEGATION/) and [systemd resource controls](https://www.freedesktop.org/software/systemd/man/latest/systemd.resource-control.html).
