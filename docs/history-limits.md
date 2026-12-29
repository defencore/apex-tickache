# Linux limits for History workers

Use this optional profile when the recorder shares a small VPS with archive conversions. The standard unit leaves the cgroup filesystem read-only and hard limits disabled. The profile keeps the recorder in the service's `recorder` subgroup and puts archive workers in its sibling `history`. The worker waits for a request until its admission checks pass.

Choose a [low-priority sequential job](../README.md#queue-historical-exports) to checkpoint a temporary result after each complete archive period. For a long date range choose [Save on server](../README.md#save-history-on-the-server) to keep completed parts indefinitely. Check [application limits](../README.md#protect-live-recording-during-exports) before adding kernel limits. All priorities share the same resource budget.

## What the limits cover

The [History calendar](../README.md#download-historical-data) includes both selected UTC dates. Estimate download work from the exchange periods that overlap those days. One UTC day can require 24 hourly files or span two daily files on a UTC+8 exchange.

The kernel applies a single budget to all History processes in the worker subgroup, including any overlapping archive scans. The recorder keeps its own live streams, downloader, checksums, result file writes and HTTP transfers. Those operations still use Tickache's application limits. A worker block I/O cap only affects requests charged to the worker on the selected device. It cannot cap those parent writes, page cache hits or network traffic.

The recorder checks multi-file exports in groups of up to three archives. It yields the execution slot between groups to eligible waiting work. The export preflight budget starts at 30 seconds and adds one second per file beyond 31. It includes host permit waits and excludes time paused for critical load or given to another job. Interactive listings use the same formula for their overall deadline and report incomplete checks as `unknown`. [History range settings](../README.md#history-range-settings) bound each ordinary request and can reduce the size of a server export part. They do not cap the full server export. Storage, CPU and network limits still apply. If a job fails with status 504, reduce the range or retry later.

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

For [multi-year server exports](../README.md#save-history-on-the-server), budget for all published parts plus the shared History scratch space, live recordings and free-space reserve. Server exports use scratch space for inputs only. Output stays under `TICKACHE_DATA_DIR/exports` on the same filesystem until you remove it. The live cache size limit does not apply to these files. The output and its temporary inputs preserve at least 2 GiB of free space or the live reserve plus 64 MiB, whichever is larger. Inspect free space on the recorder and its backing storage before starting. A container's filesystem can report more free space than the host volume or thin pool can supply.

To reclaim storage, an administrator can [delete a saved export](../README.md#delete-a-saved-export) from **History → Saved on server** once all server exports have stopped. Cancelling a run keeps its completed files. The size shown is logical. Shared files stay on disk while other exports still link to them or a download holds them open.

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
  server_export: (.server_export | if . then
    {key, schema_version, state, job_id, order, from_ms, to_ms, next_ms,
     part_from_ms, part_to_ms, parts, rows, bytes, missing_bars,
     error, retry_at_ms} else null end),
  limits: (.limits | {pressure, effective_cpu_percent, effective_download_bps,
                      output_bps, used_bytes, scratch_bytes}),
  jobs: [.jobs[] | {id, state, converted, reused_periods, checkpoint_files,
                    effective_to_ms, checkpoint_next_ms, error}]
}'
```

The queue reports application targets. The kernel caps remain in force when those targets change. At `critical` pressure the service holds new input and conversion automatically. A job may still say `running`. Wait for pressure to fall. Only a manually paused job needs **Resume**.

For **Save on server**, match `job_id` to the transient job for the current part, which covers `[part_from_ms, part_to_ms)`. Track the time span completed in this run using `server_export.order` and `next_ms`.

| Order | Completed duration in milliseconds | Remaining interval |
| --- | --- | --- |
| `newest_first` (default) | `to_ms - next_ms` | `[from_ms, next_ms)` |
| `oldest_first` | `next_ms - from_ms` | `[next_ms, to_ms)` |

The default publishes one exchange archive period at a time. Kline uses up to 31 days per part in either order. To continue interrupted work, submit the same export again. Switching order preserves the key. The recorder verifies and reuses previously published parts, which may vary in size. Keep the returned `key` and effective bounds so a [consumer can read committed parts](../README.md#read-saved-history-parts) even after a restart. During a newest-first run, refresh the parts list from the beginning to discover earlier files. Monitor free space separately as saved parts accumulate. `limits.used_bytes` covers scratch usage only.

For temporary queued Kline exports, compare `checkpoint_next_ms` with `effective_to_ms` to track the remaining range. Identical requests can share a waiting job before it selects its closing boundary. Once selected, that boundary survives retries and restarts, even if a missing or damaged file forces the download to start over. Submit a new request after rollover to include a newly closed candle. Use the recorder's `server_ms` as the UTC time reference.

If startup fails, inspect `journalctl -u apex-tickache.service -b`. To roll back, move the drop-in outside the unit's drop-in directory, clear the cgroup, memory and device settings from the environment file, reload systemd and restart the unit. The separate worker process can remain enabled without kernel caps.

See the [Linux cgroup v2 controller reference](https://docs.kernel.org/admin-guide/cgroup-v2.html), [systemd delegation guide](https://systemd.io/CGROUP_DELEGATION/) and [systemd resource controls](https://www.freedesktop.org/software/systemd/man/latest/systemd.resource-control.html).
