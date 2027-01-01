# Shale — Storage Node

## 22. Storage Node Internals

### 22.1 HDD layout

Each HDD is an independent filesystem.

```text
Storage Node
├─ OS            → SSD/NVMe (OS, binaries, logs only)
├─ HDD 01        → XFS
├─ HDD 02        → XFS
├─ HDD 03        → XFS
└─ ...
```

- No hardware RAID, no mdraid, no multi-HDD ZFS pool
- One XFS (or ext4) filesystem per HDD, **with its journal on the same HDD**.
  An external journal on a shared SSD would save one seek per lamina, but it
  would turn one SSD failure into the loss of every filesystem on the node,
  which breaks the per-device failure isolation.
- **Inodes large enough to hold the lamina record inline**
  ([§23.1](#231-self-describing-laminae)): `mkfs.xfs -i size=1024` (the
  512-byte default also fits, with little margin) and `mkfs.ext4 -I 512`.
  ext4's default 256-byte inode leaves about 96 bytes for inline attributes,
  so the record would land in a separate block: one extra write per lamina
  and one extra random read per inode on every scan, which defeats
  [§29](09-operations.md#29-metadata-index). The cost of the larger inode is
  under 0.01% of a 16 TB sink.
- HBA in IT/JBOD mode
- Never use `/dev/sdX` as identity. A device is identified by its WWN/serial,
  and the sink on it by the label written at its root ([§9](02-data-model.md#9-identity)).

### 22.2 Sinks and devices

A **Sink** is where Shale stores laminae: a directory registered on a node,
with its own label, capacity, pressure state, and GC. Placement chooses sinks,
and a lamina's location is `(sink_id, lamina_key)`.

A **Device** is the physical block device under a sink. The node detects it at
registration (`st_dev` → block device → WWN/serial; for a volume Shale cannot
see through, such as a RAID set, NAS mount, or cloud volume, the filesystem
UUID). The **device**, not the sink, is:

- the **I/O unit**: one Device Queue per device, shared by all its sinks ([§24](#24-device-queue-and-scheduling));
- the **failure domain**: placement spreads sets across devices ([§11](03-placement.md#11-placement)), and
  health and quarantine are tracked per device ([§27](09-operations.md#27-node--device--sink-health-and-quarantine)).

**In production each HDD is one device holding exactly one sink, mounted
whole.** The documents still keep the terms apart. *Sink* is where laminae
live (placement, location, capacity, GC). *Device* is what fails and whose
queue schedules I/O. *HDD* is used only for hardware and media behavior. A machine
is a *host*, never a device ([§9](02-data-model.md#9-identity)).

Other layouts are supported for low-budget deployments and testing:

| Layout | Typical use | Notes |
|---|---|---|
| One sink per whole HDD | production | capacity and free space from `statfs` |
| Directory sink on a shared filesystem | single-HDD nodes, existing RAID/NAS/cloud volumes | `capacity` required |
| ZFS dataset | an existing pool with its own redundancy | `capacity` = the dataset's quota; the **pool** is the device (below) |
| Several sinks on one device | tests only | no spread benefit; node warns in its heartbeat |
| tmpfs or container directory | CI, development | no `O_DIRECT`; buffered fallback. tmpfs needs Linux 6.6 or later, mounted with `user_xattr` |

A volume with redundancy underneath (RAID, NAS) counts as a single device.
Shale neither sees nor relies on that redundancy.

**ZFS.** A dataset is a directory sink, and the **pool** is the device: the
node uses the pool GUID as the device identity, not the dataset's own
filesystem ID. Two datasets of one pool are therefore two sinks on one
device, which the node warns about, and a pool with several vdevs is still
one device, because every dataset stripes across all of them. A vdev cannot
be a device on its own. Dataset properties that suit lamina data:

```text
recordsize=1M  compression=off  xattr=sa  dnodesize=auto  atime=off
primarycache=metadata  logbias=throughput  quota=<the sink's capacity>
```

`xattr=sa` is what keeps the record inline on ZFS; the default stores
attributes as hidden directories. `primarycache=metadata` keeps the ARC from
caching lamina data, which is [§22.4](#224-bypass-the-page-cache) by other
means. The probe reports what the OpenZFS version provides: true direct I/O
from OpenZFS 2.3 with `direct=standard`, buffered before that. `fallocate`
reservations mean nothing on a copy-on-write filesystem, and the probe's
"no" is harmless there. The pool's parity or mirroring makes the device one
that survives a disk; Shale neither sees nor needs that, and it costs
nothing beyond the pool's own capacity. The node reads the dataset's
properties when it opens the sink: the capacity is the `quota` (or
`refquota`) when none is declared, the probe answers direct I/O only with
`direct=standard` or `always` and an inline record only with `xattr=sa`,
and every recommended property that is off goes into the sink's
capability warnings, which the heartbeat carries and `shale sink get`
shows.

```yaml
storage:
  sinks:
    - path: /mnt/hdd01           # whole-HDD mount: device and capacity detected
    - path: /srv/shale/a
      capacity: 500GiB           # required when the filesystem is shared
    - path: /tank/cctv           # a ZFS dataset: the pool is the device, its quota the capacity
      device_workers: 4          # the pool serves several reads at once (§24)
      read_ahead: 1              # and answers each slower than a lone disk (§17.3)
```

A pool, unlike a lone disk, serves several requests at once, and one shared
with other workloads answers each read more slowly. Its sinks usually want
`device_workers` and `read_ahead` above their defaults, which suit one HDD.

**Capacity on a shared filesystem.** A sink with a declared `capacity`
accounts for its own usage: the files in the sink, the extents reserved for
uploads in progress, and unlinked files still held open by readers ([§18](05-read-path.md#18-delete-during-read)),
which the node knows because it owns those descriptors. Its pressure state
([§21](06-retention-gc.md#21-lazy-gc)) is the worse of two measures: headroom within `capacity`, and the
filesystem's real free space. Other tenants can fill a shared filesystem, so
the second one remains a hard floor. Below the critical watermark the node
refuses new uploads on the sink by itself ([§21.1](06-retention-gc.md#211-watermarks)).
A `capacity` the node cannot read (`200Gi`, `50%`, a negative number) is
refused at start, naming the sink: taken as none declared, the sink would
count the whole filesystem as its own.

**Which disk is at the path.** A mount point is a directory whether or not its
disk is mounted, so a sink is what its label says
([§23.1](#231-self-describing-laminae)), and never merely its path:

- *At startup*, the node compares each path with the sink it had the last time
  (`sinks.json` in the state directory). A path that had a sink and has none, or
  another, stops the node from starting; one that never had any becomes a new
  sink ([§28.4](09-operations.md#284-changing-the-disk-under-a-node)).
- *While it runs*, the node holds the sink's directory open, which keeps the
  filesystem from being unmounted (`umount` answers "target is busy"), and
  before every request compares it with what is at the path. A disk unmounted
  all the same (`umount -l`), or another mounted over it, takes the sink out
  of service: uploads are answered `410`, reads `503`, nothing is written,
  deleted, reported missing or reconciled there, and the heartbeat reports the
  sink no more, but a warning that names it
  ([§28.3](09-operations.md#283-node-failure-and-device-re-homing)). It is back
  in service at the first heartbeat that finds its own label, on its own
  device, at the path.

Sinks are always listed explicitly. An idea that is recorded but not
planned: a node could find the unused disks of labeled machines and format
them into sinks after an operator's claim, the way Rook does
([§36.2](13-configuration.md#362-open-decisions)).

**Capability probe.** At registration the node tests the sink's filesystem:

| Feature | Required | Without it |
|---|---|---|
| user xattrs | **yes** | registration fails, because self-describing metadata and upload state live there ([§23.1](#231-self-describing-laminae), [§12.2](04-write-path.md#122-resumable-part-uploads)) |
| inline record | no | the probe reads the inode size and warns when the record cannot stay inline ([§22.1](#221-hdd-layout)) |
| `O_DIRECT` | no | buffered writes, `fsync` at commit; page-cache effects return ([§22.4](#224-bypass-the-page-cache)) |
| `fallocate` | no | no extent reservation; laminae may fragment |

Probe results are reported in heartbeats and shown by `shale sink ls`.

**Development mode.** `shale serve all --dev <dir>` runs the Control Plane
and one Storage Node in one process, with a single directory sink
([§34.7](11-deployment.md#347-single-machine)). The multi-sink warning is
suppressed.

### 22.3 No SSD in the data path

**Lamina data is never written to SSD/NVMe**, not even temporarily. There is
no persistent spool. Reasons:

- A persistent spool writes every byte twice and would wear out SSDs quickly
  (a node ingesting 5 GB/s writes ~430 TB/day).
- A spool's main job was to protect data that the producer had already been
  told was stored. Under the commit contract in [§12](04-write-path.md#12-write-path), the producer keeps
  the segment until the data is durable on HDD, so nothing needs protecting.

The only buffer is a bounded pool of RAM **part buffers** ([§12.2](04-write-path.md#122-resumable-part-uploads)).

### 22.4 Bypass the page cache

This is about the page cache, not swap. Swap should be disabled or unused.

With buffered writes, data first becomes dirty pages and the kernel flushes it
in the background. With many devices writing at once, the global dirty limit is
shared: one slow device can throttle writers to every other device, and a large
`dirty_ratio` just produces larger `fsync` stalls. More RAM does not solve this.

Shale already stages each part in its own RAM buffer, so it writes parts with
**`O_DIRECT`** at aligned offsets. Reads also use `O_DIRECT`
with Shale's own chunking and prefetch ([§17](05-read-path.md#17-read-path)). Memory use is then explicit, and
each device sees exactly the I/O its Device Queue issued.

### 22.5 Sequential I/O on HDD

What matters is not whether the OS "knows" the I/O is sequential, but:

- large contiguous extents are allocated (`fallocate` the full size up front),
- I/O from different laminae is not interleaved on a device (one Device Queue),
- `fsync` is rare (at the end of each lamina),
- the filesystem does not fragment.

Rough time scales: kernel scheduling µs to tens of µs, HDD seek a few ms, one
7200rpm revolution ≈ 8.3 ms.

## 23. Lamina Model and Storage Format

An **Lamina** is the unit of storage and is immutable.

### 23.1 Self-describing laminae

Each lamina file carries its own metadata in an **inline extended attribute**
(`user.shale`), so a sink alone is enough to rebuild its part of the index.

- The xattr is set before the data is written, and is made durable with it. It
  says `complete` only after the data is durable, so a commit flushes twice,
  the second time a journal write
  ([§12.4](04-write-path.md#124-commit-semantics)).
- The record is a versioned binary encoding of **at most 255 bytes**, about
  200 in practice. 255 is a hard limit: XFS keeps an attribute inline only
  while its value fits in one byte of length, whatever the inode size. The
  inode sizes in [§22.1](#221-hdd-layout) then keep it inline with the
  file's extent list.
- The file content stays the segment as the producer sent it, so a mounted
  sink can be inspected with ordinary tools (`ffprobe`). For a camera that
  is fragmented MP4 ([§38.1](15-producer.md#381-inputs)): the init segment
  (`ftyp`, `moov`), fragments from one that begins with a keyframe, and at
  the end an **index**, an `mfra` with the `tfdt` and the byte offset of
  every key fragment and the `mfro` that says its size, so a reader takes
  the last 16 bytes, then the index, then any keyframe by HTTP Range
  ([§17](05-read-path.md#17-read-path)), and a browser's Media Source
  Extensions take the file as it is. A lamina finalized from an abandoned
  upload has no index ([§15](04-write-path.md#15-partial-laminae)). The
  record below carries no codec: the file describes itself.

Record fields:

```text
format_version
tenant_id
site_id           (optional)
set_id
source_id
lamina_id
attempt_id
date_started      (data time, §10)
date_ended        (data time; unknown for an incomplete lamina)
state             (open | complete)
size_bytes        (final size, set when the upload completes; see §12.3)
size_hint         (live uploads: expected size used for the reservation)
mode              (live | buffered; applies the abandon rule after a restart, §12.2)
abandon_timeout   (as agreed for this upload)
incomplete        (true if finalized from an abandoned live upload, §15)
date_expired
date_deleted      (optional)
checksum          (optional, §30)
placement_version
```

The ID and date fields arrive in the put token's `record`
([§33.2](10-security.md#332-access-tokens)); the node fills in the rest. The
dates are the lamina's initial dates until the CP reschedules them, and then
the CP tells the node to rewrite the xattr at once
([§20.3](06-retention-gc.md#203-rescheduling)). The ID fields are what an
index rebuild needs to put the lamina back behind the right tenant and site.
`site_id` is the site the set had when the bytes were written and is not
rewritten when the set is placed in another
([§7](02-data-model.md#7-source-set-zone-epoch)): a lamina put back from its
record takes the site its set has then, and the record's is not read.

A node that meets a `format_version` newer than it knows, for instance after
a rollback or when a sink moved from a newer node, reads the fields it knows
and never deletes a file whose record it cannot parse.

Each sink carries a label file at its root (`.shale-sink`) with `sink_id`,
`cluster_id`, the device identity seen at creation, and creation time.

### 23.2 Paths

```text
/<mount>/laminae/<yyyy>/<mm>/<dd>/<hh>/<lamina_id>.<attempt_id>
```

- Hourly directories (from the expected `date_started` at allocation, or
  from the allocation time when the producer declares none) keep directories
  small and make time-ordered scans cheap. A 16 TB sink at the CCTV load of
  [§26.3](08-sizing.md#263-worked-example-cctv) receives ~300 laminae an
  hour, so its ~250,000 laminae spread over ~720 directories for 30 days of
  retention, a few hundred files each.
- The attempt suffix means two attempts of one lamina never collide.
- The path is made once, with the attempt, and kept in its row
  ([§12.1](04-write-path.md#121-flow)); it does not follow the lamina's
  dates.

### 23.3 Index metadata (Control Plane)

```text
lamina_id
tenant_id
site_id
set_id
source_id
date_started
date_ended          (estimated for an incomplete lamina, §19)
sink_id
lamina_key
size_bytes
state
incomplete
date_expired
date_deleted
dates_synced        (false until the node has rewritten the xattr, §20.3)
placement_version
date_created
date_committed
```

`site_id` is optional for workloads without that structure. `date_started`
and `date_ended` default to the write times
([§10](02-data-model.md#10-time-semantics)).

A lamina's location is **`(sink_id, lamina_key)`**. The node is *not* part of
the location: it comes from the `sinks` table (`sink_id → node_id, device_id`),
so a device can be moved to another node without rewriting lamina rows ([§28.3](09-operations.md#283-node-failure-and-device-re-homing)).

URLs are never stored. They are generated on demand.

## 24. Device Queue and Scheduling

Each physical device has exactly one **Device Queue**, shared by all sinks on
that device ([§22.2](#222-sinks-and-devices)). By default one worker runs its jobs, so I/O from
different jobs is never interleaved on the device, which is what a single HDD
wants: a second job in flight only makes the head seek between files.

A device that serves several requests at once, such as a ZFS pool of several
disks, may run more workers (`device_workers` on its sinks, 1 to 16; sinks on
one device must agree, or the node does not start). Each worker takes the
next job by the same scheduling (§24.1), so the classes keep their shares and
at most that many jobs are on the device at once. A GET says the number
(`Shale-Read-Concurrency`, [§35.6](12-api.md#356-storage-node-http-data-plane)), and the CP's MP4 export
keeps that many reads in flight ([§17.5](05-read-path.md#175-native-mp4-exports)). On a shared two-vdev RAIDZ2
pool, four concurrent 4 MiB readers moved 61 MiB/s through one worker and 90
to 119 MiB/s through four.

Jobs are bounded:

| Class | Job | Size bound |
|---|---|---|
| WRITE | one part of an upload (the last one also does the `fsync`) | `part_size` (e.g. 16 MB ≈ 90 ms) |
| READ | one read chunk | `read_chunk` (e.g. 16 MB ≈ 90 ms) |
| MAINT | unlink batch, startup scan step, checksum recomputation | small, time-bounded |

### 24.1 Starvation-free scheduling

Producers push continuously, so a strict priority would starve someone.
Instead the worker uses **deficit round robin (DRR) by bytes** across classes:

- Each class has a weight (default `WRITE : READ : MAINT = 1 : 1 : 0.1`, with a
  minimum quantum (`maint_quantum`, 1 MB) so MAINT always progresses).
- **Work-conserving**: an idle class's share goes to the others. A device with no
  readers writes at full speed.
- **Bounded wait**: a backlogged class is served at least once per round, so a
  READ waits at most about one WRITE part (~0.1 s) plus one MAINT step.
- Within READ, sessions are served round-robin, so one long export cannot
  monopolize a device.
- Queues are bounded. The WRITE backlog is bounded by the part buffer pool
  ([§12.2](04-write-path.md#122-resumable-part-uploads)). The READ backlog is
  capped per device (`read_backlog`, 64 chunks). Excess work is refused
  (`503` + `Retry-After` for new requests) or throttled through TCP flow
  control (for uploads in progress) rather than queued.

Weights are configurable per node. Bandwidth-bound deployments may favor
WRITE, and deployments that need interactive playback may favor READ.

## 25. Lamina Size

At ~200 MB/s sequential write:

| Lamina size | Pure write time |
|---:|---:|
| 1 MB | ~5 ms |
| 16 MB | ~80 ms |
| 32 MB | ~160 ms |
| 64 MB | ~320 ms |
| 128 MB | ~640 ms |
| 500 MB | ~2.5 s |

Against a per-lamina fixed cost of a few seeks (the `fsync`s' journal writes plus
moving between jobs, ~10–30 ms):

```text
< 32 MB     fixed cost is significant           → the lower bound (a target)
64 MB       default target
up to 512 MB allowed by negotiation             → the upper bound
```

**The lower bound (32 MB)** comes from the per-lamina fixed cost on HDDs:
file creation, the `fsync`s' journal writes, seeks between jobs, a DB row, and a
commit event. It holds whatever the upload mode. It applies to the ceiling
`max_bitrate × duration`, so a quiet VBR camera writes smaller laminae, and it
yields to the epoch rule below for very low ceilings
([§12.6](04-write-path.md#126-upload-profile-negotiation)).

**The upper bound (512 MB)** is no longer set by node RAM. Uploads are staged
in parts ([§12.2](04-write-path.md#122-resumable-part-uploads)), so a node
never holds a whole lamina. What grows with lamina size is:

| Lamina size | Segment at 4 Mbps | DB rows (5,000 cameras, 30 days) | Producer RAM (16-camera set, `retain: committed`, 2 segments per camera) |
|---:|---:|---:|---:|
| 64 MB | 2.1 min | ~100 M | **2 GB** |
| 128 MB | 4.3 min | ~50 M | 4 GB |
| 256 MB | 8.5 min | ~25 M | 8 GB |

At CCTV loads the HDDs are ~5% busy and the fixed cost is invisible, and even
100 M rows is routine for PostgreSQL. The cost that matters is **producer RAM**
on edge gateways. That is why the default stays at 64 MB. Producers with
high-bitrate cameras or spare RAM negotiate larger laminae
([§12.6](04-write-path.md#126-upload-profile-negotiation)).

One more rule: a segment lasts at most a quarter of the set's `epoch`, so every
epoch holds several laminae per source and epoch-based placement keeps its
meaning. When the two rules conflict, for a ceiling under about 0.28 Mbps at
a one-hour epoch, the epoch rule wins and the lamina is smaller than 32 MB.

The container costs about 1%: a `moof` of a few hundred bytes per 200 ms
fragment ([§38.1](15-producer.md#381-inputs)), and 19 bytes per keyframe in
the index a lamina ends with ([§23.1](#231-self-describing-laminae)).

The segment size also sets the **loss granularity** and the **upload
duration** of a live upload. With live upload, what a destroyed producer
takes with it is bounded by the idle timeout and the link, not by the segment
size ([§12.2](04-write-path.md#122-resumable-part-uploads)).
