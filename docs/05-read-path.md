# Shale — Read Path

## 17. Read Path

### 17.1 Flow

```text
1. Reader   LaminaService.Timeline {set, from, to, size, after}      (whole set, per member)
            LaminaService.Timeline {source, from, to, size, after}   (one camera)
            LaminaService.Get {ref}
2. CP       one page of laminae with states, gaps with reasons, read tokens
            (GET URLs), and a cursor for the next page
3. Reader   GET <node>/laminae/<key>   (Range supported), members in parallel
            a lamina plays from its first byte; to start in the middle, the
            last 16 bytes say where its index is, the index where every
            keyframe is, and a Range from there with the init segment in
            front plays from that keyframe (§23.1)
```

The reader is a person in the console, or a program reading with a Reader
host's certificate, which `shale serve reader` keeps current beside it
([§36.4](13-configuration.md#364-running-a-reader)). Either is answered
within its sites ([§33.1](10-security.md#331-trust-model),
[§33.4](10-security.md#334-joining-and-adoption)): a set in no site is read
only by one that sees every site.

A time-range query returns explicit **gaps** for any part of the range that has
no available lamina ([§19](#19-reader-semantics)). What the bytes are is
the source's `content_type` ([§7](02-data-model.md#7-source-set-zone-epoch)):
the node serves them as `application/octet-stream`, since it knows no
sources, and the reader knows from the source what it is reading. This is the path for
recordings. A camera *now* is watched through the relay instead
([§39](16-relay.md#39-relay)). It is paged like every
`List` ([§35.1](12-api.md#351-conventions)): at most `timeline_page` laminae
(default 1,000) per answer, each with its own read token, so a query over a
month of a large set is many small answers rather than one of tens of
megabytes.

### 17.2 Read chunks

Lamina size and read scheduling unit are separate:

```text
lamina        32–512 MB   storage efficiency
read chunk    ~16 MB      latency / fairness in the Device Queue
```

A GET is served as a sequence of READ jobs, one per chunk. A GET of one byte
range reads only up to the range's end (aligned to the device block), so a short
range costs its own bytes rather than a whole chunk: with O_DIRECT nothing of a
chunk read past it is kept for the next request. The file descriptor stays open
for the whole session (see [§18](#18-delete-during-read)).

### 17.3 Prefetch

A GET reads each chunk when the response reaches it, so every chunk's device
time is a pause in the body. On a lone HDD that pause is short: a 4 MiB read
takes about 15 ms. On a pool shared with other workloads one read can take
40 to 200 ms, and the pauses set the pace.

A sink can therefore have the next chunks read while the current one is
sent (`read_ahead`, 0 to 8 chunks, default 0, per sink):

- Reads ahead are ordinary READ jobs on the device
  ([§24](07-storage-node.md#24-device-queue-and-scheduling)). They never go past the requested range or the
  file, and each chunk is read once.
- A seek elsewhere forgets them. One that fails, at a full READ backlog say,
  is read again when the response reaches it, so the response does not fail
  for it.
- When the response ends, the ones still queued are taken back and the
  running ones are awaited.
- A session holds up to `1 + read_ahead` chunks
  ([§26.4](08-sizing.md#264-ram)).

With `read_ahead: 0` a read behaves as without this setting. On a shared
two-vdev RAIDZ2 pool under about 240 MiB/s of other reads, one reader sending
at 110 MiB/s went from 41 to 46 MiB/s without reads ahead to 58 to 67 MiB/s
with one. The next lamina of the same source is not prefetched.

### 17.4 Read locality and parallelism

- **One camera**: all its laminae within an epoch live in one sink, so a
  single-camera playback reads from one device at a time. That is accepted:
  one HDD (~100+ MB/s) is far faster than one camera stream (~0.5 MB/s).
- **One set**: members live on distinct devices, and on distinct nodes where
  possible ([§11](03-placement.md#11-placement)), so a whole-set read runs in parallel. Exporting one hour of
  an 8-camera set (8 × 1.8 GB at 4 Mbps) takes ~15 s from 8 devices, against
  ~115 s if the set were packed on one device. Real-time playback is not
  device-bound either way. The difference shows up in exports and fast seeking.

Read sessions are limited per node (`max_read_sessions`, 64) and per caller
(`sessions_per_actor`, 16, from the token's `actor` claim,
[§33.2](10-security.md#332-access-tokens)), so one media server cannot take a
node's whole read capacity from the others.

### 17.5 Native MP4 exports

An opt-in native MP4 export returns a source/range-scoped attachment URL.
The selected Control Plane HTTP process reads Storage ranges and streams the
console's fragmented MP4: the first recording's init segment, then the
recordings' fragments with their decode times moved to the wall clock in
place, without an output-sized RAM buffer or staging file. Unlike Timeline,
this path carries media through the exporting CP process; an external
viewer's server still carries metadata only. Planning reads only each
recording's index and init segment, up to eight recordings at once, so the
first byte does not wait on the range's length. Media then streams in reads of
up to 4 MiB. As many run at once as the recording's node says its device
serves (`Shale-Read-Concurrency`, from `device_workers`,
[§24](07-storage-node.md#24-device-queue-and-scheduling)), up to four, and they are written in order; for a
single disk that is the next one read while the previous one is written. See
[Streaming MP4 downloads](mp4-export.md) for the API, authorization,
configuration, limits and failure behavior.

## 18. Delete During Read

POSIX keeps an unlinked file readable through already-open descriptors:

```text
Reader:  open(lamina) → fd
GC:      unlink(lamina)
Reader:  read(fd) → still works
```

- New readers can no longer open the lamina.
- Existing sessions finish.
- The blocks are freed when the last fd closes.

So GC must measure real free space (`statfs()`, or the sink's own accounting,
which counts unlinked-but-open files, [§22.2](07-storage-node.md#222-sinks-and-devices)), not the sum of the sizes it
deleted. Under CRITICAL pressure the node may abort **stalled or long-idle**
read sessions that hold deleted files:

```text
NORMAL / RECLAIM   existing readers are protected
CRITICAL           abort stalled readers of deleted laminae;
                   limit new read admission; writes take priority
```

## 19. Reader Semantics

Lamina states exposed to readers:

```text
AVAILABLE     (possibly flagged incomplete: tail missing, date_ended estimated)
UNAVAILABLE   (sink/device/node down or quarantined for reads)
LOST          (Shale was given the data, or tried to take it, and lost it)
DELETED       (date_deleted has passed, §20.1, or GC has deleted or is
               deleting the lamina, §21.2)
NOT_FOUND     (unknown lamina ID)
```

A lamina in `DELETING` reads as `DELETED`: no token is issued for it and it
cannot be rescheduled, whatever its `date_deleted` says.

An **incomplete** lamina has no declared `date_ended`. The index carries an
**estimated** one, `date_started + size ÷ expected rate` of its source
([§12.6](04-write-path.md#126-upload-profile-negotiation)), marked as an
estimate (`ended_estimated`), so time-range queries and the gap after it have
a boundary. The estimate can be early or late, and late enough to run over the
next lamina. `Timeline` lists an incomplete lamina as `AVAILABLE` with a URL
like any other, whoever reads: a person, a Reader host or a delegation. It
names every one that began before the range's end, however long ago, since none
has a stored end; a reader leaves out those that are over before its range.

A reader plays one up to its last whole fragment, a `moof` with all of its
`mdat`, and takes the end of the last sample there for when it ended, not
`date_ended`. That needs no reading of the whole file:

- The last few hundred kilobytes hold a `moof` as a rule. From one, the
  fragments follow by their sizes to the last that is whole.
- For the keyframe of a moment, a megabyte about where the file's rate puts it
  says by its fragments' decode times whether the moment is there, before or
  after.

The console's player does this ([§40.5](17-console.md#405-playback),
`openCut` in `ts/src/truncated.ts`). An export reads the lamina through
([Incomplete recordings](mp4-export.md#incomplete-recordings)). Both end at the
same fragment. `shale serve reader` keeps a credential and reads no media, so
the viewer beside it does this for itself.

A lamina whose producer has just died is not in the answer until its node has
finalized it, `abandon_timeout` after the last bytes. Until then its span is an
`IN_PROGRESS` gap: not yet available, and not lost.

Time-range queries return **gaps** with a reason:

```text
NOT_RECEIVED  no upload was ever attempted for this span:
              the camera or set was off, or the producer failed before upload
IN_PROGRESS   an attempt is open for this span right now: a live upload
              in progress, or a segment not yet committed; the relay holds
              this stretch as the recent window (§39.4)
DARK          the producer stored nothing on purpose: the scene was dark
              for longer than the source allows (§38.10)
LOST / DELETED / UNAVAILABLE   as above, for spans covered by such laminae
```

For CCTV the difference between "the camera was not recording" and "the
storage lost it" matters, e.g. when footage is used as evidence. Shale derives
it without any extra reporting from the producer: a span is `LOST` only if an
attempt exists for it. A `NOT_RECEIVED` gap that covers every member of a set
at once almost always means the set was off. `DARK` is the one gap the
producer reports itself, as a `SKIPPED` lamina with the span
([§38.10](15-producer.md#3810-dark-scenes)): it was there, and chose not to. Spans older than any row the
index still holds are answered from policy
([§20.4](06-retention-gc.md#204-row-retention)).

A read that reaches a node and finds no file gets `404`; the node reports it
(`LaminaMissing`, [§34.9](11-deployment.md#349-events-and-directives)) and the
CP marks the lamina `LOST`, or confirms its deletion if it was `DELETING`
([§14](04-write-path.md#14-duplicates-and-orphans)).
