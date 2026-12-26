# Shale — Write Path

## 12. Write Path

### 12.1 Flow

```text
1. Producer    keeps allocations for segments due within allocation_horizon:
               SetService.Allocate {set, horizon}   (or LaminaService.Allocate
               {source, expected date_started} for a single segment)
2. CP          lamina_id and a ranked list of candidates, each with its own
               attempt_id, sink_id, node endpoints, and access token
3. Producer    live:     opens the upload when the segment starts and streams
                         bytes as they are recorded
               buffered: opens the upload once the segment is complete
               PUT <node>/laminae/<key>  Upload-Offset: 0  Upload-Complete: ?1
               Shale-Date-Started: <t>
               (Content-Length, or chunked + Shale-Size-Hint for live)
4. Node        admission: accept if the sink is below max_uploads and the
               actor below uploads_per_actor, else 503 + Retry-After
5. Node        create the file at its final path, O_CREAT|O_EXCL|O_DIRECT
               fsetxattr(user.shale, record from the token, state=open)
               fallocate(KEEP_SIZE, length or size hint)   (one contiguous extent)
6. Node        stage incoming bytes in a part buffer; each full part becomes
               a WRITE job at its offset
   ...         on disconnect: resume from the reported offset (§12.2)
7. Producer    ends the request body cleanly, with Shale-Date-Ended → the
               upload is complete
8. Worker      last part written, unused reservation released, fsync;
               then xattr state=complete + final size, fsync; the file's
               directory, fsync   (§12.4)
9. Node        add to the in-memory index; queue the LaminaStored event
10. Node       reply 201 to the producer     ← commit point
11. Producer   release the segment
12. CP         LaminaStored → state COMMITTED in the index
```

**Pre-allocation.** Producers fetch allocations ahead of time. That takes the
CP round trip off the upload's critical path, and it lets ingest ride out a
short CP outage. It adds no durable producer state:

- A producer holds allocations for the segments of each camera that are due
  within `allocation_horizon` (negotiated, [§12.6](#126-upload-profile-negotiation);
  default 10 minutes: 5 segments at 2 minutes, 10 at 66 seconds), in RAM
  only. After a restart it simply asks again.
- `SetService.Allocate` returns allocations for every member of the set up to
  the horizon in one call. Placement is a pure function of
  `(set, epoch, ordinal)` and the expected `date_started`
  ([§11](03-placement.md#11-placement)), so an allocation computed early
  points to the same sink as one computed at upload time.
- Allocation is **idempotent per segment**: asking again for the same
  `(source, expected date_started)` answers the same `lamina_id`, with a fresh
  attempt only if the previous one has expired. A producer that asks again
  for a segment it was given a lamina for names that lamina
  (`LaminaAllocateRequest.lamina`), and is answered it however late in the
  slot the segment began. A slot
  usually holds one segment; when the camera stops and comes back within
  the slot ([§15](#15-partial-laminae)) the segment that follows begins
  after the stored one ended, and gets a lamina of its own in the same
  slot, so nothing the camera delivered is refused.
- **A segment that begins later than the slot's lamina is another one.**
  Asked with a start more than one keyframe interval and one encoder burst
  (4 s by default) after that of the slot's `PENDING` lamina, and without
  naming it, the CP makes a new lamina: that is a producer that restarted
  mid-slot, and what it sent before is kept ([§15](#15-partial-laminae)).
  For the same reason `SetService.Allocate` leaves out a slot that began
  longer ago than that, unless its lamina is stored: a segment that begins
  in it now asks for its own. A restart quicker than that is known by the
  producer saying how long its process has run (`uptime_ms` of both calls):
  a `PENDING` lamina made before the process began, for a slot that had begun
  by then, is the last process's, and no segment of this one is given it.
- **An attempt keeps its key.** `lamina_key` ([§23.2](07-storage-node.md#232-paths))
  is made with the attempt and stored in its row, and every later answer and
  directive about the attempt uses that one. The lamina's `date_started`
  moves to the segment's when the file is stored, so a key made of it again
  could name another hour's directory. An attempt from before the column has
  an empty one ([§32.11](09-operations.md#3211-upgrading-to-attempts-that-keep-their-key)).
- **A truncated lamina is allocated again to who holds its segment.** A
  lamina a node finalized `incomplete` ([§15](#15-partial-laminae)) is
  `COMMITTED`, and still takes the whole segment: asked with that segment's
  own start, `LaminaService.Allocate` answers the lamina with fresh attempts,
  and `Reallocate` and `Renew` work on it as on a `PENDING` one. A segment
  that starts later, if only by a second, is another one, a restarted
  producer's say, and gets a lamina of its own; the look-ahead of
  `SetService.Allocate` is offered no attempts for it. A complete lamina is
  answered with none, whoever asks.
- **Open attempts per source are capped**, which bounds what a runaway
  producer can allocate. An attempt is open while it is `ALLOCATED` and
  unexpired. The cap is `max_open_attempts` (default 32), raised to what
  the source's look-ahead needs:

  ```text
  cap = max(max_open_attempts,
            3 × (⌈allocation_horizon ÷ segment duration⌉ + 2))
  ```

  That is three candidates ([§13](#13-retry-and-reallocation)) for every
  slot up to the horizon, the one being recorded among them, and for the
  segment before it, still uploading: 36 at 66-second segments and the
  default horizon. The policy's value is a floor: it can raise the cap,
  never lower it below what the horizon needs. The cap refuses only a
  **new** lamina (`RESOURCE_EXHAUSTED`). Asking again for a lamina the
  source holds is answered past it, and a lamina whose attempts all failed
  still gets fresh ones, so a segment being retried
  ([§16](#16-producer-backpressure)) is never held back by the allocations
  ahead of it. The attempts made before the producer's process began
  (`uptime_ms`) are not counted: the segments they were for went with the
  process before it, and a producer that kept crashing would use up the cap
  with them and record nothing until they expired. The uptime is the
  producer's word, so it lets off only what crashing can have left: three
  attempts, a lamina's, for every 5 s since the oldest of them was made.
  What is past that counts, and a producer that always says it has just
  started is capped too.
- **Look-ahead never crowds out a segment that exists.** A slot still
  ahead counts every open attempt against the cap, so the look-ahead
  takes only what is left. A slot that has begun counts only the open
  attempts of laminae that have begun too, against **twice** the cap. Begun
  means a `date_started` no later than the CP's now, plus one keyframe
  interval and one encoder burst for a producer clock a little ahead.
  The look-ahead makes a lamina only while the source holds less than the
  cap, so its laminae hold about the cap at most. That stays true once
  they have begun, used or not, as for a camera that stopped and came
  back. Segments being recorded or waiting in a backlog
  ([§16](#16-producer-backpressure)) therefore always have about the cap
  for laminae of their own, however much was fetched ahead. A source still
  cannot leave more begun segments open than twice the cap allows, which
  the producer's RAM budget and `max_backlog_age` bound anyway.
- **A member at the cap stops its own look-ahead.** `SetService.Allocate`
  stops that member's look-ahead at the first slot the cap refuses. It
  answers the nearer slots the member got, and every other member in
  full, and logs this once per member and call. Only a real failure (the
  database, placement) fails the call, and with it the whole set's
  look-ahead.
- **A lamina is one segment's.** The CP answers a lamina again, with
  fresh tokens, for as long as it is `PENDING`, which lasts until its
  commit reaches the CP: that is the idempotency above. A slot can hold
  several segments by then: a camera that came back, segments cut early
  ([§38.2](15-producer.md#382-cutting-segments)), or the burst of a
  pushed source flushing what it kept offline
  ([§38.9](15-producer.md#389-pushed-sources-and-raw-frames)). So the
  producer never hands one lamina to two segments. At its key the node
  holds the first of them, complete, and would answer the second's upload
  as a retry of it ([§12.5](#125-idempotent-uploads)): the second would
  be counted stored, and lost. A slot's allocation fetched ahead is its
  first segment's; every segment after it asks for its own, naming the
  lamina of the one before as `after`; and an answer that names a lamina
  an earlier segment has is asked again after a backoff, by which time
  that commit has reached the CP.
- The CP accepts an expected `date_started` between `now − max_backlog_age`
  (default: the set's `retention.expire`) and `now + allocation_horizon +
  clock_tolerance` (5 minutes). A backlog that arrives hours late after a link
  outage is therefore ordinary ([§10](02-data-model.md#10-time-semantics));
  a time further in the future than the horizon allows is refused with an
  error, never clamped.
- An allocation is valid for `allocation_ttl`, and so is its access token
  ([§33.2](10-security.md#332-access-tokens)):

  ```text
  allocation_ttl = allocation_horizon
                 + the longest agreed segment duration in the set
                 + abandon_timeout
                 + 5 min
  ```

  With the defaults that is 22 minutes (10 + 2 + 5 + 5); at the bounds it is
  about 80. The TTL covers a live upload that starts at the end of the horizon
  and runs for its whole segment, and the node's abandon decision after it.
  An upload that still outlives it, for instance a buffered backlog queued
  behind other segments, gets a fresh token for the same attempt and target
  from `LaminaService.Renew`. The producer asks two thirds of the way
  through the token's life, read from the token's own `iat` and `exp`, for
  as long as the attempt runs, whether or not a request is open; the
  requests that follow carry the fresh token, at the same key. Renewal
  moves the attempt's expiry with the token's.
- Renewal is before the TTL; after it there is a new attempt. The CP
  refuses to renew an attempt past its expiry or no longer `ALLOCATED`
  (`FAILED_PRECONDITION`). The same code can be about something passing, so
  the producer goes on with the token it has, and asks again, until that
  token runs out. If renewal is still refused then, the producer neither tries the other
  candidates, which were issued with the same TTL, nor reallocates: it asks
  for the slot again, which answers the same lamina with a new attempt
  ([§13](#13-retry-and-reallocation)). A segment whose bytes were already
  released under `retain: written` is cut where its node has it instead.
  `control.allocation_ttl` replaces the derived value, for a deployment that
  wants put tokens shorter-lived.
- An attempt without a `LaminaStored` at the end of its TTL becomes
  `ABANDONED`, and a lamina none of whose attempts stored anything is
  removed `abandon_grace` (1 hour) later. Both are provisional: a late
  `LaminaStored` still wins ([§14](#14-duplicates-and-orphans)).
- If a segment's actual `date_started` falls into a different epoch than the
  expected one (e.g. the set restarted), the producer discards the allocation
  and asks again.

**What the horizon costs.** An early allocation reflects cluster state at the
time it was issued, up to one horizon old:

| Change during the horizon | Effect |
|---|---|
| Device quarantined or sink CRITICAL | The CP tells the node at once ([§35.7](12-api.md#357-storage-node-control-api)), so the PUT is refused and the producer moves to the next candidate in its allocation |
| Node added | Keys that would move to the new node move up to one horizon late. Negligible |
| Set powers off | Up to one horizon of allocations per camera expire as `ABANDONED`. These rows are pruned ([§20.4](06-retention-gc.md#204-row-retention)) |

**What the horizon buys.** Commit and allocation are separate failure domains:
Storage Nodes commit without the CP, and only index updates queue up ([§12.4](#124-commit-semantics)).
During a CP outage:

| Function | Behavior | Lasts |
|---|---|---|
| Writes | continue on allocations in hand | `allocation_horizon` |
| Commits | succeed on the node; `LaminaStored` events queue in node RAM (~200 B each) | hours |
| GC | no approvals, so sinks drift from `low` toward `critical` | ~16 h from 5% to 3% free at 5.6 MB/s per sink ([§26.3](08-sizing.md#263-worked-example-cctv)); at CRITICAL the node refuses new uploads on that sink |
| Reads | location lookup and URLs unavailable | **stop immediately** |

The horizon is therefore sized to cover a CP failover or redeploy, not a long
outage. Reads stop at once anyway, so long outages are handled by running the
CP highly available, not by a longer horizon.

### 12.2 Resumable part uploads

Producers may sit behind a LAN, a WAN, or a wireless link, and may stream
segments live. One upload protocol serves them all.

**Protocol.** Offset-based sequential append, in the style of the IETF
resumable-upload draft:

```text
PUT  /laminae/<key>   Upload-Offset: o   Upload-Complete: ?1 | ?0
                      [Upload-Length: L]  [Shale-Size-Hint: H]
                      [Shale-Date-Started: t]      (first request)
                      [Shale-Date-Ended: t]        (the request that completes;
                                                    a trailer when chunked)
                      body = bytes from o  (Content-Length, or chunked)
       → 201                       upload complete and durable (commit)
       → 204  Upload-Offset: cur   request accepted; bytes below cur are written
       → 409  Upload-Offset: cur   o does not match the node's offset
       → 410                       this sink cannot store it: no room, no writes
                                   taken now, a device error, its disk gone;
                                   store it elsewhere (§13)
       → 413                       the upload would exceed max_length (§12.5)
HEAD /laminae/<key>
       → Upload-Offset: cur, Upload-Complete: ?0 | ?1, [Upload-Length],
         [Shale-Incomplete: ?1]    (finalized by the node, §15)
```

- `Upload-Complete: ?1` means "the end of this request body is the end of the
  lamina". A body that ends cleanly completes the upload. A broken connection
  leaves it open.
- After a disconnect the producer asks `HEAD` for the offset and sends the
  rest from there. Bytes the node already has are never sent again. A put
  token authorizes `HEAD` on its key ([§33.2](10-security.md#332-access-tokens)).
- **The end of every request is a flush point.** When a request with
  `Upload-Complete: ?0` ends, the node writes the 4 KiB-aligned prefix of what
  it holds and answers `204` with the offset now on the device. The unaligned
  tail stays in the buffer, so the producer must keep the bytes above the
  reported offset until a later response covers them.
- **One writer per key.** A new `PUT` on a key with a request still open ends
  the older request first, flushing its aligned prefix as on a disconnect.
  Two connections never append to one file at once. A request still waiting
  for the one before it when a newer one arrives is answered at once, `503`
  with the offset on the device by then; none of its body was taken.
- The only upload state is the file itself: its xattr says `open` or
  `complete`, and its size is the offset. There is no part list and no
  separate "complete" call.

**Two ways to upload.**

| | Buffered | Live (default; chosen by negotiation, [§12.6](#126-upload-profile-negotiation)) |
|---|---|---|
| Starts | when the segment is complete | when the segment starts |
| Request | one request, `Content-Length` = L | one long request (≈ segment duration), chunked |
| Size at start | known (`Upload-Length`) | unknown; `Shale-Size-Hint` = the source's expected rate × duration × 1.2 ([§12.6](#126-upload-profile-negotiation)), capped at `max_length` |
| Uplink | a burst per segment, smoothed by staggering | exactly the recording bitrate |
| Data reaches storage | after the segment closes | within one part fill time (≈ 16–32 s at 4–8 Mbps) |
| If the producer is destroyed | its buffered segments are gone | only bytes not yet written to a sink are gone ([§15](#15-partial-laminae)) |

For live uploads, the node reserves `size_hint`. If the stream outgrows it,
the node reserves another extent; the lamina may then be in two pieces, which
is harmless. At completion the unused reservation beyond EOF is released.

**Producer retention.** The node reports an offset once the bytes are written
to the device, before any `fsync`. A producer chooses how long it keeps the
bytes:

| `retain` | Producer RAM | If the node loses unsynced data (power loss) |
|---|---|---|
| `committed` (default) | the whole segment until `201` | resume from the lower offset, or re-upload elsewhere |
| `written` | what is above the last reported offset: the segment is sent as a series of requests with `Upload-Complete: ?0`, and the producer frees everything below each `204`'s offset | the segment is lost |
| `accepted` | what the satellite has not said it holds: the segment goes to the satellite as under `written`, and the producer frees what the satellite holds; the satellite delivers it and fails over itself ([§41.9](18-satellite.md#419-retain-accepted)). Without a satellite, as `committed` | the satellite, holding the whole segment, re-uploads it elsewhere; if the satellite dies first, what it held is lost |

`written` is meant for RAM-constrained producers. It follows the
loss-tolerant principle, but the loss is real. `accepted` frees the
producer's RAM sooner still, and moves the risk to the satellite's RAM:
what a satellite accepted and had not delivered is lost with it, for every
producer it serves. Its requests may be any
4 KiB-aligned size. Requests of about `part_size` (16 MB) or more keep the
device's writes large; smaller ones cost the node a small write each and are
otherwise safe.

Under `written` a live segment goes as a series of requests of about a part
each, `Upload-Complete: ?0`; the node answers each with `204` and the
4 KiB-aligned offset it holds, and the producer frees everything below it.
Once the segment is closed and the node has all of it, one more request,
empty, with `Upload-Complete: ?1` and `Shale-Date-Ended`, completes the
lamina. The trade-off of the table above has a second face: a segment whose
bytes were freed **cannot move**. When its node fails after that (no answer
past `resume_timeout`, or a refusal), the producer does not try another
candidate or report the lamina lost; the segment is **cut short** at the
node's offset, what the capture still produces for it is discarded, and the
node, when it is back, makes an incomplete lamina of what it holds by the
abandon rule ([§15](#15-partial-laminae)). The producer counts these as
`cut` beside `stored` and `lost` ([§31](09-operations.md#31-observability)).
Segments the node never took anything of are whole and move as under
`committed`.

**Staging in parts.**

- Incoming bytes fill a RAM **part buffer** (`part_size`, default 16 MB). A
  full buffer becomes one WRITE job at its offset, and then the buffer is
  released. Buffers grow on demand, so a slowly filling live upload holds only
  what it has received so far.
- The extent was reserved up front with `fallocate(KEEP_SIZE)`. Parts of
  concurrent uploads therefore interleave in *time* on a device, but each lamina
  stays **contiguous on the device**, and later reads remain sequential.
- On disconnect, the node flushes the aligned prefix of the buffer and drops
  the unaligned remainder. The reported offset is then 4 KiB-aligned and the
  producer resends at most a few KiB.
- The final part is written to the byte: its aligned prefix as any part, and
  the last, partial block through the page cache. The file is never longer
  than what the producer sent, so a node killed before the commit leaves no
  padding for a later one, or for the abandon rule, to take for footage.

**Cost on the device.** A live or slow camera writes a 16 MB part every ~30 s at
4 Mbps. About 10 such cameras per sink add ~0.3 part-writes per second, i.e.
~3 ms of seeking per second, **< 1% of device time**. Devices still see only large
sequential writes, just part-sized rather than lamina-sized:

| `part_size` | Write time | Efficiency at full device load (one ~10 ms seek per part) |
|---:|---:|---:|
| 8 MB | ~45 ms | ~80% |
| 16 MB | ~90 ms | ~90% |
| 32 MB | ~180 ms | ~95% |

At CCTV loads (devices at ~5% of bandwidth, [§26.3](08-sizing.md#263-worked-example-cctv)) the difference is invisible.
Bandwidth-bound deployments can raise `part_size` and pay for it in RAM ([§26.4](08-sizing.md#264-ram)).
On a LAN, buffered uploads arrive back to back and behave like the single
large write they replace.

**Admission and timeouts.**

| Limit | Default | On breach |
|---|---|---|
| `max_uploads` per sink | 64 | a request to begin or to resume an upload → `503` + `Retry-After` |
| `uploads_per_actor` per node | 64 | the same, from that actor → `503` + `Retry-After` |
| `part_buffer_pool` per node | 12 GiB | stop reading sockets; TCP flow control slows the senders |
| `idle_timeout` (negotiated) | 30 s without bytes | close the connection; the upload stays resumable |
| `abandon_timeout` (negotiated, ≥ 2 × `idle_timeout`) | 5 min without bytes and no open request | abandoned: a live upload is **finalized** as an incomplete lamina ([§15](#15-partial-laminae)); a buffered one is deleted and reported |
| `allocation_ttl` | 22 min | tokens expire; `LaminaService.Renew` before that, or a new attempt after |

Abandonment never fires while a request on the key is open: the idle timeout
closes an idle request first, and only then does the abandon clock count.
Negotiation keeps `abandon_timeout` at least twice `idle_timeout` so the two
cannot be inverted.

With live uploads every camera on a sink has an upload in flight, and two
briefly overlap at each segment boundary. A busy sink carries ~20 cameras
([placement decisions](placement-decisions.md) D8), so `max_uploads = 64` leaves room.

Unlike a minimum-rate rule, none of these penalize a slow but steady link.

**Node restarts.** Upload state is the file, so an upload survives a node
process restart. The xattr of an `open` file records the upload's `mode` and
`abandon_timeout` ([§23.1](07-storage-node.md#231-self-describing-laminae)), so
the startup scan can apply the abandon rule without the token: it leaves
`open` files alone until they have been idle for their `abandon_timeout`, then
finalizes live ones and deletes buffered ones. A file with neither a record
nor a byte, left by a node killed as it made it, is no upload: a `PUT` on its
key begins one, and the scan removes it. After a power loss, unflushed
tail data may be gone. The file size then reflects only what persisted, so the
producer resumes from a lower offset.

**Links.** A producer's uplink must sustain the sum of its set's
`max_bitrate`s with headroom (≈ 1.2×). Below that, live uploads fall behind
real time and the producer's backlog grows until it drops the oldest segments
([§16](#16-producer-backpressure)). On slow or lossy links the producer:

- in buffered mode, uploads oldest first with 1–2 concurrent uploads
  (parallel streams only compete on a wireless link). In live mode, it runs
  one stream per camera, which together equal the set's bitrate,
- uses TLS, as every client does ([§33.5](10-security.md#335-tls)),
- should use a loss-tolerant TCP congestion control such as BBR.

**Staggered segment boundaries.** A set powers on as a unit, and a power
restore can start a whole site at once, so without staggering every camera
would close its segment at the same instant. Producers cut boundaries by
duration at the nearest keyframe, with a deterministic phase:

```text
phase(camera) = (hash(set) + ordinal × D / set_size) mod D     (D = segment duration)
```

The first segment after power-on is shortened to reach its phase. For
buffered uploads this spaces the set's uploads evenly, so the producer's uplink
sees a smooth stream instead of set-sized bursts. For live uploads the uplink
is smooth anyway. Staggering then spreads the per-lamina work (file creation,
final `fsync`, commit events, allocation use) and the part flushes of cameras
that started together.

### 12.3 Why there is no temp file and no rename

The classic `write temp → fsync → rename → fsync dir` pattern does two things:
it hides half-written files from readers, and it tells complete files apart
from partial ones after a crash. Shale gets both more cheaply:

- **Visibility**: readers only find laminae through the index, which only
  learns about a lamina after the fsync. The node's in-memory index likewise
  exposes only completed writes.
- **Partial detection**: the xattr says `state=open` until every byte is
  durable, and only then `state=complete` and the final size
  ([§12.4](#124-commit-semantics)). An `open` file is an upload in progress (resumable, [§12.2](#122-resumable-part-uploads)),
  or an abandoned one once idle for `abandon_timeout` ([§15](#15-partial-laminae)). A `complete` file
  whose size disagrees with its xattr is damaged: the node deletes it and
  reports it (`LaminaMissing`, [§34.9](11-deployment.md#349-events-and-directives)).
  The startup scan finds these while the node serves, and judges each again
  with no writer on its key before it deletes it
  ([§29](09-operations.md#29-metadata-index)).

This saves a rename (an extra journal write, i.e. a seek) on every lamina. A file cut off by a crash is simply a lost lamina, which the
design already accepts.

### 12.4 Commit semantics

**Commit** means: the lamina is durable in one specific sink, and so on one
physical device.

**What a 2xx promises.**

| Answer | The bytes | After the node is killed | After a power loss |
|---|---|---|---|
| `201`, and `200` with `Upload-Complete: ?1`; a `HEAD` with it, for a put token | durable, with their record and the file's name | there | there |
| `204` with `Upload-Offset: o` | below `o`, written to the device, and not synced | there | may be gone |

The order is what makes it so: (1) `fsync` of the bytes, the record still
`open`; (2) the record says `complete`; (3) `fsync` of the record and of the
directory, and of the directories above it when they are new; (4) the index,
the event, the answer. Whenever the node or the machine stops, a record that
says `complete` is therefore of bytes that are on the device. The second and
third flush find little to write.

- **A failed `fsync` is no commit, and never becomes one.** What the file holds
  then is not known, and the kernel does not say so twice: the next `fsync`
  would succeed. The upload is marked, in RAM and in its record (`open` and
  `incomplete`), every request on its key is answered `410`
  ([§13](#13-retry-and-reallocation)), and the abandon rule makes an
  incomplete lamina of it at most ([§15](#15-partial-laminae)).
- **`complete` in the file alone is not believed.** A node that was killed
  between (2) and (3) leaves a record that may be in memory only. Before it
  tells anybody of such a file, the node makes it durable: the startup scan
  syncs the filesystem before it reads it, and a `PUT` or a `HEAD` that comes
  before the scan does syncs the file.

This is as good as the device's word: a disk that acknowledges a flush it did
not do loses what it said it kept.

The Storage Node decides the commit, and the producer learns of it from the
PUT response. The `LaminaStored` event updates the index:

```text
LaminaStored {
  lamina_id
  attempt_id
  sink_id
  lamina_key
  size
  incomplete                            (§15)
  date_started, date_ended              (as declared, §10)
  date_committed                        (node clock)
  source_id                             (for diagnostics)
}
```

The IDs and dates the node writes into the lamina's xattr come from the
`record` in the put token ([§33.2](10-security.md#332-access-tokens)); the
node adds what only it knows: size, state, `date_ended`, and the
`incomplete` flag.

Events are pushed to the CP at least once, with no external queue
([§34.9](11-deployment.md#349-events-and-directives)). The node keeps
unpublished events in RAM only. If the node crashes after step 10 but before
publishing, the event is lost. On startup the node republishes `LaminaStored`
for every file modified within the last `event_replay_window` (10 minutes),
which covers a quick restart. A longer outage is covered by
**reconciliation**: when the node's heartbeats resume, the CP asks it for
every complete file committed since each sink was last reconciled
([§34.9](11-deployment.md#349-events-and-directives)). Anything still missed
becomes an orphan, and orphans are reclaimed by GC ([§21.3](06-retention-gc.md#213-orphans)).

### 12.5 Idempotent uploads

- Resending bytes the node already has is harmless. An `Upload-Offset` below
  the node's offset is answered with `409` + the current offset, and the
  producer continues from there.
- If the upload is already complete → `200` (the producer may have missed the
  first `201`). If the node completed it itself, the answer carries
  `Shale-Incomplete: ?1`, and the producer must not treat the segment as
  stored ([§15](#15-partial-laminae)). It keeps its copy and sends the whole
  segment to the next candidate. The same goes for a `HEAD` answered so, for
  an answer a satellite passed through, and for a satellite delivering what
  it accepted ([§41.9](18-satellite.md#419-retain-accepted)). It is no failure
  of the node's, so the attempt is not reported.
- A different `Upload-Length` for the same key, or bytes past the end of a
  complete upload → `409 Conflict`.
- Bytes that would take the upload past the token's `max_length` → `413`.
  The node then treats the upload as abandoned at once: a live one is
  finalized as incomplete with the bytes it has, a buffered one is deleted.
  The producer moves to the next candidate with a corrected profile, or
  reports the lamina: a segment longer than its allocation's `max_length`
  that every candidate refused is dropped, since no node takes it whole.
- An answer is a commit only when it says so: `201`, or the `200` of a
  key already complete, with `Upload-Complete: ?1`. An upload the node
  had to cut short, its connection broken or the node stopping under it,
  answers `503` with `Upload-Offset` at what reached the device and
  `Retry-After`, and the producer resumes from there. The time until the
  node last took some of a request counts as progress, once until the node
  says where it stands: a live request may run longer than `resume_timeout`,
  and one that breaks after that is resumed as any other. A success status
  without completion is treated as if it had never arrived: the producer
  asks the offset and resumes.

- **A key that holds bytes the producer never sent** is an earlier
  incarnation's upload of the same slot: the producer restarted within
  seconds of the slot's start and the CP, which was not told how long the
  producer has run ([§12.1](#121-flow)), answered the same lamina and
  attempts. The node cannot tell
  whose bytes they are, so the producer does: a `409` whose offset is
  past both what it stated and what its earlier requests for the key sent
  (the node refuses a request it answers `409` whole, so only an earlier
  one, cut short after the node had its bytes, can have left the node
  ahead of the offset stated), a `HEAD` offset past what it sent, or a
  `200` that the key is already complete to the first request for it, says
  so. The producer leaves that lamina alone, reports no failure, and asks
  for a lamina of its own, naming the other as `after`
  ([§12.1](#121-flow)). The earlier file is finalized by the abandon rule
  as an incomplete lamina of its own ([§15](#15-partial-laminae)). The same
  holds for a handoff to a satellite that already has bytes of the key, and
  a satellite that finds them at the node does the same for the segment it
  delivers ([§41.9](18-satellite.md#419-retain-accepted)).

### 12.6 Upload profile negotiation

Cameras differ. A 1 Mbps camera fills 64 MB in 8.5 minutes, and a 16 Mbps
camera fills it in 32 seconds. A producer on a wireless link needs more
patience than one on a LAN. So the upload parameters that depend on the camera
or the link are **negotiated**: the producer proposes, and the CP answers with
the proposal clamped into cluster bounds.

**What is negotiated, and what is not.**

| Negotiated (per source or per set) | Not negotiated |
|---|---|
| `max_bitrate`, segment duration, and keyframe interval (per source) | `part_size`, `max_uploads`, `part_buffer_pool`: the node's own resources |
| upload mode, `live` or `buffered` (per set) | `retain`, `resume_timeout`, retries: the producer's own business |
| `idle_timeout`, `abandon_timeout` (per set, from the link) | watermarks, token lifetimes: cluster policy |
| `allocation_horizon` (per set, from the producer's buffering) | |

The bounds and defaults are in [§36.1](13-configuration.md#361-configuration-reference).
They live in an `UploadPolicy`, a global, versioned entity that operators
manage through the cluster API ([§35.5](12-api.md#355-cluster-api-custom-rpcs)).

**Protocol.**

```text
Producer  SetService.Negotiate {
            set,
            link:    {mode, idle_timeout, abandon_timeout, allocation_horizon},
            sources: [{source, max_bitrate, segment_duration, keyframe_interval}, ...]
          }
CP        clamps each value into the active UploadPolicy's bounds and the
          set's own caps, stores the result on the set and its sources, and
          answers {
            profile_version,
            agreed:      the same fields, as they now apply,
            adjustments: [{field, proposed, agreed, reason}, ...]
          }
```

- The producer calls `Negotiate` when it starts and whenever a camera's
  settings change. A set that never negotiated uses the defaults: a segment
  duration of 64 MB ÷ `max_bitrate`, live mode, and the policy's timeouts.
- The producer **must use the agreed values**. When the CP adjusts a segment,
  it keeps the camera's `max_bitrate`, which the producer cannot change, and
  changes the **segment duration** instead. Example: 1 Mbps × 2 min = 15 MB is
  below the 32 MB floor, so the agreed duration becomes ~4.3 min.
- The agreed values travel **in the access token** ([§33.2](10-security.md#332-access-tokens)):
  `max_length`, `mode`, `idle_timeout`, and `abandon_timeout`. A node enforces
  them per upload, within its own hard caps. It needs no knowledge of sets,
  and it cannot be asked for more than the CP agreed to.
- `max_length` is what a stream running at its ceiling can legitimately
  produce for one segment:

  ```text
  max_length = max_bitrate × (segment duration + keyframe interval + 2 s)
  ```

  The keyframe interval is the longest a boundary can wait past its phase,
  since segments cut only at keyframes, and 2 s is one encoder burst: the
  VBV buffer a capped-VBR encoder may release at once
  ([§38.3](15-producer.md#383-managed-capture)). For a 2-minute segment
  that is 3% of headroom; for the 32-second segment of a 16 Mbps camera,
  12%. A flat percentage would be too little for the short one.
- Every allocation carries the current `profile_version`. When an operator
  activates a new `UploadPolicy`, the CP re-clamps stored profiles, the version
  changes, and the producer negotiates again on its next allocation.
- In a set with `auto_raise` on, a source the CP raised for starvation is
  agreed at least the raised ceiling, whatever the producer proposes, with an
  adjustment that says so; the raise also moves the version, which the
  heartbeat carries too ([§38.5](15-producer.md#385-choosing-the-ceiling)).
  The policy's cap and the set's total still apply on top of it. An encoder
  the producer runs takes a ceiling agreed other than the one proposed, up
  or down, at the next segment boundary.
- The CP decides and stores in one transaction, holding the set's row and
  then its sources' while it reads them, so a heartbeat that stores a
  source's starvation meanwhile waits for the negotiation instead of
  changing the row under it; so does a person's patch of either, and
  another negotiation of the set.

**Bitrate is a ceiling, not a rate.** Encoders either hold a constant bitrate
(CBR) or vary it with the picture (VBR). A quiet scene then costs a fraction of
a busy one, while picture quality stays even. Most CCTV scenes are quiet most
of the time, so VBR saves a lot of storage, but its rate is not a number
anyone can declare in advance: the bench measured a constant-quality encoder
at 8.6 Mbps on a noisy night scene ([producer bench](producer-bench.md)).
So a producer declares **`max_bitrate`**:

- the ceiling for **all streams in the segment together**: video, audio, and
  anything else the container carries;
- met by CBR, or by **VBR with a cap** (recommended). Uncapped constant-quality
  encoding has no ceiling to declare, and the node refuses bytes beyond
  `max_length`;
- used for everything that must hold in the worst case: `max_length`, the
  lamina size bounds, and the link check below;
- bounded twice: the `UploadPolicy` caps any single `max_bitrate` (default
  32 Mbps), and a tenant admin may cap a set's total (`max_bitrate_total`), so
  a mistaken or compromised producer cannot multiply its footprint and eat
  the retention of the tenant's other cameras;
- chosen by the producer, or for it: `max_bitrate: auto` starts from the
  camera's mode and is raised from observation
  ([§38.5](15-producer.md#385-choosing-the-ceiling)).

Segments are still **cut by duration**, at the keyframe nearest the staggered
phase ([§12.2](#122-resumable-part-uploads)), or earlier when a segment
approaches `max_length` ([§38.2](15-producer.md#382-cutting-segments)).
Durations keep segment boundaries deterministic and time ranges aligned. Under VBR, the lamina size varies
instead: a quiet segment is small, and a busy one approaches `max_length`. The
bounds apply to the ceiling, `max_bitrate × duration`, which should be at
least 32 MB and must be at most 512 MB. A small lamina from a quiet scene is
fine: the number of laminae per hour is fixed by the duration, and a quiet
camera costs a sink little time.

Two rules bound the duration from above: the 512 MB ceiling and "a segment
lasts at most a quarter of the epoch" ([§25](07-storage-node.md#25-lamina-size)).
For a source under about 0.28 Mbps (audio only, a very low-resolution camera)
the 32 MB floor cannot be reached within a quarter epoch. **The epoch rule
wins**: the duration is capped at `epoch / 4` and the floor is a target, not
a bound. Such laminae are small anyway, as VBR laminae already are.

The **keyframe interval** is negotiated with the rest of the profile
(default 2 s, at most 4 s). Segments can only be cut at keyframes, so the
interval bounds how far a boundary drifts from its phase, and it is part of
`max_length` above.

**Observed rate.** What a source actually writes is learned from what it
commits. For each source the CP keeps an **observed rate**, the size of its
committed laminae divided by their data time span
([§10](02-data-model.md#10-time-semantics)):

```text
recent       exponentially weighted average, half-life of one epoch
expected     max(recent, the rate in the same hour of the previous day)
```

The second term anticipates daily patterns: the noise that raises bitrates at
dusk shows up in yesterday's figures before it shows up in the last hour's.
`expected` is capped at `max_bitrate`. Until a source has committed anything,
`expected = max_bitrate`.

The observed rate feeds the estimates, never the limits:

| Uses the expected (observed) rate | Uses `max_bitrate` |
|---|---|
| `Shale-Size-Hint` for live uploads | `max_length` in the access token |
| capacity forecast ([§11.1](03-placement.md#111-capacity-forecast)) | lamina size bounds |
| "time until the cluster runs out" | link check: the uplink must carry the sum of its set's ceilings |
| the estimated end of an incomplete lamina ([§19](05-read-path.md#19-reader-semantics)) | |

The observed rate is state, but it is **derived**: it can be recomputed at any
time from the laminae table, so it adds no new source of truth. It is cached on
the `Source` row.

**Why bounds.** The lower size bound keeps the per-lamina fixed cost small on
HDDs ([§25](07-storage-node.md#25-lamina-size)). The upper bound caps node RAM,
the loss unit, and upload duration. Timeout bounds keep an abandoned upload
from holding a node's slot indefinitely, and keep a slow link from being cut
off too early.

## 13. Retry and Reallocation

### Same-target retry (resume)

Transient transport errors are retried against the same target: connect/TLS
timeouts, connection reset, `502`, `504`, and `503` (honoring `Retry-After` up
to `retry_after_cap`, default 2 minutes). An interrupted upload resumes from
its offset ([§12.2](#122-resumable-part-uploads)).

Over HTTP/3 ([§35.6](12-api.md#356-storage-node-http-data-plane)) it is the
same, and a handshake that does not complete is no failure of the target:
the request goes over TCP, and the target stays on TCP for a while.

The limit is based on progress, not attempt count. A slow link may reconnect
many times. The producer keeps resuming as long as each attempt advances the
offset, and gives up on the target after `resume_timeout` (e.g. 2 minutes)
without progress. Only an offset past the furthest one so far is progress: a
`409` that names the offset the request stated is asked again after a pause,
not at once, and does not extend the limit. The limit holds within a request
too: one whose body the node stops taking, or whose answer does not come,
for `resume_timeout` is ended by the producer, which asks for the offset and
goes on from there or gives up. The time a live request waits for the
camera's next bytes does not count. The same silence through a satellite may
be the node's or the satellite's: with `upload_via: auto` the producer goes to
the node directly, and otherwise it counts against the candidate. The producer
also gives up on the target when the token cannot be renewed. The latter is no
fault of the target's and the attempt's siblings share its TTL, so it
skips the placement retry: the producer asks for the slot again and gets a
new attempt of the same lamina ([§12.1](#121-flow)).

### Placement retry

After that, the producer moves to the next candidate: one returned with the
allocation, each of which carries its own `attempt_id` and token, or one from
`LaminaService.Reallocate`. Before it moves, it reports the failed attempt
(`LaminaService.ReportAttempt {attempt, failure_reason}`), which marks the
attempt `FAILED` and feeds health ([§27](09-operations.md#27-node--device--sink-health-and-quarantine)).

```text
lamina O123
attempt A1 → sink S-0412 (node17) → FAILED (I/O error)
attempt A2 → sink S-0087 (node42) → STORED
```

### Immediate reallocation

These errors skip same-target retries: `ENOSPC`, device I/O error, sink or
device unavailable or quarantined, `413`, explicit reject.

The node answers `410 Gone` where it knows a retry cannot help: no room on the
filesystem, a device error, an upload whose `fsync` failed, a sink whose disk
is not there ([§22.2](07-storage-node.md#222-sinks-and-devices)), a device it
excluded itself ([§27](09-operations.md#27-node--device--sink-health-and-quarantine)).
So it does for a new upload to a sink that takes no writes now, because it is
`CRITICAL` ([§21.1](06-retention-gc.md#211-watermarks)) or because the CP told it so, as for a
device in quarantine: that may pass, but not while a segment waits. A producer
takes any 4xx without an offset as final for the candidate and goes to the next
at once.

### Limits

```text
same-target:  until resume_timeout without progress
placement:    2–3
```

When the rounds are exhausted the segment is stored nowhere yet. The
producer keeps it and tries again after a backoff (1 s, doubling to 30 s)
for as long as its RAM budget allows ([§16](#16-producer-backpressure)):
the same lamina, its attempts renewed by the CP. Only a segment the
producer gives up, because the budget is exceeded or the CP refused its
start for good ([§10](02-data-model.md#10-time-semantics)), makes its
lamina → **LOST** (`LaminaService.ReportFailure`). A segment that cannot be
stored holds only its own source's queue, and only until the budget drops
it, so one lamina never blocks the ingest pipeline for long.

## 14. Duplicates and Orphans

**One physical copy is best effort.** If attempt A1 is slow rather than dead,
it can commit after A2 did.

- The index has a unique constraint on `lamina_id`. The first
  `LaminaStored` wins, and later ones for *other* attempts mark their attempt
  `DUPLICATE`. Redelivery of the same event is recognized by `attempt_id` and
  changes nothing, unless the lamina is `LOST` (below). The CP holds the
  lamina's row while it decides, so of two nodes' events at once one is first.
- Exception: a **complete** attempt always beats an **incomplete** one ([§15](#15-partial-laminae)).
  If an abandoned live upload was finalized first and the producer later
  stored the full segment elsewhere, the full one replaces it, and the
  truncated one becomes the duplicate. A complete lamina is replaced by
  nothing.
- **A late event still counts.** A `LaminaStored` for an attempt already
  marked `ABANDONED` or `FAILED` moves it to `STORED` (or `DUPLICATE`), an
  lamina already `LOST` returns to `COMMITTED`, and a lamina whose row was
  removed is recreated from the event. The node's word about what is on its
  device is final; the CP's timeouts are guesses. So a lamina made `LOST` by
  a `LaminaMissing` that was wrong comes back too, when its file or a
  duplicate of it is told of again: by the node's replay after a restart, or
  by a reconciliation. An ordinary one names only the files committed since
  the sink's last ([§34.9](11-deployment.md#349-events-and-directives)), so
  for older ones an operator asks for a full one
  ([§29](09-operations.md#29-metadata-index)).
- A duplicate's file is left for GC, which reclaims it once its xattr dates
  say so ([§21.3](06-retention-gc.md#213-orphans)), or at once when the
  lamina is deleted early ([§20.3](06-retention-gc.md#203-rescheduling)). Once
  the file is confirmed gone the attempt is `ABANDONED`.

**Orphans** are files in a sink that the index does not know: a lost commit
event, a duplicate nobody deleted, or data left over after an index loss.
They waste space but never break correctness. Reconciliation turns most of
them back into known laminae ([§34.9](11-deployment.md#349-events-and-directives));
GC reclaims the rest after their xattr `date_expired`
([§21.3](06-retention-gc.md#213-orphans)).

**Missing laminae** are index entries whose file is gone. They are detected
lazily: when a valid token names a key the node does not have, the node
answers `404` and pushes `LaminaMissing`. Not having it is the file not being
there on a sink that is; any other error (an I/O error, no descriptors left, a
permission, a disk that is not mounted) says nothing about the file, and is a
`503`. The CP marks the lamina `LOST`,
unless it was `DELETING`, in which case the deletion is simply confirmed
([§21.2](06-retention-gc.md#212-protocol)). The node reports its own
housekeeping the same way: a damaged file it removed ([§12.3](#123-why-there-is-no-temp-file-and-no-rename))
or an abandoned buffered upload it deleted ([§15](#15-partial-laminae)).

## 15. Partial Laminae

A segment can end early in two ways.

**The camera stops** (set powered off, camera fault). The producer still
controls the upload. It ends the segment where the recording stopped and
completes the upload normally, with the real `date_ended` and size. If the
container is broken, the producer drops the segment instead. When frames
return within the same slot, the next segment is a second lamina of that
slot ([§12.1](#121-flow)); the slot's phase boundary cuts it as usual.

**The producer disappears mid-upload** (destroyed, powered off, link gone for
good). This case matters for CCTV: the last minutes before a producer is
destroyed are often the most important footage. With live upload, most of the
segment is already on a sink. When such an upload has been idle for
`abandon_timeout`, the node:

1. flushes and keeps what it has,
2. finalizes the file as a committed lamina flagged **`incomplete`**, with
   the size it actually has and no `date_ended`,
3. publishes `LaminaStored` with `incomplete: true`.

From then on `HEAD` and a resumed `PUT` answer with `Shale-Incomplete: ?1`
([§12.5](#125-idempotent-uploads)). A producer that comes back and sees it
knows the node has closed the lamina without the tail. If it still holds the
segment (`retain: committed`) and had sent part of it there, it uploads the whole segment to the next
candidate, and the complete copy replaces the incomplete one
([§14](#14-duplicates-and-orphans)). Until it is stored the incomplete one
stays readable, and it stays for good if the producer gives the segment up.
When no other sink is left, the one that has the truncated file takes the
whole segment too, at a new key. The new file has the lamina's dates as they
are by then, rescheduled or not ([§20.3](06-retention-gc.md#203-rescheduling)).

**The producer restarts within the slot.** What it sent before is one
lamina, incomplete, and what it records from then on is another, with a gap
between them for the time it was down. The timeline lists both, and an export
has both in one file ([Incomplete recordings](mp4-export.md#incomplete-recordings)).
The console's player plays both, the first up to its last whole fragment
([§40.5](17-console.md#405-playback)). Until the node has
finalized the first, `abandon_timeout` after its last bytes, the timeline has
only the second, and an `IN_PROGRESS` gap where the first will be. Under live upload nothing that reached a sink is replaced;
a buffered upload cut off by the restart is deleted, as below. A producer
from before this rule that is back within seconds of the slot's start still
sends its new segment as the first one's lamina, which replaces the earlier
seconds.

The node does not parse media. Producers that use live upload must use a
**streamable container**, fragmented MP4 ([§38.1](15-producer.md#381-inputs)),
so that any prefix is playable up to its last whole fragment. A lamina cut
short lacks the index its closing would have written
([§23.1](07-storage-node.md#231-self-describing-laminae)) and reads
sequentially. The media server works out the real duration when it reads
the lamina; the index carries an estimate
([§19](05-read-path.md#19-reader-semantics)).

A buffered upload that is abandoned is deleted instead, and the node reports
it (`LaminaMissing`). Its producer still holds the whole segment and will
have re-uploaded it elsewhere if it could.

## 16. Producer Backpressure

When no candidate accepts a write (all sinks at `max_uploads`, all targets
failing, the CP or every node out of reach), the producer buffers segments
**in RAM** and retries with backoff, in order, the oldest first. When its
buffer is full, it drops the oldest unstored segment and reports it LOST.
An allocation the CP refuses for good, a start further ahead than the
horizon allows ([§10](02-data-model.md#10-time-semantics)), drops the
segment at once: waiting would not change the answer. A refusal for how the
source or the producer stands with the CP (`FAILED_PRECONDITION`,
`PERMISSION_DENIED`, `NOT_FOUND`: no ceiling negotiated yet, a managed source
waiting for its starting ticket, a certificate changed a moment ago) can
pass: the segment is kept and asked for again, and dropped once such refusals
have lasted for `resume_timeout`.

**The budget holds during an upload.** It is looked at whenever a segment
opens or closes and every second, not only between two uploads: a node that
is busy or silent holds one upload for `resume_timeout` and more. While it is
exceeded, the oldest segments of the sources that are behind go, the one
being sent first, whose upload ends there. A source is behind when a closed
segment waits behind another. Each one counts as `lost` with the reason `over
the RAM budget`, or as `cut` when its start had been let go to a node or a
satellite ([§12.2](#122-resumable-part-uploads)). A source that keeps up is
not cut off in the middle of an upload, so what is held can exceed the budget
by the segment each such source is finishing and the one it records. If the
budget is exceeded with no source behind, the next segment about to be sent
is dropped instead: the buffer is too small for the fleet.

Producer parameters:

- upload mode: `live` or `buffered`
- `retain`: `committed`, `written` or `accepted` ([§12.2](#122-resumable-part-uploads))
- RAM buffer size (`buffer`, 512 MiB by default): what it counts is what is
  held, so under `committed` it must cover the fleet's segments in flight,
  `sources × max_bitrate × segment_duration` and headroom for a segment that
  waits; under `written` a source that is being taken holds about one part
  (16 MB) and a tail, and only the segments no node has taken yet, an
  outage's, are whole; under `accepted` a source holds about a request's
  part (1 MiB), and segments are whole only while the satellite passes them
  through ([§41.9](18-satellite.md#419-retain-accepted)). A segment handed
  off to the satellite leaves the producer's queue, and is the satellite's
  to store or to report. A control-plane restart is some twenty seconds
  without allocations: at 120 Mbps of intake that is 300 MB held.
- maximum age of a buffered segment
- retry backoff
- max concurrent uploads
