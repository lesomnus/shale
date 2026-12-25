# Central camera authority

The tenant CP API stores camera inventory, immutable logical Source bindings,
assignments and resumable job/publication state. This is the authority layer of
[#193](https://github.com/lesomnus/shale/issues/193), implemented by
[#194](https://github.com/lesomnus/shale/issues/194). It does not itself discover
cameras, initialize them, change a Producer's capture processes, store passwords,
or implement a DHCP server.

The existing local provisioner and manually configured USB/RTSP Producers keep
working. Adding CP inventory or publishing a desired specification creates
control state, not running capture. CP-backed credentials/presets, adopted
Workers, SourceProvider consumers, dynamic capture and combined edge execution
are separate follow-ups #195–#202.

## Authority and scope

Every CameraNetwork, CameraDevice, CameraAssignment, CameraBinding and CameraJob
has immutable tenant/site scope at the usual Payday fields 2 and 3. A network's
site must match its assigned Set. A binding derives scope from its assignment;
its Source remains in that same immutable Set. Device IPs and observed MAC/model
values never grant ownership, select credentials, or move a logical Source.

Camera services are mounted on the tenant API only. They are not ordinary viewer
reads. With roster enabled, operators need grants for the relevant custom
methods or services. Existing Producer/Reader allowlists and ordinary viewer
permissions are unchanged. With roster operator authorization disabled, the
existing tenant-person administration policy is retained; this feature does not
invent a new implicit administrator identity.

Generated Get/List/Watch methods provide scoped observation. Generated
Add/Patch/Erase, where an entity has them, are refused even for operators
(none has an Apply, and only a worker an Erase): they could bypass Source
reservation, ownership, job fences and immutable-input checks. The custom
operations below are the only external write path. They call the normal
transactional/recorded/scoped layers; direct Ent reads are limited by already
resolved tenant/site-scoped parent IDs.

`worker_slot` is an administrator-selected routing label. It is not a machine
identity or a permission to claim work. `worker_id` identifies an explicitly
adopted CameraWorker in the exact tenant/site. Arbitrary UUIDs and unapproved
machines are rejected. Job Claim/Report/Publish allow an operator or the current
assigned Worker; the lease owner is the authenticated actor, never a
request-supplied ID. See [the outbound Worker contract](camera-worker.md).

## Models and operations

| Entity | Custom operations | Meaning |
| --- | --- | --- |
| CameraNetwork | Configure | Explicit canonical CIDRs, seed addresses, multicast intent and local interface hint |
| CameraDevice | Claim, Observe | Stable inventory key in one network, separate authenticated/untrusted identity evidence and mutable endpoints |
| CameraAssignment | Assign, Snapshot, Handover | One network, one immutable Set, its approved Producer, execution slot and aggregate catalog revision |
| CameraBinding | Bind, SetCollect | Stable logical role, claimed device and permanent Source identity; desired versus observed/applied state |
| CameraJob | Create, Claim, Report, Publish, Cancel, Resume | Pinned inputs, durable idempotency, physical-device writer lease, verified results and publication; an operator settles or resumes one |

Creation of an assignment requires an existing adopted Producer for the target
Set. The empty-Producer runtime bootstrap is #199; this API does not require or
automatically create a synthetic source.

Claiming the same `(network, device_key)` returns the same inventory row. The
key is an explicit inventory claim, not the current IP; DHCP updates use Observe.
Claim is not proof that advertised serial/MAC values are globally unique.
A Worker's discovery never moves a recording camera's endpoints: it stages a
bounded, expiring transport candidate in `CameraDevice.transport`
([camera Worker](camera-worker.md#transport-candidates)). An operator's Observe
that changes the endpoint set clears those candidates. `CameraDevice.clock` is
the camera's own clock as the assigned Worker last read it, recorded only
through `CameraPolicy.ObserveClock`
([camera clocks](camera-worker.md#camera-clocks)); nothing writes that reading
to the camera. A preset's `time_sync` is what sets a camera's clock
([camera time sync](camera-policy.md#camera-time-sync)).

Bind reserves the logical key and Source centrally. It generates a stable alias
when none is provided, reuses a matching existing provisioning binding, or imports
an explicitly referenced manual Source. An existing alias in another Set or
with a different binding is a conflict, not permission to adopt that camera.
Bind preserves Source ID/history and adds the logical/physical binding labels.
Use the existing provisioning binding/device keys when importing such a Source;
a conflicting established label cannot be silently replaced.

Configure/Observe/assignment updates and SetCollect use the read row's
`date_updated` as `expected_version`. A stale or absent precondition is Aborted. Custom write responses are read back
inside the transaction so their version timestamps use the database's persisted
precision, including PostgreSQL microseconds.
Network edits cannot exclude existing device endpoints or published capture
inputs. Snapshot also validates published inputs against the current network;
a failed validation or CP read is an error, never a successful empty catalog.

### A managed set stays managed

A set's first assignment makes it camera-managed: its Producer takes its Sources
from the CP catalog alone, `SetService/Negotiate` is refused, and only a Source
with an admitted camera binding is allocated for. Sources the Producer's own
configuration defined there (`producer.sources`, `producer.demo`) stop.

So `Assign` refuses the first assignment of a set that has Sources no camera is
bound to, with `FAILED_PRECONDITION` naming them, and writes nothing. The caller
either uses another set (with its own Producer), or says
`acknowledge_unmanaged_sources` (`shale camera-assignment assign
--acknowledge-unmanaged-sources`). A Source that is about to be imported by
`Bind` is unmanaged until then, so that path acknowledges too. An assignment
that already exists is answered or changed without the field.

It is for good. No operation ends an assignment, and the check that a set is
managed counts every assignment it ever had, an erased one included. Reading
only live ones would not give the set back:

- A binding keeps its Source for good, so that no capture without an epoch is
  taken for the camera's. The set would hold Sources that refuse every
  allocation, and the set's prefetch fails with them.
- A stopped capture's epoch has five minutes to upload what it holds, authorized
  through its assignment. Without that row those recordings are refused.
- `Negotiate` agrees a profile for every member of the set, the ones whose
  limits the catalog fixed included.

The Sources and recordings of a managed set stay readable. To record by a
configuration again, adopt a Producer for another set.

## Durable jobs and fencing

Create binds a tenant-scoped `request_key` to canonical immutable inputs. An
identical retry returns the same job; reuse for another binding/input conflicts.
Policy/preset and credential fields are versioned references, not mutable names
or secret material. This layer validates their shape and purpose; it does not
claim a reference has been resolved or a central secret has been prepared. #196
must make the intended initial administrator credential durably recoverable
before an execution worker is allowed to change a camera password.

Claim requires an operation key, expected job version and a 1–300 second lease.
It records the actual actor, current assignment generation, deadline and a
physical-device-wide monotonic lease generation. A different job or executor
cannot claim an actively leased camera. Repeating the same last operation key
and payload returns the prior result without issuing a new lease or publication;
a different payload or owner conflicts. Replayed Claims additionally revalidate
current assignment/device generation, ownership and expiry: an old Claim is not
a way to obtain a revoked or expired execution grant. Older writes with stale
versions are rejected and must resynchronize rather than being replayed as new writes.

Report and Publish check the actor, unexpired lease, physical-device owner and
both generations in the same transaction. Moving an execution slot or handing
over the Producer increments assignment generation and fences old reports.
After expiry/replacement, a new Claim can resume the same pinned job; applying or
verifying progress is retained. A camera call that timed out may have succeeded:
reinspect with the prepared exact credential before another write. CP leases do
not fence firmware or terminate an already in-flight HTTP operation.

Terminal jobs and idempotency records cannot be erased through generated CRUD.
A physical-device slot may be claimed by a different job only after the previous
job is explicitly settled/terminal. Expiry alone does not prove a camera write
stopped: resume and reconcile the same pinned job first. SetCollect(false) cancels outstanding jobs for that binding so an old publication
cannot silently reenable collection. Stopping collection never erases the Source
or its recordings.

A job the CP made itself to [reconcile drift](camera-policy.md#reconciling-drift)
gives way to one somebody asks for. Creating theirs, or handing the assignment
over, settles it CANCELED with `superseded` in the same transaction, after which
its Worker's CheckJob and Publish are refused. A write it had already sent may
still be under way, so its lease keeps its expiry and Claim of the next job waits
for that. A binding has at most one such job, and none while any other is
unfinished: it is made in the Producer's report, under the assignment's lock.

### Failed executions

A Worker whose execution failed reports it with `retry_after_ms`. The report
ends the lease, leaves the stage and the checkpoint, and writes
`CameraJob.retry`: how many executions failed in a row, the code of the last,
when it failed and when the next may start by the CP's clock. Until then Poll
leaves the job out and Claim refuses it. The Worker chooses the delay, a day at
most ([its back-off](camera-worker.md#execution-and-recovery-seam)); the CP
keeps the count, so a restarted or replaced Worker does not start it over.

The 16th failure in a row parks the job (`retry.parked`): it stays unfinished
with everything it knows and no Worker is offered it, however long it waits.
With the default interval that is about five hours of tries, plus what each
took. A job that becomes ACTIVE has no `retry`.

What the failure was is in `retry.code`, and for a failed media check in
`observed.warnings`: one `media_mismatch` for each setting, with the expected
value as `requested` and the measured one as `applied`. A camera that only delivers
fewer frames than it is set to does not fail its job: that ends ACTIVE with a
`media_rate_reduced` warning of the same shape
([a camera that delivers less](camera-provisioner.md#a-camera-that-delivers-less)).
The console's *Cameras*
page shows them, and so does `shale camera-job get JOB_UUID`.

An operator has two decisions about an unfinished job. Both take the job alone;
`expected_version` is optional and checked when given.

```sh
shale --config operator.yaml camera-job resume JOB_UUID
shale --config operator.yaml camera-job cancel JOB_UUID
```

Resume clears `retry`, so the job is offered at once, with its pinned inputs,
checkpoint and selected alternative. Cancel makes the job CANCELED and ends its
lease: the Worker is refused at its next device step, report or publication. A
request already sent to the camera is not undone. Unlike SetCollect(false),
Cancel leaves the binding, its desired specification, the catalog and the
Producer alone, so a camera that records goes on recording; a specification
this job already published stays published. A canceled job cannot be resumed and
discovery does not enroll its camera again by itself: use
`shale camera-policy enroll`. A Worker may call neither.

#### Reconciliation jobs

A job with `inputs.reconcile` has [bounds of its own](camera-policy.md#reconciling-drift),
and those govern it, not the count above:

- What a camera or its media answered (a refused credential, a changed TLS key,
  unsupported settings, `media_mismatch` and the other media codes) ends it
  FAILED at once, before its publication. It is not tried again; the episode's
  attempts and waits decide when there is another job.
- An execution that was cut off, and a published repair that waits for its
  capture, are tried again under `retry` as above, with a delay of a minute at
  most. That job is never parked: it ends 30 minutes after it was made. However
  often it was executed, it is one attempt.
- Cancel settles it CANCELED with `canceled`, and its episode gets no other
  (`exhausted`). Its lease keeps its expiry, as when it is superseded, and Claim
  of the next job waits for that. What it had published stays published.
- Resume offers a waiting one at once and extends nothing. It is refused for one
  that is finished, or that its fences or its time already ended.

## Publication, snapshots and readiness

Publish requires a verifying job, bounded independently decoded media evidence,
effective settings matching the proposed capture profile, and the pinned
streaming credential reference. It validates a credential-free RTSP endpoint in
the assigned network and reserves the binding/Source IDs, alias and labels.
Source metadata labels are synchronized in the same transaction, preserving
unrelated labels, so normal Producer registration can validate the specification.
Explicit nonempty names/zones are copied; profile negotiation remains the
Producer/Set negotiation path. The Source's row is held before Publish reads
it, after the set's, the network's, the assignment's and the device's (the
one order every camera operation takes them in, `server/core/camera.go`), so
a write that does not hold it -- a Producer heartbeat storing the Source's
starvation, a node's observed rate, a person's patch -- waits for the
publication rather than moving the Source's version under it. Managed specifications exclude commands, vendor clients and plaintext secrets.
Unknown nested wire fields, userinfo and authentication query parameters are
rejected instead of being persisted as an opaque JSON side channel. URI queries
are limited to noncredential stream selectors.

The transaction updates binding desired state, job deployment-ready state and
one aggregate assignment `catalog_revision`. The monotonically increasing
counter covers every binding/spec/membership publication; it is not the maximum
of several row timestamps. Nested Source creation joins the same transaction. A later Binding/job failure rolls back the
Source and its recorded changes as well; no orphan Source is committed.
The acknowledgement is returned only after commit.
Combined execution may then update its memory catalog. It must rebuild from CP
if a crash happens before or after that notification; memory is not the only
copy. This publication API does not send a localhost callback or restart a
Producer.

Snapshot returns one consistent revision and all collecting Source specifications.
Assignment Watch notifications tell consumers to re-fetch it; consumers must
resnapshot after reconnect/drop rather than assume notifications are a durable
complete event log. A successful empty snapshot is distinct from failure.

`DEPLOYMENT_READY` is not `ACTIVE`. Active reporting requires all of:

- The exact currently published revision acknowledged as applied.
- Independent decoded media and advancing decoded live-frame observations after
  publication; a Live URL or a packet counter alone is insufficient evidence.
- A fresh assigned Producer heartbeat showing that Source ingesting.
- A new complete committed lamina whose start and commit are after publication.

The Worker waits for these in the execution that published. The last is what takes
time: a capture's first lamina is cut at the Source's phase, so it lasts up to one
segment, which is about two minutes at 4 Mbps and longer below that. The Worker
waits a minute for the capture to be applied, and once it is, for the segment
duration and keyframe interval it was admitted with and a minute more. That is
five minutes in all at most, since it executes one job at a time. An execution
that has not seen everything by then fails with `media_not_ready` and is
[tried again](#failed-executions); the publication stands.

What the running capture's media says of the published profile afterwards is in
`CameraBinding.media`, from the assigned Producer's `ReportMedia`
([media health](producer-lifecycle.md#media-health)). It is an observation: it
changes neither the desired specification nor the application, and does not
undo ACTIVE.

For #194, applied/live observations are typed acknowledgements from an authorized
operator. They are not independently obtained Producer-runtime acknowledgements.
#198/#199 must correlate the actual Producer-applied binding/catalog revision
(for example through SourceReport/status) rather than treat an already-running
imported stream as proof of a new specification. #202 exercises actual WHEP/WebRTC
frame progression and independently playable committed output. Zero GOP interval
means unknown; #194 does not invent a random-access cadence or close #190.

## Approved Producer replacement

Handover requires the assignment version/generation and a separately joined,
pending, unassigned replacement Producer from the same tenant. It atomically
soft-erases the old Producer, adopts the replacement into the existing Set and
advances assignment/catalog generation. The replacement gets its own key and
certificate; no old private key is copied. Existing Source IDs, immutable
Tenant/Site/Set and archives remain untouched.

Revocation stops subsequent CP operations by the old identity and old job
reports. Already-issued Storage/Relay capabilities and existing media sessions
retain their own expiry/drain semantics. This operation does not claim instant
data-plane termination. Coordinated handover must account for that bounded
remaining authority before claiming exclusive media production.

## Adoption of existing installations

An operator can create a camera network, claim inventory, assign the existing
adopted Producer and explicitly bind its existing Sources. This does not rewrite
local capture YAML, copy a private key, rotate a camera password, import plaintext
credential URLs, restart recording or expose DHCP on Wi-Fi. Preserve local
configuration until the CP-backed runtime is installed and verified.

Central credential import/encryption and preset migration belong to #196/#197;
local file-provider data is not automatically mirrored into inventory or capture
specifications. The following edge runtime/deployment work controls service
startup, applied-state caches, finite RAM buffering and isolated-interface DHCP.
A durable video spool and general offline cold-start recording are not part of
this authority layer.
