# Central camera policy and pinned execution

An optional `CameraEnrollmentPolicy.bootstrap` pins an explicit compatibility
profile identifier, `http` or `https` web scheme, and web port (1–65535). All
three values are required when present; the CP validates syntax without
guessing firmware, choosing defaults, or consulting an installed driver. The
profile contains no address, URL, credential, or activation grant. A Worker may
report an explicitly selected profile as unsupported if it is not installed.

Enrollment copies this selection into immutable `CameraJobInputs.bootstrap`.
An operator may also supply it on a direct job; a policy-derived job must match
the exact policy value, including absence. The portable request and typed
checkpoint retain the selection through retries, transport recovery and
assignment replacement. Bootstrap jobs require a typed checkpoint before
publication. Absent pins preserve legacy behavior, while activation continues
to require `allow_activation`, scoped credentials and a current execution lease.
The installed web transport derives its host only from freshly authorized camera
addresses; the pin supplies the scheme and port only.

This document describes the central API and execution contracts introduced in
#197 and used by the managed edge.

## Authority and revisions

CP stores immutable preset and enrollment-policy revisions. A revision belongs
to one tenant and optional site. A policy names one camera network and a preset
revision in the same scope. Editing either body creates a new revision; it does
not rewrite a revision referenced by an existing job.

The camera network selects its active policy using its existing version/CAS
boundary. Activating a different policy affects subsequent enrollment decisions.
Reapplying settings to an existing binding requires a new job with a new intent
key; activation does not reset cameras, rotate passwords or restart capture.

Generic generated mutations must not bypass immutable-revision validation.
Operator access follows the existing tenant/site wall. Machine access is custom
and job/assignment scoped; an approved Worker cannot list a tenant's rulesets,
edit policy, assign itself or impersonate a Producer.

## Explicit device TLS identity

An enrollment revision may contain `device_tls_identities`, each approving one
exact CameraDevice ID and public-key SPKI digest for an explicit HTTPS bootstrap
profile. Enrollment copies only that device's approval into the immutable job;
normal PKI remains the default. This does not grant activation, ownership or
credential access based on discovery hints.

The [device TLS contract](camera-tls-identity.md) defines operator approval,
per-device scope, checkpoint recovery, transport verification and key withdrawal.
A job that meets a key other than its pin stops with that key, and
`CameraPolicy.ApproveTLS` approves it in one request: a new revision of the
active policy with that device's key, activated by network CAS, and a successor
job pinned to it ([approving a changed key](camera-tls-identity.md#approving-a-changed-key)).

A policy may instead set `tls_verification: "skip"`, off by default. Its jobs
then check no web key and identify a camera by its recorded MAC and serial
only; administrator credentials go to an endpoint whose key is unverified. The
revision shows the setting, and only a revision that says so makes a job skip
([skipping TLS verification](camera-tls-identity.md#skipping-tls-verification)).

## Automatic first factory TLS trust

An isolated private camera network can explicitly opt in to
`CameraEnrollmentPolicy.trust_new_factory_tls`. Inventory remains unbound until
the assigned Worker completes a credential-free known factory challenge and the
CP commits the first exact SPKI pin together with the enrollment job. Existing
accounts, bindings and changed keys cannot use this path. See the
[first-enrollment trust contract](camera-first-enrollment-trust.md) for the
required policy, expiry, ownership and recovery boundaries.

## Preset representation

Reuse `camera/preset.Provider` for rule validation, precedence, conflict checks,
canonical fingerprints and composition. The CP wire representation must preserve
all of its semantics:

- Initialization frequency, smart codec and time sync, profile token, codec,
  resolution, fractional FPS, bitrate and GOP are typed fields. A capture profile's keyframe interval alone
  cannot represent a device's requested GOP length.
- Preserve fields and required fields retain their separate meanings.
- An absent fallback override inherits alternatives; an explicitly empty override
  clears them. Encode that distinction with a presence-bearing wrapper.
- Rule order is not precedence. Equivalent content has the same fingerprint;
  equally specific conflicting patches remain an error.
- DHCP leases, MAC addresses, serials and discovery scopes are matching inputs.
  They are not machine identity or a secret-delivery grant.

The CP-backed `DevicePresetProvider` resolves against the job's pinned immutable
ruleset, never the network's latest policy. It returns a detached resolved
snapshot, including matched rule IDs, requested settings, ordered alternatives,
required fields and the full immutable reference. It does not expose unrelated
rules or a tenant-wide ruleset to a Worker.

## Enrollment decisions

Automatic enrollment is explicitly enabled per network policy. The default is
observation without camera writes. A policy bounds eligible observations,
assignment, device/binding count and whether first-time activation is permitted.
Missing or unsupported policy leaves visible waiting state; CP errors never
become an implicit local-policy match.

An observation is accepted only from the currently approved Worker assigned to
that network, with current assignment generation and bounded sanitized endpoints
inside its configured prefixes. Discovery identifiers are candidate deduplication
hints. CP assigns inventory and logical binding identities; a current IP never
becomes the authoritative identity. Previously authenticated physical identity
must not be silently replaced by a matching unauthenticated hint.

The accepted decision records the exact policy and preset revisions. Durable
credential preparation precedes job creation and every password-changing camera
call. The credential store owns idempotent preparation; policy code requests a
bundle through an injected preparer rather than generating or keeping passwords.
The same enrollment intent reuses the stored bundle and job. A missing preparer
or unavailable durable store leaves the decision waiting without camera writes.

New observations do not authorize factory reset, guessing an existing password,
taking over an initialized camera or disclosing an existing credential based on
MAC alone. Existing camera credentials require the normal exact assignment,
device, purpose and version authorization.

## Durable execution and recovery

The reusable provisioning engine remains independent of the CP transport. Its
central adapter persists the resolved snapshot before configuration writes and
preserves the selected candidate, initialization/apply intent, authenticated
identity, exact credential references and structured warnings across restarts.
Typed checkpoints must preserve these facts rather than projecting an entire
workflow onto a status string.

Every checkpoint and device step is bound to the current adopted Worker, job
lease, physical-device writer and assignment generation. A lost checkpoint
response stops subsequent writes until the same intent is reconciled. A changed
policy cannot replace the snapshot halfway through a job. An uncertain write
must be independently read back before an allowed fallback is considered.

Warnings retain requested, selected and independently observed settings. Required
fields, authentication failures, identity changes and uncertain writes do not
authorize downgrade. A preset change creates a new job against the existing
binding and Source; it does not erase prior recordings.

Endpoint changes are transport observations, not new physical identities. The
central adapter must reconcile a DHCP address change against the same authorized
device and pinned job without discarding the previous authenticated identity or
creating a second writer. A recording camera's move is staged as a
[transport candidate](camera-worker.md#transport-candidates) and verified by its
approved key before anything else. Arbitrary replacement is a separate operator
action.

## Provider selection and qualification

CP-managed mode selects the central policy/preset provider by default. Explicit
file-managed mode retains the same public provider contract and fallback tests;
neither path silently falls back to the other when CP is unavailable.

Qualification covers immutable edits, tenant/site/role denials, nil-versus-empty
fallbacks, matching precedence, pinned restart/candidate recovery, required-field
rejection, an opt-in automatic decision and stable Source identity. Final edge
qualification separately proves actual decoded live media and newly committed
recordings after Producer application; policy resolution is not readiness.

## Implemented surfaces

Operators use `CameraPreset.Create`, `CameraPolicy.Create`, and
`CameraPolicy.Activate` to publish immutable revisions and CAS the network's
active pointer. `CameraPolicy.Enroll` explicitly creates another intent for an
existing binding. `CameraPolicy.ApproveTLS` writes and activates the revision
approving a key a job stopped on, under the same validation and CAS, and replaces
that job. Generic mutations of either revision entity remain closed.

The assigned Worker sends `CameraPolicy.Observe` with its assignment generation.
CP first commits the sanitized inventory observation, then prepares credentials
and creates the binding/Source/job in one recorded transaction. A preparation
failure rolls back that transaction and records a fixed enrollment outcome on
the visible device. Outcomes include `policy_missing`, `policy_manual`,
`policy_not_matched`, `credential_preparer_unavailable`, `credentials_unavailable`,
`capacity_exceeded`, `reconciliation_pending`, and `enrolled`. A recording camera
seen at other endpoints enrolls nothing: the outcome is `transport_<code>` of its
[transport candidate](camera-worker.md#transport-candidates), and
`CameraPolicy.VerifyTransport` takes the assigned Worker's credential-free check
of it. `CameraPolicy.ObserveClock` takes the same Worker's credential-free
reading of a device's own clock at its authorized endpoint and records it on
the device ([camera clocks](camera-worker.md#camera-clocks)). Only a preset's
[`time_sync`](#camera-time-sync) sets a camera's clock.

An optional `Deps.PrepareCameraEnrollment` callback receives the current recorded
server and transaction driver. Its return value contains purpose-bound durable
references only. The default CP Build connects its credential store through this
callback; the policy layer retains only references. The policy's
optional activation username defaults to `admin` and affects newly prepared
activation material only. Existing/imported accounts retain their usernames.

`CameraPreset.ResolveForJob` returns only the currently leased job's resolved
snapshot. The first reported snapshot is validated against the immutable rules
and atomically pinned on that job. `internal/cameraworker.JobStore` stores the
complete typed portable workflow, bounded to 32 KiB, through ordinary leased
reports. Poll snapshots fail explicitly above two MiB instead of truncating
assignments or presenting an empty catalog. An exact unchanged historical
checkpoint can be carried in a status-only report after replacement; edits
must use today's full delivery scope and retain every pinned material version.

The `Provisioner`, `JobPresets`, `LeasedDevices`, and `JobCommitter` adapters
connect the portable engine without adding a CP dependency to `camera` or
`provision`. Every device operation obtains a fresh grant and lease deadline;
only its endpoint transport hints follow current observations. Lost checkpoint
responses cancel execution before another device write. A committed publication
can be recovered without replaying it with newly measured probe timestamps.
Authentication and readiness observation remain injected by the edge runtime.

Before calling a publisher, the run journals the first complete deployment
profile and operation ID. Later samples can vary within the verified limits;
both the central committer and the standalone file publisher reuse the first
payload and receipt. A sample above 1.3 times the pinned bitrate cannot enter
publication again. Older unresolved publication checkpoints without either pin
require explicit reconciliation before any further device operation; completed
and canceled legacy runs retain their existing behavior.

A media probe rechecks its RTSP address against the fresh job network prefixes
immediately before the LAN callback. A pending media prefix may be removed even
while the management endpoint remains permitted, so the earlier checkpoint is
insufficient authorization. Unchanged historical checkpoints still validate the
same capture declaration: changing only outer summaries cannot publish a
different profile or bypass preset resolution and candidate selection.

A preset's alternatives are tried in order when the camera does not support a
setting or when its media measures above it. The selection is checkpointed
before the next device write and only moves forward. A camera that delivers fewer
frames than it is set to, as in a dark room, takes no alternative: it is published
as set ([a camera that delivers less](camera-provisioner.md#a-camera-that-delivers-less)).
The `preset_adjusted` warnings of a job say what was requested and what was applied,
a `media_mismatch` warning what the last check expected and measured, and a
`media_rate_reduced` one the rate that is set and the rate measured. A camera that an
earlier version stepped down in the dark stays at that alternative, which is what
it was published with: enroll it again to have the requested rate back.

Checkpoint validation preserves activation-attempt flags, candidate order,
resolved intent, authenticated identity and structured fallback warnings. Outer
verification must match the saved independently decoded frame count, duration,
observation time and measured bitrate. Configured GOP values cannot substitute
for observed cadence. Legacy jobs without typed state retain their existing
explicit compatibility path; a job with policy/preset/direct configuration
cannot publish by omitting the typed checkpoint.

A repeated discovery reuses an unfinished job without regenerating secrets.
When a completed binding's address changes, transport reconciliation retains
the old policy and credential versions, the same binding and Source, and
disables first-time activation. For a camera with a per-device key, a verified
[transport candidate](camera-worker.md#transport-candidates) creates that job
itself; otherwise it follows the operator's `CameraDevice.Observe`. A terminal failure is not an implicit retry:
an operator creates a new enrollment intent. An active-policy edit alone never
reapplies settings to an existing camera; one that allows it lets the CP put back
the settings a camera was published with ([reconciling drift](#reconciling-drift)).

## Reconciling drift

A recording camera's media can leave its published profile for two reasons that
look the same from the stream. Somebody, or the camera itself, changed its
settings; or its settings are as published and the scene does it. A camera
lengthens its exposure in the dark: one set to 25 fps gave 19.9 for hours, and
25 again with the lights on. Only the first is a settings write's to change, so
the camera's own answer decides, never the measurement:

1. The Producer's [media health](https://github.com/lesomnus/shale/blob/main/docs/producer-lifecycle.md#media-health) says that
   the media has differed for a minute. `unproven` and `unacknowledged` media
   and a camera that cannot be reached start nothing.
2. Where the policy allows it, the CP makes a job for the assigned Worker.
3. The Worker reads the camera's configured settings. Set as published, the job
   ends `configuration_matches`: nothing is written or published, and the
   capture is not cut.
4. Set otherwise, it writes the managed fields that differ, reads them back,
   decodes the media, and publishes the same profile as a new specification
   revision. The Producer starts one new capture of it on the same Source, and
   the job is ACTIVE only with that capture applied, live and recorded, as an
   enrollment is.

`CameraEnrollmentPolicy.reconcile` allows it, on a network whose active policy
has it. Absent, as in every policy made before it, a drift is only reported and
the outcome is `report_only`. An empty `{}` takes the defaults:

| Field | Default | Bounds | |
| --- | --- | --- | --- |
| `max_attempts` | 4 | 1–10 | attempts in one episode of drift, and jobs that wrote one camera in 24 hours |
| `retry_seconds` | 900 | 60–86400 | the wait after the first attempt; four times as long after each one, a day at most |

An episode that has had its attempts, or one of them canceled by an operator, is
`exhausted` and gets no more. A new one
begins when the media has conformed again, or differs in another way
([media health](https://github.com/lesomnus/shale/blob/main/docs/producer-lifecycle.md#media-health)); one that comes back after
a repair's own publication is still the same episode. Reading is bounded across
episodes too, at four times `max_attempts` in 24 hours, so a room whose lights go
on and off is not a poll of the camera. Attempts are made when a Producer
reports, every five minutes, so a wait is that much longer at most.

A job puts back what the published specification was made with: the settings the
publishing job ended with, a fallback it took included, the same policy and
preset revisions and the same credential versions. It never activates a camera,
upgrades firmware or sets a clock, and an edited preset or policy changes
nothing it writes: that takes an [enrollment](#publishing-a-declarative-preset).
The encoder profile is the one being captured. A plan whose result is not the
approved profile, as when a field the preset leaves alone was changed, ends
`configuration_unmanaged` with no video setting written. (A preset's power-line
frequency and smart codec are read, and put back, before the video is planned.) The repaired media is held to the
tolerances of the Producer's own proof. Media that does not meet them
is not published: the job fails with the
code an enrollment has, `media_mismatch` with a warning
for each setting that differs, the write stands and the running capture goes on.
Fewer frames than the profile's are not that, there or here: a camera whose
settings were changed and whose room is dark as well has them put back and
published, with a `media_rate_reduced` warning. Its media still differs then, and
the episode's next look ends `configuration_matches`.
A repair never takes an alternative of the preset, not for a measured rate either.

The job is a CameraJob with `inputs.reconcile`, under a request key beginning
`reconcile/`, which callers may neither use nor imitate. Somebody's own job for
the binding ends it at once ([fencing](https://github.com/lesomnus/shale/blob/main/docs/camera-control-plane.md#durable-jobs-and-fencing)),
and it waits for nobody: an authentication failure, a changed TLS key,
unsupported settings or media that does not verify end it FAILED. Only an
execution that was cut off, or that waits for the capture it published, is tried
again, a minute later at most. It ends after 30 minutes in any case and is never
parked: the back-off and the count of
[failed executions](https://github.com/lesomnus/shale/blob/main/docs/camera-control-plane.md#failed-executions) are an
enrollment's, and do not add to the attempts here.

`shale camera-job cancel` stops a repair, and its episode gets no more of them;
a later episode may. Take `reconcile` out of the policy to have none at all. A
finished one is not resumed: wait for the next, or enroll the camera again.

`CameraBinding.media.reconcile` shows what was decided: the `code`, the job, the
settings read back, the attempts of the episode, when the next is due, whether it
is exhausted, and the attempts of the last 24 hours. The settings read back are
those the job found before it wrote any, however often it was executed. When the
media conforms again all of this but the last 24 hours' attempts is in
`CameraBinding.media.ended.reconcile`, with the episode it belongs to.

| Code | What it says |
| --- | --- |
| `report_only` | the active policy does not allow it |
| `scheduled` | a job is under way |
| `repaired` | the settings differed and were put back |
| `configuration_matches` | the camera is set as published; look at the scene or the camera |
| `configuration_unmanaged` | it is set otherwise in a field its preset does not manage |
| `job_active` | another job has the camera, a parked one included: resume or cancel it |
| `worker_unassigned` | no Worker is assigned |
| `configuration_unpinned` | the specification was published without a typed configuration: enroll the camera again |
| `unavailable` | its policy, preset or trust no longer allows the pinned job: enroll it again |
| `waiting` | nothing was tried in this episode yet: the policy's wait after the last attempt of an earlier one is not over, and `date_next` says when it is |
| `rate_limited` | the bounds of 24 hours were reached; `date_next` says when they allow one |
| `superseded`, `policy_withdrawn`, `timeout`, `canceled` | the job was ended before it was done; `canceled` by an operator |
| any other | the code the job failed with, as `credentials_required` or `media_mismatch` |

A mismatch with `configuration_matches` stays visible for as long as it lasts, and
is what an operator answers with light, a fixed shutter or a profile the camera
can keep at night. A camera that reconnects in the dark is applied, live and
recorded all the same. One whose media differs in anything else than fewer frames
is recorded, but its new capture is not acknowledged, and so not live, until the media
conforms ([applied](https://github.com/lesomnus/shale/blob/main/docs/producer-lifecycle.md#starting-applied-and-active)).

Upgrade the CP first, then the Workers, and then allow it in the policy. A Worker
says in its Poll that it runs these jobs and is shown none before.

## Enrolling a camera through an edge

An operator enrolls the cameras of an edge with the `shale` command alone. The
edge runs `shale serve edge` ([managed edge roles](managed-edge.md)) and has
joined; everything below runs on the operator's machine, signed in to the
tenant API. Identifiers are what each command prints as `id`; a camera
network, device, assignment, binding, policy and job are named by identifier,
and flags come before arguments.

**1. The edge's machines.** Compare the fingerprint each printed with the row
that waits, then adopt both. The producer is adopted for a set that has no
sources yet:

```sh
shale producer pending
shale camera-worker pending
shale set add @acme/lobby '{"site":"@acme/hq"}'
shale producer adopt PRODUCER_UUID '{"set":"@acme/lobby","alias":"lobby-producer"}'
shale camera-worker adopt WORKER_UUID '{"site":"@acme/hq","alias":"lobby-worker"}'
```

The set, the worker and the camera network below are of the same site, or all
three of none.

**2. The network.** Its CIDRs bound every address a camera may have:

```sh
shale camera-network configure --tenant @acme --site @acme/hq --alias lobby-lan \
  --cidr 192.168.250.0/24 --interface eth1 --multicast
```

With a network's identifier as its argument the command changes that network,
and leaves alone what no flag names.

**3. The camera.** The key names the physical camera for good (a serial, a MAC,
an asset tag), so an IP address is refused:

```sh
shale camera-device claim --key 3C6A9D000001 --name "Front door" \
  --endpoint http://192.168.250.42:2020/onvif/device_service NETWORK_UUID
```

A key already claimed answers the camera it names, unchanged. An operator who
has to move one to another address does it with `camera-device observe`, which
takes the whole endpoint list and the row's current `dateUpdated`:

```sh
shale camera-device observe DEVICE_UUID \
  '{"expectedVersion":"2026-11-09T12:00:00Z","endpoints":[{"uri":"http://192.168.250.43:2020/onvif/device_service"}]}'
```

**4. The credential**, for a camera that already has an account. A
factory-reset camera needs none: its policy allows activation, and the control
plane makes the first password itself. The account is read from a file only its
owner may read, or from stdin with `-`, and never from a flag's value:

```sh
(umask 077; $EDITOR front-door.json)   # {"username":"admin","password":"..."}
shale camera-credential import --purpose management --access administrator \
  --key front-door-1 --material-file front-door.json DEVICE_UUID > front-door-ref.json
shale camera-credential verify --material-file front-door.json front-door-ref.json
```

`import` prints a reference and no secret. `verify` says `match`, or fails: it
asks the control plane for the stored account and compares, printing neither.
That is a recovery, so it is an operator's and it is audited
([who may recover](camera-credentials.md#prepare-import-and-recover)). A changed
account is imported under a new `--key` with
`--expected-current front-door-ref.json`. No separate `streaming` import is
needed where one account does both: the job shares it.

**5. The assignment**, which gives the producer's set the network's cameras and
names the worker that runs their jobs:

```sh
shale camera-assignment assign --network NETWORK_UUID --producer @acme/lobby-producer \
  --worker @acme/lobby-worker --slot lobby
```

This makes the set camera-managed for good. A set that has sources no camera is
bound to is refused, naming them, unless `--acknowledge-unmanaged-sources` is
given ([a managed set stays managed](https://github.com/lesomnus/shale/blob/main/docs/camera-control-plane.md#a-managed-set-stays-managed)).

**6. The binding**, of the camera to a source of that set:

```sh
shale camera-binding bind --key lobby/front-door --alias front-door --name "Front door" \
  ASSIGNMENT_UUID DEVICE_UUID
```

`--source` goes on with a source the set already has, and its recordings.

**7. The preset and the policy.** The preset is a file
([publishing](#publishing-a-declarative-preset)); the policy names it and the
network:

```sh
shale camera-preset publish --file camera-presets.yaml
shale camera-policy create -o json - < camera-policy.json
shale camera-network get -o json NETWORK_UUID '{"select":{"all":true}}'   # its dateUpdated
shale camera-policy activate POLICY_UUID '{"expectedNetworkVersion":"<dateUpdated>"}'
```

```json
{"network": {"id": "NETWORK_UUID"}, "preset": {"id": "PRESET_UUID"},
 "policyKey": "lobby", "revision": "1", "name": "Lobby",
 "enrollment": {"maxDevices": 4}}
```

This one enrolls nothing by itself (`automatic` is off) and activates no factory
camera. `allowActivation`, `bootstrap` and `deviceTlsIdentities` are the
reviewed additions for cameras that need them.

**8. Enroll.** This is the first step that writes to the camera. The same
`requestKey` answers the same job; another try is another key:

```sh
shale camera-policy enroll '{"binding":{"id":"BINDING_UUID"},"policy":{"id":"POLICY_UUID"},"requestKey":"front-door-1"}'
```

**9. Status.** The job's `stage` ends at `ACTIVE` once the camera's video is
live and recorded, and `observed` says what it waits for before that:

```sh
shale camera-job get JOB_UUID '{"select":{"all":true}}'
shale camera-job watch JOB_UUID
shale camera-assignment snapshot ASSIGNMENT_UUID   # what the producer is told to record
```

Later, `shale camera-binding set-collect BINDING_UUID off` stops recording that
camera and cancels its unfinished jobs, and `on` records it again;
`shale camera-assignment handover ASSIGNMENT_UUID PRODUCER_UUID` replaces the
edge's producer by a pending one, after which
`shale camera-assignment assign --worker WORKER ASSIGNMENT_UUID` names the
worker again.

## Publishing a declarative preset

Keep model defaults in the strict portable `camera/preset` YAML or JSON format
shown in [the provisioner guide](camera-provisioner.md). The same declaration
can now be published to CP without running a standalone provisioner or putting
policy files on a managed Pi:

```sh
shale --config operator.yaml camera-preset publish --file camera-presets.yaml --dry-run
shale --config operator.yaml camera-preset publish --file camera-presets.yaml --name "Office cameras"
```

`--dry-run` validates and prints the typed `CameraPreset.Create` request locally.
It does not connect, read the CLI session, or load CP authentication/TLS files.
The normal command uses the same tenant connector, configured CP trust and
operator authentication as other CLI operations. JSON output prints UUIDs in the
usual CLI form; `-o protojson` selects protobuf's exact JSON representation.

The document `id` becomes `preset_key` and its source `revision` becomes the
immutable CP revision. The portable provider's internal fingerprint suffix is
not appended to that revision. An equivalent rule ordering produces the same
request; absent fallback inheritance and explicit `fallbacks: []` remain
different. Publishing unchanged content at the same revision reuses the stored
revision. Changed content must use a new revision and otherwise receives a
conflict from CP.

Every rule must name the same canonical tenant UUID. `--tenant UUID` explicitly
checks that target; otherwise it is inferred only from that one consistent
tenant in the document. `--site UUID` publishes a site-specific row and requires
every rule to name that exact site. With no `--site`, the row is a tenant
template and may retain site-specific rule selectors. Scope flags do not rewrite
rules or confer access. Dry-run checks format and target consistency; the normal
CP API still authorizes all referenced inventory and the caller's current scope.

This command publishes only a preset revision. It does not create or replace a
network policy, enable automatic enrollment, approve device trust, rotate
credentials, or reapply an existing camera. The following normal RPC commands
are available for those separate, explicit policy operations:

```sh
shale --config operator.yaml camera-policy create -o json - < camera-policy.json
shale --config operator.yaml camera-network get -o json NETWORK_UUID '{"select":{"all":true}}'
shale --config operator.yaml camera-policy activate -o json POLICY_UUID '{"expectedNetworkVersion":"2026-11-09T12:00:00Z"}'
shale --config operator.yaml camera-policy enroll -o json - < enrollment-intent.json
shale --config operator.yaml camera-policy approve-tls -o json JOB_UUID '{"spkiSha256":"sha256:<key>","expectedNetworkVersion":"2026-11-09T12:00:00Z"}'
```

Flags come before the arguments; the command line refuses one after them.

Replace the example IDs and timestamp with the intended network/policy and the
network's exact current `dateUpdated`. The create request names the network,
published preset, policy key/revision, and the reviewed enrollment declaration.
Keep existing grants, bootstrap choice and device trust approvals unless their
changes are explicitly intended. Activation CAS changes only the network's
active pointer. An enrollment intent separately names `binding`, `policy` and a
new stable `requestKey`; it preserves the logical Source and does not silently
rewrite an existing job's snapshot.

`camera-preset create` also accepts the typed JSON request directly. These RPC
commands use inline JSON or a literal `-` for stdin; they do not interpret
`@file` or a filename as request input. A file publication is one operator
operation, not a continuously running controller. Do not add `preset_file` to
the managed edge's `shale.yaml`: that older setting belongs only to the
standalone provisioner. Device initialization settings such as 60Hz still need
an independently qualified adapter for the camera's actual firmware.

A rule's `firmware` requirement ([provisioner guide](camera-provisioner.md#firmware-requirement))
is published the same way. It takes effect only in enrollment jobs created from a
policy naming that preset; publishing it upgrades nothing by itself, and it never
upgrades a device that is not on one of the listed `from` builds.

The same preset publisher accepts `initialization.smart_codec: "off"` or
`"on"`. Omission preserves the current mode; this field does not implicitly
change power-line frequency, bitrate, FPS or GOP. List
`initialization.smart_codec` in `required` when preserving the current mode is
not an acceptable fallback. Use a newly published immutable preset and a new
enrollment intent to change an existing job's settings. CP checkpoints bind the
explicit mode to a bounded native before snapshot and reject unsolicited or
modified snapshots. The selected mode is read back before video configuration
and checked again afterward; an applied mode does not by itself prove a GOP.

`initialization.time_sync` is published the same way; see
[camera time sync](#camera-time-sync).

## Camera time sync

A camera LAN usually reaches no time server but its edge, and a camera with a
static address never learns one from DHCP. A preset can point such cameras at
the edge's own NTP service ([time for the camera LAN](../deploy/edge/README.md#time-for-the-camera-lan))
and set their time zone:

```yaml
settings:
  initialization:
    time_sync: {ntp: edge, timezone: "GMT-9"} # UTC+9, spelled as the C420 keeps it
```

`ntp` is `edge` or an IPv4 literal, and nothing else. `edge` is the Worker's
own address on the camera network: the source address it reaches that camera
from ([camera time sync](camera-worker.md#camera-time-sync)). A literal is
written as given. A hostname, an IPv6 address, a port, a zone, a non-canonical
spelling (`192.0.2.01`) and the unspecified, broadcast and multicast addresses
are refused when the preset is published. Whichever form, the server written
must lie inside the camera network's CIDRs, so a preset cannot point cameras
at an arbitrary server:

- `CameraPolicy.Create` refuses a policy whose preset names a literal outside
  its network's CIDRs, in any rule or alternative that can apply on that
  network (no `scope.network_id`, or that network's).
- The Worker resolves the setting for each camera at plan and again at apply
  time, and writes nothing to a camera when the result is outside its
  network's CIDRs. `edge` resolves only there.
- Every checkpoint that journals a time-sync plan names the resolved server,
  and the CP refuses one outside the job's network CIDRs, or a literal written
  as anything but itself.

`timezone` is a POSIX TZ string as ONVIF's `TimeZone/TZ` carries it, at most
64 bytes: `std offset [dst [offset] [,start[/time],end[/time]]]`, such as
`KST-9`, `UTC0`, `CST6CDT,M3.2.0,M11.1.0` or `<+0330>-3:30`. An Olson name
such as `Asia/Seoul` is refused. Both fields are set, or neither: an absent
or empty `time_sync` leaves the camera's clock as it is, which is the default
and what every existing preset does.

The setting travels like `smart_codec`: in rules and alternatives, in
`CameraJobInputs.configuration` for a direct job, in the resolved snapshot a
job pins and in its typed checkpoint. A more specific rule replaces the whole
setting; `preserve: [initialization.time_sync]` in an alternative leaves the
clock alone, and `required` may list it. It is not a media prerequisite: the
job applies it on its own after the video settings read back
([provisioner](camera-provisioner.md#time-sync)), through ONVIF `SetNTP` and
`SetSystemDateAndTime`, never through a vendor web UI.

The device's answer never fails the enrollment. Each of these leaves the job
`ACTIVE` with a durable warning on `initialization.time_sync`:

| Code | When |
| --- | --- |
| `unsupported` | The adapter is not qualified for the camera's model and firmware, or the camera declined a time operation (an ONVIF fault such as `ActionNotSupported`) or does not keep what it took. `applied` is `unchanged` when nothing was written, or what the camera reports now. |
| `time_sync_refused` | The server resolved outside the camera network. Nothing was written. |
| `time_sync_unconverged` | The settings read back, but the camera's clock was not within two seconds of the Worker's after 90 seconds. `applied` names the server, the zone and the last offset. |

A clock that converges later is seen in `CameraDevice.clock`, which the Worker
reads every five minutes ([camera clocks](camera-worker.md#camera-clocks)).
Authentication, transport and lease failures fail the step as anywhere else.

Only the TP-Link EasyCam C420 HW1.0 on firmware 1.2.2 Build260624 is
qualified ([TP-Link compatibility, "Time sync"](https://github.com/lesomnus/shale/blob/main/camera/vendors/tplink/PROTOCOL.md#time-sync),
which this package does not install). It keeps only a zone named `GMT` or
`UTC`: it answers `KST-9` with success and drops it, so the job ends with an
`unsupported` warning after NTP has already set the clock. Write UTC+9 as
`GMT-9`; POSIX offsets are west-positive, so `GMT+09:00` is UTC−9. The
generic ONVIF path has no device initializer, so any other camera receives an
`unsupported` warning and no write. The standalone provisioner has no camera
network to resolve against and reports time sync as unsupported too.

A Worker older than this field cannot apply it and cannot claim it applied:
it decodes the pinned snapshot without the field, and the CP refuses the
first checkpoint carrying that snapshot (`preset_resolved`), before any
initialization or video write. Such a job makes no progress until its Worker
is upgraded. A Worker that knows the field, given a preset without it, writes
and journals nothing new.
