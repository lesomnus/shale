# Running the camera provisioner

The public `camera` and `provision` packages can be embedded in another Go
application. `shale camera` uses the same workflow locally or submits a durable
job to the standalone Payday HTTP host. A LAN worker is the same host with only
local assignments. Recording remains camera → Producer → relay/storage while
the provisioner is stopped.

This first version targets an **existing adopted Producer**. Applying a capture
manifest gracefully restarts that Producer, affecting all its feeds. Plans do
not change the camera; applying requires an explicit request and the request's
`allow_producer_restart` policy. Factory reset, cross-Set moves, idle Producers,
hot reload and a camera-management UI are outside this release. Firmware is
upgraded only when a preset requires it (see [Firmware requirement](#firmware-requirement)).
Preset adjustments are available through durable status responses and the CLI's
human-readable `camera status --summary` output.

## Local installation

Build `go build -o shale ./cmd/shale` with the repository's Go version. Install
`ffmpeg` and `ffprobe` on the worker. The service account needs network access to
the cameras, the CP and the assigned relay, read access to its configured secret
store, and permission to replace the Producer configuration and gracefully
restart its service. Configure those paths/commands as administrator-owned
configuration; jobs cannot supply them.

Keep host configuration and bearer/CP token files private (`0600`) and state and
credential directories private (`0700`). Use separate randomly generated service
tokens of at least 32 bytes, for example `openssl rand -hex 32 > operator.token`
with a private umask. Tokens and credential material are not command-line flags.
Remote worker/API connections require verified HTTPS; explicit loopback HTTP is
available for development. Use camera IP literals in configured CIDRs: the host
rejects DNS names and out-of-scope control/RTSP endpoints before resolving secrets.

Example `provisioner.yaml` (replace the example IDs with the existing assignment):

```yaml
state_dir: /var/lib/shale/provisioner
listen: 127.0.0.1:7415
allow_loopback_http: true
preset_file: /etc/shale/camera-presets.yaml
networks:
  - id: floor4
    cidrs: [10.1.2.0/24]
    interface: eth0
    multicast: true
providers:
  - name: cameras
    directory: /var/lib/shale/camera-secrets
targets:
  - scope: &assignment
      tenant_id: 00000000-0000-0000-0000-000000000001
      set_id: 00000000-0000-0000-0000-000000000002
      producer_id: 00000000-0000-0000-0000-000000000003
      network_id: floor4
    provider: cameras
    config_path: /etc/shale/producer.yaml
    restart: [systemctl, restart, shale@producer.service]
    cp:
      url: https://shale.example:7400
      ca_file: /etc/shale/ca.pem
      session_file: /etc/shale/provisioner-cp.session
clients:
  - token_file: /etc/shale/provisioner-operator.token
    scopes: [*assignment]
    networks: [floor4]
```

The CP identity must be authorized to inspect the assigned Producer/Set, the
**whole tenant alias namespace**, live readiness and committed recording. It
does not impersonate the Producer. The Producer creates/reuses its Source
through its normal adopted identity. Partial or forbidden alias enumeration is
an error, not evidence that an alias is free.

Sign the provisioner identity in to the **tenant** API with `shale --addr
https://shale.example:7400 login @tenant/provisioner`. The CLI stores the complete
`__Host-shale_tenant=…` cookie pair in its private user configuration directory
(`$XDG_CONFIG_HOME/shale/session-https___shale.example_7400`, or
`~/.config/shale/session-https___shale.example_7400`). Securely copy that file to
the example `session_file`, owned by the provisioner service account with mode
`0600`, or point `session_file` directly to the CLI's saved file. Keep the complete
pair, including its name, with at most one final newline. A development CP uses
`shale_tenant` instead. A cluster session, bare cookie value, bearer token, cookie
jar, or `Set-Cookie` header is not a tenant session file.

The provisioner rereads the file for each CP call, so a renewed login at the same
path takes effect without restarting it. The CP verifies the sealed session,
expiry and the person's current standing; an invalid or expired session cannot
complete provisioning. Sign in again when it expires (currently 24 hours) and
resume the existing job. This session is a provisioner control credential; it is
separate from camera passwords and the standalone host/worker bearer tokens.

Choose exactly one CP authentication method: `session_file`, `token_file` for an
endpoint that explicitly supports that bearer credential, or the matching
`cert_file`/`key_file` pair for an appropriately authorized mTLS identity. Current
Shale person sign-in uses the session file; putting its contents in `token_file`
does not authenticate it. Combining methods is refused. Worker HTTP connections
accept their configured bearer token and reject `session_file`. Plain HTTP is
available only with `allow_loopback_http: true` and a loopback CP URL.

The assigned Producer must also be able to resolve the exact streaming versions
written into the manifest. Its normal Shale configuration needs:

```yaml
producer:
  credentials:
    provider: cameras
    directory: /var/lib/shale/camera-secrets
  # Preserve the existing Producer identity, CP settings and sources.
```

Sharing the worker's private credential directory locally is the simplest path.
For a separate runtime store, preload the same immutable references/versions.
Configuring the provisioner's provider alone does not configure the Producer.
The deployer checks that its generated streaming reference can be resolved by
the configured Producer resolver before replacing the manifest.

The existing manifest must also contain a nonempty `producer.sources` sequence.
For an isolated lab, start and adopt a Producer with an explicit synthetic source
entry, such as `input: demo:testsrc2`. The `producer.demo` count alone creates
runtime sources without populating that editable manifest sequence.

Start the host with:

```sh
shale camera serve --host-config /etc/shale/provisioner.yaml
```

For a remote listener, replace the loopback address and supply `cert_file` and
`key_file`; keep `allow_loopback_http: false`. `network.ca_file` can add a camera
CA. `cp.ca_file` also trusts the CP-assigned relay during bounded live checking.

## Device presets and permitted alternatives

`preset_file` is optional administrator-owned YAML or JSON. It is loaded when
the local host/worker is built. Remote targets use the worker's preset provider;
the controller does not supply arbitrary rules in a job. Existing requests keep
using their explicit `desired` values. Opt into matching presets with
`"use_preset": true` and omit `desired` from that request. Mixing both is refused.

For example, `/etc/shale/camera-presets.yaml` can contain:

```yaml
id: office-cameras
revision: "3"
rules:
  - id: office-default
    scope:
      tenant_id: 00000000-0000-0000-0000-000000000001
    settings:
      video:
        profile_token: profile_1
        codec: h264
        width: 1920
        height: 1080
        fps: 30
        bitrate: 4096000
    required: [video.codec]
    fallbacks:
      - video: {fps: 25}
  - id: c420-frequency
    scope:
      tenant_id: 00000000-0000-0000-0000-000000000001
    match:
      manufacturer: TP-Link
      model: EasyCam C420
      hardware: "1.0"
      firmware: 1.2.2 Build 260624 Rel.39352n
    settings:
      initialization:
        power_line_frequency: 60
        smart_codec: "off"
    required: [initialization.smart_codec]
    fallbacks:
      - preserve: [initialization.power_line_frequency]
        video: {fps: 25}
  - id: c320-video
    scope:
      tenant_id: 00000000-0000-0000-0000-000000000001
    match:
      manufacturer: TP-Link
      model: EasyCam C320
      hardware: "1.0"
      firmware: 1.2.0 Build 251020 Rel.55235n
    settings:
      initialization:
        power_line_frequency: 60
        smart_codec: "off"
    required: [initialization.smart_codec]
    fallbacks:
      - preserve: [initialization.power_line_frequency]
        video: {fps: 25}
```

The C320 rule names no `time_sync` or `firmware`: that camera is
[qualified for neither](#first-time-tp-link-activation).

Scope selectors require a tenant; optional site, Set, Producer and network fields
narrow a rule further. Device matching supports inventory `device_id`,
`manufacturer`, `model`, `hardware`, `firmware`, `serial` and Ethernet `mac`.
Strings match exactly; colon, hyphen and dotted MAC forms are normalized. A MAC
rule must also specify `scope.network_id`. Missing evidence does not match a
selector. Matching never grants access to a scope or creates an inventory claim.

Rules merge from defaults through manufacturer, model/hardware/firmware,
serial/MAC and finally inventory device overrides. Within a level, more scope
and identity selectors are more specific. Conflicting equally specific rules
are an error. Nonzero settings override inherited values; unspecified settings
are preserved. A rule's `fallbacks` replaces inherited alternatives when present;
`fallbacks: []` removes them. Required field names accumulate across rules.

The requested settings are tried first, followed by each listed fallback patch
in order. Unspecified fallback fields retain the requested value. A fallback's
`preserve` list explicitly leaves those fields at the camera's current values
instead; it cannot name a required field. `preserve` is valid only on fallback
patches, not on the primary requested settings. In the example, 25 fps is allowed
while H.264 remains required. The C420 rule explicitly allows the adapter to set
60 Hz before capabilities are read again and 30 fps is planned. If that request
is unsupported, its listed alternative preserves the current frequency and asks
for 25 fps. Preserving a field does not restore its factory default or undo an
earlier successful change.
A preset never causes factory reset, guesses credentials or changes an unknown
firmware's compatibility classification. Camera passwords remain in the separate
`AuthProvider` store.

`initialization.smart_codec` accepts `"off"` or `"on"`. Omit it, or use an empty
string, to preserve the current mode. It merges independently of
`power_line_frequency`, so a smart-codec-only rule does not change the frequency.
An optional fallback can use `preserve: [initialization.smart_codec]`; this is
refused when that field is required. A selected fallback records the requested
and effective mode in the structured warning. Hardware and firmware support is
adapter-specific; an unsupported explicit mode is not silently ignored.

On the qualified EasyCam builds this setting, not `video.gop`, decides how often a key
frame comes. With it `"off"` that was every two seconds' worth of frames at the
configured rate, as measured: about 30 frames at 15 fps, 40 at 20 and 60 at 30.
With it `"on"`, as the cameras come, it was up to 360 frames, 12 s, at 30 fps. The
cameras accept and read back another
`gop` without following it. A camera that lowers its own frame rate in the dark
spaces the same number of frames further apart
([measurements](https://github.com/lesomnus/shale/blob/main/camera/vendors/tplink/PROTOCOL.md#key-frames-and-smart-codec-2026-12-25)).

### Time sync

`initialization.time_sync` points a camera at an NTP server and sets its time
zone:

```yaml
  - id: c420-time
    scope:
      tenant_id: 00000000-0000-0000-0000-000000000001
    match: {manufacturer: TP-Link, model: EasyCam C420, hardware: "1.0"}
    settings:
      initialization:
        time_sync: {ntp: edge, timezone: "GMT-9"}
```

`ntp` is `edge`, the Worker's own address on the camera network, or an IPv4
literal; a hostname is refused. `timezone` is a POSIX TZ string; the C420
keeps only one named `GMT` or `UTC`, so UTC+9 is `GMT-9`. Both are set,
or neither, and omitting `time_sync` leaves the clock alone. The
[camera policy](camera-policy.md#camera-time-sync) states the validation and
the camera network bound.

Time sync is not a media prerequisite and never fails an enrollment. After the
selected candidate's video settings read back, the run plans the time sync
read-only, journals the plan with the resolved server before any write,
writes only what differs, reads it back, and waits up to 90 seconds for the
camera's clock to come within two seconds. A camera or firmware that cannot
take it, a server outside the camera network, and a clock that does not
converge each leave the run `active` with a warning (`unsupported`,
`time_sync_refused`, `time_sync_unconverged`); `run.time_sync` keeps the plan
and `settled` once that outcome is recorded, and a resumed run does not
repeat it. Time sync needs the managed camera worker, which knows the camera
network; the standalone provisioner reports it as unsupported.

### Firmware requirement

A rule can require a firmware build before any setting is applied:

```yaml
  - id: c420-firmware
    scope:
      tenant_id: 00000000-0000-0000-0000-000000000001
    match: {manufacturer: TP-Link, model: EasyCam C420, hardware: "1.0"}
    firmware:
      from: ["1.2.0 Build 251020 Rel.55235n"]
      to: 1.2.2 Build 260624 Rel.39352n
      image:
        url: "https://static.tp-link.com/upload/firmware/2026/202607/20260728/Easycam%20C420(UN)%201.0_1.2.2%20Build%20260624.zip"
        sha256: 9460f6c63c06573dbb302ec4b4ee482991caaff817718b919109821591ea669a
```

Only a device that reports exactly one of the `from` builds is upgraded. A device
on `to`, on a newer build or on any build the rule does not list is left as it is;
build strings are compared exactly because vendor versions are not ordered.
`image.sha256` is the digest of the file written to the camera. The URL must be
HTTPS and may name that file or a zip archive that contains it, as TP-Link
publishes it. The worker downloads it, so it needs outbound HTTPS; the camera
LAN does not. The most specific matching rule's `firmware` replaces inherited
ones as a whole. It is not part of fallbacks or `required`.

The enrollment job upgrades before it resolves and pins the preset:

1. It inspects the device and resolves the preset without pinning it. If the
   rule applies, it downloads the image and checks its digest.
2. It checkpoints `firmware_upgrade_started`, naming the source build, target
   build and image digest. The control plane accepts that checkpoint only when
   the job's own preset, resolved for the inspected device, requires exactly
   that transition. Nothing has been written to the device yet.
3. It uploads the image the way the camera's Local Update does, then waits up
   to six minutes for the device to answer with the target build. The camera
   reboots on its own; recording from it stops meanwhile.
4. It inspects the device again, checkpoints `firmware_upgraded`, then resolves
   and pins the preset for the new build, so rules matching that build apply.

A retried job never uploads twice: after `firmware_upgrade_started` it only
waits for the target build. If the device answers on another build, the job
fails with `firmware_not_applied`; an image that cannot be fetched or does not
match fails with `firmware_image_unavailable`. Firmware upgrades need the managed
camera worker; the standalone provisioner reports such a device as unsupported.

On the C420 the upgrade replaces the web interface's TLS key. How Shale accepts
that one key is in [camera TLS identity](camera-tls-identity.md#after-a-firmware-upgrade).

An explicit smart-codec edit journals a closed, eight-field native main-profile
snapshot before writing. The adapter changes only the requested mode. If a
retry still needs that write, every other native field must match the saved
precondition. If the mode is already correct, the retry performs no main-profile
write and retains the original snapshot. This prevents an uncertain response
from turning into a write based on a new baseline. Frequency-only jobs retain
their earlier checkpoint format.

Applying persists the selected preset reference/revision, matched rules and
complete settings snapshot. Retrying the same job uses that snapshot even if
the file has changed. Use a new job ID to apply changed policy and bump the human
revision to label the change. A file provider's returned revision also includes
content and resolved-snapshot digests, so editing a file without bumping its
human revision still produces a different reference. A
fallback records the requested and effective settings separately and still has
to pass read-back and actual media qualification before enrollment becomes
`active`. Unsupported settings may select a listed alternative, and so may media
above its settings: when the camera reads back a frame rate, bitrate or keyframe
interval but its media measures a higher rate, more than the bitrate ceiling or a
longer interval, the next alternative in order is selected, applied and measured.
A frame rate *below* the one read back never does
([below](#a-camera-that-delivers-less)).
Authentication, identity, authorization or transport failures do not silently
select another profile, alone or together with a mismatch, and neither does
media of another codec or resolution than the camera read back. After a
publication was prepared the selection is final. An uncertain write is
re-inspected on resume.

#### A camera that delivers less

A camera lengthens its exposure in the dark and then delivers fewer frames than it
is set to, whatever that is: an EasyCam C320 set to 30 fps, and reading back 30,
gave 19.94, and the same set to 25. That is what the scene allows now. It does not
say that the camera lacks the rate it accepted, and an alternative that passes in
the dark says no more, but it would stay set in daylight.

So a frame rate below the setting is no mismatch. When the camera has read back
the settings asked for and everything else of the media is as it should be, the
run keeps them, publishes them and ends `active`, with a `media_rate_reduced`
warning: the rate set as `requested` and the rate measured as `applied`. It is
given from 5% below, or half a frame per second where that is more. There is no
lower limit but that of a complete check: a gap of two seconds in the video is
`media_incomplete`. The capture is applied, live and recorded at what the camera
delivers, and its
[media health](https://github.com/lesomnus/shale/blob/main/docs/producer-lifecycle.md#media-health)
goes on saying so until the camera is back at its rate, with nothing to do.

A camera that accepts and reads back a rate it can never deliver looks the same,
and stays published at that rate with its health at `mismatch` in daylight too.
Ask for a lower rate in its preset. A rate the camera *refuses* is an unsupported
setting, and does select the alternative.

Upgrade the CP before the edges. An older CP refuses the report of a camera that
delivers less, and does not acknowledge its capture.

What a measurement can fail a run with is what no dark scene does by itself, or
what must not be exceeded whatever the reason:

| Measured | Outcome |
| --- | --- |
| frame rate below the setting | published as set, `media_rate_reduced` |
| frame rate more than 15% above the setting | the next alternative; `media_mismatch` after the last |
| bitrate more than 30% above the ceiling | the next alternative; `media_mismatch` after the last |
| more frames between key frames than an explicit `gop`, by over two | the next alternative; `media_mismatch` after the last |
| another codec or resolution | `media_mismatch`, no alternative |
| no complete or decodable video | `media_incomplete` or `media_undecodable`, no alternative |

A media check that fails ends with one of these codes:

| Code | Meaning |
| --- | --- |
| `media_mismatch` | the media was measured and is not what was asked, by the last alternative too |
| `media_incomplete` | the check ended before it saw enough of the stream |
| `media_undecodable` | the stream could not be decoded independently |

A `media_mismatch` run also carries one warning of that code for each setting
that differs, with the expected value as `requested` and the measured value as
`applied`; the next check replaces them.

`GET /v1/runs` and `GET /v1/runs/{id}` include `run.preset`, `run.effective`,
`run.initialized` and `run.warnings`. Successful fallback remains `active` with
warnings instead of becoming an error. Each warning contains a stable code,
field, requested value, applied value and reason. To inspect it as text:

```sh
shale camera status --server https://provisioner.example --token-file /etc/shale/provisioner-operator.token --id front-door-v3 --summary
```

Omit `--id` to summarize all visible jobs. Without `--summary`, status preserves
the default JSON response for automation. The status surface is the provisioner,
not the storage disk-management page in the Shale console.

Embedded applications can inject `camera.DevicePresetProvider` directly into
`provision.Engine.Presets`. Within Shale, the CLI host builder also offers
`provisionhost.BuildWithOptions(config, provisionhost.BuildOptions{Presets: p})`
to replace file storage; do not set `preset_file` at the same time. The provider
resolves policy, while the adapter plans/applies device operations and the
engine owns durable retries and qualification.

## Claim, prepare credentials, plan and apply

Discovery never allocates a physical identity or a Source. Inspect its candidates,
explicitly assign a physical `device.id` and a stable logical `binding_id`, then
keep those values across address changes/retries. Do not turn an IP/name/serial
hash into a universal identity. Conflicting authenticated hardware/serial
evidence requires an explicit replacement workflow.

The request below contains no passwords. `id` is a stable job key using letters,
digits, `_` or `-`; a new desired revision uses a new job ID and the same binding.

```json
{
  "id": "front-door-v1",
  "binding_id": "front-door",
  "scope": {
    "tenant_id": "00000000-0000-0000-0000-000000000001",
    "set_id": "00000000-0000-0000-0000-000000000002",
    "producer_id": "00000000-0000-0000-0000-000000000003",
    "network_id": "floor4"
  },
  "device": {
    "id": "camera-inventory-001",
    "endpoints": [{"url": "http://10.1.2.43:2020/onvif/device_service", "network_scope": "floor4"}]
  },
  "desired": {"profile_token": "main", "codec": "h264", "width": 1280, "height": 720, "fps": 30, "revision": "1"},
  "provider": "cameras",
  "allow_activation": false,
  "allow_producer_restart": true
}
```

Use actual profile tokens/capabilities from the camera. Unsupported settings do
not silently downgrade quality. Prepare management and streaming credentials
from private JSON files with `username`/`password` fields or `--material-file -`
for stdin. Use a streaming account with the permissions the camera requires;
the provisioner does not silently create users or enable extra services.

```sh
shale camera credential --host-config /etc/shale/provisioner.yaml --request request.json --purpose management --intent front-door-management-v1 --material-file /run/private/management.json > management-ref.json
shale camera credential --host-config /etc/shale/provisioner.yaml --request request.json --purpose streaming --intent front-door-streaming-v1 --material-file /run/private/streaming.json > streaming-ref.json
```

Copy only the resulting references into `management_ref` and `streaming_ref` in
the request. The command prints references only. Reusing an intent with different
secret material is refused; use a new explicit version/intent for future
rotation. Releasing a lease never deletes a password already installed on a
camera. Remove temporary material files when no longer needed using the secret
store's normal operational policy; do not commit them or include them in jobs.

Run directly without an HTTP listener, which needs no `clients` in the host
configuration; `camera serve` and `camera worker` do:

```sh
shale camera discover --host-config /etc/shale/provisioner.yaml --network floor4
shale camera plan --host-config /etc/shale/provisioner.yaml --request request.json
shale camera apply --host-config /etc/shale/provisioner.yaml --request request.json
```

Or submit to the service with `--server https://provisioner.example --token-file
/etc/shale/provisioner-operator.token` and optional `--ca-file`. For an explicit
loopback development server, add `--allow-loopback-http`:

```sh
shale camera plan --server https://provisioner.example --token-file /etc/shale/provisioner-operator.token --request request.json --wait
shale camera status --server https://provisioner.example --token-file /etc/shale/provisioner-operator.token --id front-door-v1
shale camera resume --server https://provisioner.example --token-file /etc/shale/provisioner-operator.token --id front-door-v1 --apply --wait
```

Submitting an identical job is idempotent. Approve a previously submitted plan
using `resume --apply`; resubmitting the same job ID with a different mode/request
is a conflict. To submit a fresh apply job directly, use `camera apply`.
Replaying a completed job returns its saved result; it does not reapply old
settings over a newer revision. Use a new job ID for an explicit reconciliation
or current health qualification.

`Active` requires read-back, independent bounded RTSP decoding, successful
deployment, normal Source registration, live video and a new complete committed
recording. A row in the CP alone does not complete enrollment.

## First-time TP-Link activation

The pinned adapter uses the verified first-password protocol and delegates normal
media operations to ONVIF. These exact builds have a compatibility profile, all
hardware 1.0:

| Camera and firmware | `compatibility_profile` | Beyond activation |
| --- | --- | --- |
| EasyCam C420, `1.2.2 Build260624` | `easycam-c420-hw1-1.2.2-260624` | frequency, smart codec, time sync, firmware upgrade |
| EasyCam C420, `1.2.0 Build251020` | `easycam-c420-hw1-1.2.0-251020` | frequency, firmware upgrade |
| EasyCam C420, either of the two | `easycam-c420-hw1-known-v1` | as the build it turns out to have |
| EasyCam C320, `1.2.0 Build251020` | `easycam-c320-hw1-1.2.0-251020` | frequency, smart codec |

A pin covers its own model alone. Time sync and firmware upgrades also need the
managed camera worker, and [automatic first trust](camera-first-enrollment-trust.md)
takes the C420 profiles only. Add to the corresponding target:

```yaml
vendor:
  name: tplink
  web_endpoint: https://10.1.2.43
  compatibility_profile: easycam-c420-hw1-1.2.2-260624
```

Trust the camera's certificate through the network's `ca_file`. The compatibility
override only applies to that camera address; other cameras on the Producer use
the standard driver. Unknown activation mechanisms require manual activation.
For a genuinely fresh supported test device, prepare `--purpose initial_admin`
using the intended new password, add its reference as `initial_ref`, and set
`allow_activation: true`. Omitting `--intent` uses the engine's stable activation
intent. The credential is stored durably **before** any device write. Prepare a
separate streaming-purpose reference to the account used for actual RTSP.

Already initialized cameras skip activation. Reads do not call the web login
helper that changes the device clock. Only a preset's [`time_sync`](#time-sync)
sets a camera's clock, through ONVIF, and the outbound Worker observes it
([camera clocks](camera-worker.md#camera-clocks)).
The C420 Media1 H.264 claim remains
unverified until Media2/read-back and the actual stream agree. Do not reset an
installed camera to create an activation test fixture.

## LAN workers

Run `shale camera worker --host-config worker.yaml` on a machine with camera-LAN
access and the assigned Producer's local configuration/secret store. It needs
verified HTTPS and a separate worker token. Configure a worker client entry with
the exact authorized scopes/networks and `worker: true`.

On the controller, replace that target's local paths/CP/restart settings with:

```yaml
worker:
  url: https://floor4-worker.example:7415
  ca_file: /etc/shale/workers-ca.pem
  token_file: /etc/shale/floor4-worker.token
```

Set the same `worker` connection under the controller's `networks` entry to route
discovery to the LAN worker. The worker uses its own configured interface/seeds,
authorization policy and local FileProvider. Callback objects, leases and secret
material are never serialized to it. A controller cannot assume multicast
crosses VLANs. Ordinary media never passes through the controller.

One controller owns a durable queue, and all its local targets share physical
identity reservations/locks. A worker also keeps durable runs and device locks.
Reconnect/restart replays the same request; there is no expiring camera-firmware
fencing token. Worker replacement must retain its state and stop the old worker
before another writer is assigned. Independent controllers/worker replicas with
unshared stores are not an automatic failover or a distributed lock service.

## API and recovery

All `/v1/` calls use `Authorization: Bearer …`; `/health` contains no inventory.
Bearer clients see only their exact configured assignments/networks.

| Request | Result |
| --- | --- |
| `POST /v1/discover` with `id`, `network_id`, optional address seeds | Durable discovery job |
| `POST /v1/runs` with `request`, `apply` | Durable inspect/plan/apply job |
| `GET /v1/runs`, `GET /v1/runs/{id}` | Visible jobs and normalized checkpoints |
| `POST /v1/runs/{id}/resume` with optional `apply` | Resume the same request |
| `POST /v1/runs/{id}/cancel` | Cancel pending work or interrupt its operation |
| `POST /v1/execute`, `/v1/checkpoint`, `/v1/discovery-execute` | Authenticated worker-only operations |

`credentials_required` and `input_required` preserve successful steps and exact
references. Restore the named credential version/provider access and resume.
`media_not_ready` retains deployment/binding history for readiness retry.
`media_mismatch` names each differing setting in `run.warnings`: allow a
fallback the camera can deliver under a new request, or resume when the scene
changed.
`unsupported`, `forbidden` and `conflict` require an explicit policy/device
decision, not password guessing, resetting, or silently adopting another Source.
Restart resumes jobs interrupted while running. A canceled operation must settle
before resume can start a new writer. Cancellation cannot undo a write already
accepted by the camera; the next apply re-inspects before deciding what to do.
If a camera write has an uncertain result, resume that original run before
submitting a different desired revision: its durable mutation reservation blocks
another run from overwriting a change whose completion is still unknown. Do not
clear that reservation to force a new writer; recover access/state and reconcile
the original intent first.

The service stores normalized state and references, not camera pictures. Keep
state backups private and maintain the separate recoverable secret store. Use
synthetic media and vendor-backed protocol fixtures for automated tests; actual
hardware runs are opt-in and must not reset production devices.
