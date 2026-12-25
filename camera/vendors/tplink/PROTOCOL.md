# TP-Link compatibility boundary

The extension qualifies two **EasyCam C420, hardware 1.0** firmware builds:

- `1.2.0 Build251020 Rel.55235n`, also reported with `Build 251020`.
  Its explicit profile is `easycam-c420-hw1-1.2.0-251020` (`ProfileC420V120`).
- `1.2.2 Build260624`, including the existing `Build 260624` spelling and
  reported release suffix. Its existing profile remains
  `easycam-c420-hw1-1.2.2-260624` (`ProfileC420V122`).

and one **EasyCam C320, hardware 1.0** build, for fewer features than the C420's 1.2.2
([EasyCam C320](#easycam-c320)): `1.2.0 Build251020 Rel.55235n`, whose profile is
`easycam-c320-hw1-1.2.0-251020` (`ProfileC320V120`). Everything below is about the
C420 unless it names the C320.

The known build without a release suffix is also recognized. The new 1.2.0
entry accepts only the observed `Rel.55235n` when a suffix is supplied; it does
not match neighboring builds, another hardware revision or the TP-Link family.
Both entries support first-password activation and explicit 50/60 Hz
image-frequency initialization. A manufacturer name is not permission to obtain credentials or to
activate every member of that manufacturer's product family. For a fresh device
whose identity is not yet available, an enrollment administrator may explicitly
pin a version-specific profile or `easycam-c420-hw1-known-v1`
(`ProfileC420Known`) and the managed web endpoint. The shared profile selects
only the common anonymous first-password protocol, before firmware is available.
It still requires a fresh authenticated match to one of the two qualified builds
for image initialization. Version-specific initialization pins must match their
own build. No pin turns an unknown authenticated firmware into a qualified one.
Unknown protocols return
`camera.ErrManualActivation`.

The protocol fixture is based on the device-distributed public UI assets
`index.1670d28b.js` (modules 3459, 4390 and 7572), inspected without logging in or
writing to the installed camera on 2026-11-06:

- An anonymous JSON POST at `/` sends `method: do` and
  `user_management: {get_encrypt_info: null}`. HTTP 401 is expected; `data.code`
  `-40405` (`ESYSRESET`) means the initial password is unset. Existing/locked
  account states never permit another first-password write.
- The initial operation is `method: do`, `set_password`, with administrator
  username, RSA PKCS#1 v1.5 encrypted password as URL-encoded base64 `ciphertext`,
  `pwd_sec_type: "1"`, language, and empty optional recovery fields. The RSA
  public key is supplied in the public firmware UI and is not a credential.
- The UI separately calls `system.boot_set_date`, sets an alias, time settings
  and optional services. This adapter invokes **none** of those operations. It
  does not use the web login helper that performs those writes. A preset's
  time sync goes through ONVIF instead ([time sync](#time-sync)).
- A response timeout after the password write is ambiguous. The caller retains
  the prepared immutable credential reference, rechecks activation, and verifies
  access using authenticated ONVIF inspection. Replaying activation never
  replaces an initialized administrator password.

The simulator exercises this wire protocol, including RSA decryption, response
loss and replay. First-password activation was also verified after an explicitly
authorized physical reset in an isolated lab on 2026-11-07. Factory reset remains
outside the adapter and is never an enrollment retry operation. Another firmware
needs its own verified compatibility entry; a simulator does not establish
support for unknown devices.

The 1.2.0 entry additionally uses the device-distributed public
`index-CdQdQBk9.js` asset (SHA256
`eab0a9c0d3a9605eac401de934bbd5dbc2597dbaa539ac17417eddd586b9256d`).
An explicitly authorized operator qualification on two devices on 2026-11-09
confirmed the same public first-password key/protocol and the frequency
exchange below. That qualification does not authorize clock, account, network
or service changes as initialization side effects.

## EasyCam C320

Two factory-new HW1.0 units were enrolled in an isolated lab on 2026-12-24. The
entry matches the authenticated model `EasyCam C320`, hardware `1.0` and firmware
`1.2.0 Build251020`, with the same spellings as the C420's 1.2.0 entry: with or
without the space after `Build`, and with `Rel.55235n` or no release suffix.
`1.2.2 Build260624` is a C420 entry only; no C320 on it has been seen.

| Feature | C320 1.2.0 Build251020 |
| --- | --- |
| First-password activation | qualified, on two units |
| Authenticated identity, Media2 configuration | qualified, on two units |
| 50/60 Hz image frequency | qualified, on two units |
| [Smart codec](#explicit-smart-codec-initialization-238) | qualified, on two units ([key frames](#key-frames-and-smart-codec-2026-12-25)) |
| [Time sync](#time-sync) | `unsupported`; no time write was sent to a C320 |
| [Local firmware update](#local-firmware-update-258) | `unsupported`; no image was written to a C320 |
| [Automatic first trust](../../../docs/camera-first-enrollment-trust.md) of the factory web key | refused for this profile; never exercised |

An unsupported feature is refused before any web call. Because no C320 upgrade is
qualified, nothing replaces a C320's pinned web key after one either.

There is no shared C320 pin: `easycam-c420-hw1-known-v1` exists because two builds
share one activation exchange, and the C320 has one build. The version-specific
profile selects activation on a fresh unit before its firmware can be read. The
C420 pins, the shared one included, do not admit a C320 to initialization, nor the
C320 pin a C420. A C320 activated under the shared C420 pin, as these two were,
keeps its account and media configuration, and needs a policy with the C320
profile before a preset can set its frequency.

What was observed:

- Before activation, WS-Discovery scopes were
  `onvif://www.onvif.org/name/EasyCam-C320` and `hardware/EasyCam-C320`, with
  Profile/Streaming and Profile/T. The scope spells the model with a hyphen and
  names no firmware. It is not an identity, and selects nothing.
- The anonymous `get_encrypt_info` answered HTTP 401 with `data.code` `-40405`.
- The device-distributed UI asset is `index-CdQdQBk9.js` with SHA256
  `eab0a9c0d3a9605eac401de934bbd5dbc2597dbaa539ac17417eddd586b9256d`, byte for byte
  the one recorded above for the C420's 1.2.0 entry.
- This adapter set the first password on both, over the web key an operator had
  approved. Authenticated ONVIF inspection then reported `TP-Link`,
  `EasyCam C320`, hardware `1.0` and `1.2.0 Build 251020 Rel.55235n`.
- Media2 reported `profile_1` as H.264 1920x1080. A preset asking for that at
  25 fps and 4096 kbps reached `ACTIVE` with verified RTSP, and recorded and
  played live.
- Both units were at 50 Hz, where ONVIF options refuse a 30 fps plan. The adapter
  logged in with the challenge described under
  [image-frequency initialization](#image-frequency-initialization), set only
  `image.switch.flicker` to 60 Hz, read back 60 Hz, and fresh options then
  permitted 30 fps. It set and read back 50 Hz the same way, and the encoder
  profiles were unchanged at both. Each apply, login to read-back, took 1.3 to
  1.9 s. Both were left at 50 Hz as found, and recording from them went on.

Not observed: how its time zone and NTP settings behave, and any other firmware
or hardware revision.

### Key frames and smart codec (2026-12-25)

Both units, at 60 Hz and H.264 1920x1080, nominal 30 fps, VBR 4096 kbps, stored
one key frame every 360 frames (12.00 s at 30 fps). `smart_codec` was `on`, the
value they came with, and ONVIF reported `GovLength` 25 throughout. Measured on
RTSP packets, on one unit with one setting changed at a time:

| `smart_codec` | ONVIF `GovLength` | Frames between key frames |
| --- | --- | --- |
| `on` | 25 | 360 |
| `on` | 60 | 360 |
| `off` | 25 | 60 |
| `off` | 30, 60, 120 | 60 |
| `on` again | 25 | 360 |
| `off` again | 25 | 60 |

So smart codec alone decides it. Each `GovLength` was accepted and read back, on
all three profiles although only `profile_1` was written, and changed nothing in
the main stream. A preset that needs a short interval asks for
`smart_codec: "off"`; its `gop` does not give one.

- With smart codec off the interval is counted in **frames**, two seconds of them
  at the *configured* rate. The 60 above were at a configured 30 fps. Later the
  same day, on C320s of this build with it off:

  | Configured fps | Frames between key frames |
  | --- | --- |
  | 15 | about 30 |
  | 20 | about 40 |
  | 30 | 60 |

  Other configured rates were not measured, nor was the interval with smart codec
  on at another rate than 30.
- The count does not follow the *delivered* rate: at a configured 30 fps the 60
  frames took 2.01 s on the unit at 29.87 fps and 3.01 s on the other, which was at
  19.93 fps when it was switched off.
- Both cameras change their frame rate on their own, with smart codec still `on`
  and before any write described here. When the light changed at about 15:56 UTC on
  2026-12-24, one went from 30 to 19.93 fps in the second its mean luma fell from 113
  to 63, and stayed there. The other went from 30 to 29.87 fps as
  its luma fell from 133 to 116, then spent 99 s at 23.90, which began as the luma
  dipped to 108. Each rate has a uniform frame period, 33.5, 41.8
  or 50.2 ms, about 1 : 5/4 : 3/2. The nominal rate, `sensor_framerate` (`30`) and the
  image settings read the same on both, exposure `auto`. That points at automatic
  exposure lengthening the frame; no exposure setting was written to test it.
- The [exchange below](#explicit-smart-codec-initialization-238) applied unchanged.
  `video.main` answered the eight known fields, `adaptive_mode` `off` included,
  plus `name` and `default_bitrate`. Plan, write and read-back took 1.6 to 2.3 s
  an apply, and left a gap of 0.33 to 0.87 s in the recording.
- The stream-settings chunk of this build's UI, `Index-gnun0IVM.js` (SHA256
  `89a6fa927e1b793e9fb9dc06f019641a313f6a12e22994c25895413386644698`), sends the
  same write: string `quality` under VBR only, numeric `bitrate`, `smart_codec`
  `on` for H264+/H265+ and `off` for H264/H265. It has no key-frame interval
  setting either. It drops `adaptive_mode` on a camera that supports it, where the
  1.2.2 UI sends `on`; a C320 with adaptive mode `on` was not seen.
- At about the same scene the bitrate went from 490-510 to 690-760 kbps.

Not observed: a smart-codec and a frequency write in one apply (both units were
already at 60 Hz), H.265, CBR, and whether the setting survives a reboot.

## Discovery identity

Six 1.2.2 Build260624 units observed on 2026-11-20 answer a WS-Discovery probe
with the endpoint reference `uuid:3fa1fe68-b915-4053-a3e1-` followed by the
unit's own MAC as twelve hex digits, without the `urn:` prefix, and with the
single XAddr `http://<address>:80/onvif/device_service`. The C320 answers in the
same form. The reply names no MAC.
The Worker takes only a `urn:uuid:` reference as an identity and does not parse
a MAC out of a vendor string, so either model is known by its MAC: from a DHCP lease,
or, with `initial_neighbors`, from the kernel neighbor-cache entry of the host
that answered ([camera Worker](../../../docs/camera-worker.md#initial-observations-before-onvif-activation)).
A static-address unit on a Worker without either source is never observed after
enrollment.

## Image-frequency initialization

The factory 50 Hz image setting of both models exposes at most 25 fps; 60 Hz exposes
30 fps. Frequency is an explicit preset setting, never inferred from a requested
frame rate. A zero frequency preserves that setting. Empty initialization
settings open no web session.

`PlanInitialization` authenticates, reads `image.switch.flicker`, and returns a
before/after plan without changing camera configuration. `ApplyInitialization`
rechecks that value, skips an already-applied target, sets only this one field,
and verifies the read-back. The enrollment engine must inspect media capabilities
again before planning the desired frame rate.

The authenticated protocol was verified using the camera's management UI assets
and an explicit manual frequency restoration during that physical lab test:

- Read `get_encrypt_info` without invoking a clock-setting login helper. For
  these compatibility entries, HTTP 401 and outer `error_code: -40401` contain
  the login challenge. The known login states are `data.code: -40401` and
  the observed C420 1.2.0 `-40407` (`ESYSCLIENTNORMAL`). Other initialized/locked
  states recognized by the anonymous activation check do not authorize login.
  The complete challenge must select encryption type `2` and
  password type `md5`. `key_2` (or `key`) contains URL-encoded base64 DER, decoded
  before parsing the RSA public key.
- Login encrypts `UPPERCASE_HEX(MD5("TPCQ75NF2Y:" + password)) + ":" + nonce`
  with that challenge key using RSA PKCS#1 v1.5. `keyType: "1"` is sent when
  using `key_2`. The resulting session token exists only for the bounded operation.
- Read frequency with `method: get, image: {name: "switch"}`. The only permitted
  setting write is `method: set, image: {switch: {flicker: "50hz" | "60hz"}}`.
- Logout uses `method: do, system: {logout: "null"}`. No clock, sensor frame-rate,
  network, service, account or factory-reset write is performed by frequency
  initialization; a clock is written only by an explicit [time sync](#time-sync).

An authenticated supported model/hardware/firmware identity and a matching web
endpoint are required for frequency writes; an anonymous activation compatibility
pin alone does not authorize them. Unknown authentication exchanges, login
failures and ambiguous transport errors do not become setting fallbacks. After a
lost write response, re-inspection can observe the target without another write.

Vendor web RPCs send `Connection: close` on each bounded request. An operator's
1.2.0 test observed an EOF when reusing a connection after its HTTP 401 challenge;
using fresh connections let the same qualified login exchange complete. The
regression deterministically models a challenge connection that refuses a later
request, without relying on a socket-close timing race. It does not claim the
same hardware symptom was observed on 1.2.2. This policy is confined to vendor
web requests; it neither changes ONVIF/RTSP transports nor automatically retries
a setting or password write after an uncertain response.

The frequency initializer is covered by a combined web/Media2 fixture: 50 Hz
rejects a 30 fps media plan, initialization changes to 60 Hz, and a fresh Media2
inspection permits that plan. The 1.2.0 fixture then applies and reads back the
separate encoder configuration at H.264 1920x1080/30 fps, preserving bitrate/GOP.
This synthetic encoder readback is not independent RTSP decoding evidence.
The physical 1.2.0 operation read 50 Hz, set only `image.switch.flicker` to 60 Hz,
read back 60 Hz and observed fresh ONVIF options advertising 30 fps. Fixtures
also cover read-back mismatch, lost
responses, login/protocol failures, preserving existing settings and idempotent
replay. They do not claim a new hardware run of this staged implementation.

Standard inspection/configuration is delegated to ONVIF. Media2 is preferred:
the observed C420 Media1 main profile claimed H.264 while Media2 and actual RTSP
reported HEVC. ONVIF observations remain advertised/read-back facts; independent
stream qualification must confirm the actual codec and decode validity before
enrollment is active. No optical, storage, PTZ or speaker capability is inferred
from a shared family API document.

## Explicit smart-codec initialization (#238)

Two entries support the explicit `initialization.smart_codec: off | on` setting:
the C420's 1.2.2 Build260624, whose authenticated release spelling
`1.2.2 Build 260624 Rel.39352n` is equivalent, and the
[C320's 1.2.0 Build251020](#key-frames-and-smart-codec-2026-12-25). Other releases
do not inherit this video-web support. That includes the C420's 1.2.0 entry: #238
scoped the setting to 1.2.2, the build it was read from, and no limitation of 1.2.0
was found. Its main UI asset is the C320's, so the exchange is probably the same, but
no C420 on 1.2.0 has been measured with it.
A plan's revision names its model, and one model's plan is not applied to the other.
An absent mode preserves the current value and adds no video-web requests.
The managed driver must qualify the current authenticated identity before using
this operation; an anonymous compatibility pin is not that proof.

The device-distributed 1.2.2 main asset has SHA256
`ea68efe60f06cad0e7df3dd4e6952341c857ec536ad0cb4a35b6de04c5bc2d24`;
its stream-settings chunk `7114.a3aba35b.js` has SHA256
`d0978eb2d0e4a8d0ec1952328d7aaa5c65e0fb5a9c7d046cfc142b4b41f4c3a0`.
That UI reads `video: {name: ["main"]}` and displays H264/H265 plus smart-codec
`on` as H264+/H265+. It exposes no separate native GOP or I-frame setting.

Planning stores the closed eight-string main-profile snapshot: `encode_type`,
`resolution`, `frame_rate`, `bitrate_type`, `quality`, `bitrate`, `smart_codec`,
and `adaptive_mode`. The known wire codec values are exactly H264/H265, and
frame rate retains its native `65536 + FPS` spelling. Missing, malformed or
unqualified writable fields and responses with more than 64 keys fail before a
setting write. Extra response metadata is ignored, as in the UI's writable-field
projection, and is never persisted or sent in a setting request. No arbitrary JSON,
credential, endpoint or session token enters the durable plan.

Before a full main-profile write, Apply reads again and requires equality with
the saved snapshot. It sends the UI's shape, changing only `smart_codec`:
bitrate is numeric, VBR quality stays a string, and adaptive `off` is omitted
while adaptive `on` is preserved. It verifies the complete expected read-back.
This is a checked read/write boundary, not an atomic camera-side CAS; external
writers must not race it. When the requested smart mode is already present,
there is no full video write, so unrelated changed encoder fields are preserved.
That also permits safe recovery after a lost reply without resetting a baseline.

Every selected frequency precondition is read before the first setting write;
an unrelated frequency change cannot cause a partial smart-codec update before
being rejected. Frequency is checked again immediately before its own write.
Smart codec is applied before any frequency edit. Frequency can legitimately
change later media settings; a retry that already sees the requested smart mode
does not replay the earlier main-profile snapshot over those changes. The engine
retains its original plan, independently checks the selected settings and
re-inspects ONVIF capabilities before a separate video plan.

The initializer neither silently disables smart codec for every GOP request nor
forces CBR, alters adaptive mode or changes clock/network/accounts. A new explicit
immutable preset/job intent is required. The actual stream still needs bounded
independent keyframe and decode evidence: ONVIF GovLength read-back and a successful
web setting write do not establish real random-access cadence. Fixtures exercise
the write shape, drift rejection, read-back mismatch, lost replies and combined
frequency recovery; they do not claim physical acceptance of this new adapter.

## Time sync

A preset's `initialization.time_sync: {ntp, timezone}` is applied on the
1.2.2 Build260624 entry only (`timeSyncTarget`, the C420 build that also has smart
codec; the 1.2.0 entry, other builds and other models are `unsupported` before
any call). The two writes are the Device service operations of the
[ONVIF Device WSDL](https://www.onvif.org/ver10/device/wsdl/devicemgmt.wsdl),
and this build answers `GetSystemDateAndTime` in that shape (`DateTimeType`
`NTP`, `TZ` `GMT0GMT`, unauthenticated, on the ONVIF port). Six units took
both writes on 2026-11-20, **but keep only a time zone named `GMT` or `UTC`**
([hardware observations](#hardware-observations-2026-11-20)).

It uses ONVIF alone, with the leased administrator credential over
WS-Security, and never the web UI: not the login helper, not
`system.boot_set_date`, not the UI's time settings.

- Plan (read-only): `GetNTP`, then the public `GetSystemDateAndTime`.
- Apply, each only when it differs, in this order:
  1. `SetNTP` with `FromDHCP` `false` and one `NTPManual` of `Type` `IPv4`,
     the server the Worker resolved.
  2. `SetSystemDateAndTime` with `DateTimeType` `NTP`, `DaylightSavings`
     `false` and `TimeZone/TZ`, the preset's POSIX string; no `UTCDateTime`.
- Read back `GetNTP` and `GetSystemDateAndTime`. The camera is right when it
  reports `FromDHCP` false, that one manual server, `NTP`, no daylight-saving
  flag and that exact TZ string.

A write can move the camera's clock at once, and the C420 checks WS-Security
`Created` against it: the driver drops its cached device time after each write
so the next request is signed with a fresh reading. Any SOAP fault on these
operations other than an authorization one (`ActionNotSupported`,
`InvalidArgVal`, `InvalidTimeZone`, ...) is `unsupported`, as is a camera that
takes the writes but reads back other values; the job then records what the
camera reports in its warning and stays `ACTIVE`.

### Hardware observations (2026-11-20)

Six 1.2.2 Build260624 units, each on an isolated camera LAN whose edge serves
NTP with chrony:

- Before: `GetNTP` reported `FromDHCP` `false` and one `NTPManual` of `Type`
  `IPv4`, `0.0.0.0`; `GetSystemDateAndTime` reported `NTP`, `DaylightSavings`
  `false` and `GMT0GMT`. Four clocks were 138 to 147 days behind, two about 13
  seconds.
- `SetNTP` succeeds and reads back exactly. The camera asks the server at once
  and **steps** its clock: a unit 138 days behind was 0.4 s off a second after
  the write. A whole job step, plan to `time_sync_verified`, took 1.4 to 2.1 s.
- `SetSystemDateAndTime` answers every request below with an empty response,
  never a fault. `DateTimeType` stays `NTP` and `DaylightSavings` `false`, but
  the TZ is kept only when it is named `GMT` or `UTC`:

  | `TZ` sent | `TZ` read back | Local time at 22:41 UTC |
  | --- | --- | --- |
  | `KST-9` | `GMT0GMT` (dropped) | 22:41 |
  | `GMT-9`, `UTC-9`, `GMT-09:00` | as sent | 07:41 (UTC+9) |
  | `GMT+09:00` | as sent | 13:41 (UTC−9, POSIX sign) |
  | `KST-9:00:00` | `GMT9GMT` | 13:41 (renamed, sign flipped) |

  A preset with `KST-9` therefore ends in an `unsupported` warning after NTP
  already set the clock; write UTC+9 as `GMT-9`. The adapter does not rewrite a
  zone: the read-back comparison stays exact.
- With `GMT-9` all six were `time_sync_verified`, with no warning.

- After an ONVIF `SystemReboot` (answered `Rebooting in 30 seconds`; the unit
  was unreachable for 53 s) the setting survives. `GetNTP` still reports the one
  manual server and `FromDHCP` `false`, with `NTP` and `DaylightSavings`
  `false`. The camera asked the server while booting, and its first answer was
  already 1.3 s off (the reading carries whole seconds only).
- The zone, however, reads back renamed `GMT-9GMT` after the reboot, the same
  shape as the factory `GMT0GMT`. Local time is unchanged (UTC+9). The exact
  read-back comparison treats the new spelling as different, so a later
  re-apply writes `GMT-9` again and verifies; nothing fails.

Not observed yet: what the web UI's time page shows.

Fixtures (`internal/cameratest`) cover the write shape and order, idempotent
replanning, writing only what differs, a declined write before and after
`SetNTP` took, convergence and its absence. They do not claim a hardware run.

## Local firmware update (#258)

`UpgradeFirmware` repeats the camera UI's **Upgrade Firmware › Local Update**,
read from the device-distributed public assets `index.1670d28b.js` (module 433:
`Kr`, `Qi`, `TC`, `vV`; module 244: `upload`; SHA256
`ea68efe60f06cad0e7df3dd4e6952341c857ec536ad0cb4a35b6de04c5bc2d24`) and
`2538.85e90910.js` (the Local Update handler; SHA256
`41d6d99b2139878a4c26102b655a2ecfcf3b9026f9ffb2de670a00f2fc7ab519`), inspected
without logging in on 2026-11-11:

1. In a logged-in session, `method: do` with `system: {firmware_upgrade: {type: "0"}}`
   answers `{"url": "%2fadmin%2fsystem%2ffirmware_upgrade", "error_code": 0}`.
2. The UI URL-decodes `url`, drops anything up to `..`, and posts a
   `multipart/form-data` body with the image as the single field `file` to
   `/stok=<token><url>`. It sends its usual `X-Requested-With: XMLHttpRequest`
   and `SourceType: vigi_web` headers and waits up to ten minutes.
3. Success is a JSON reply with `error_code` 0. The UI then logs out and shows
   the upgrade progress while the camera writes the image and reboots.
4. On a failed upload the UI calls `system.reboot`. The adapter does not: it
   returns the error and leaves the camera as it is.

The adapter accepts only `/admin/system/firmware_upgrade` as the returned path,
sends nothing else, and requires a fresh authenticated match to a qualified
build, as initialization does. The UI's **Check for Update** calls
`cloud_config.check_fw_version`, which needs the camera to reach the internet;
it is not used.

Five C420s were upgraded from `1.2.0 Build 251020 Rel.55235n` to
`1.2.2 Build 260624 Rel.39352n` through that UI on 2026-11-10/11, with the
TP-Link image `Sx25_Cx20-x_1.0_en_1.2.2_Build_260624_Rel.39352n_up_boot_signed.bin`
(SHA256 `9460f6c63c06573dbb302ec4b4ee482991caaff817718b919109821591ea669a`).
The upload of about 14 MB was answered in about 7 s; the web UI answered again
2 to 2.5 minutes later. IP address, MAC, serial, administrator account and
streaming configuration were kept; the HTTPS key changed on every camera, and
1.2.2 delivers about 25 fps against a 30 fps setting. The adapter itself has
been exercised against fixtures only.

`ConfirmWebIdentity` reads the key the web port presents with a credential-free
handshake and logs in on a second connection pinned to that key, then logs out.
It writes nothing.

Protocol references:

- [ONVIF Device WSDL](https://www.onvif.org/ver10/device/wsdl/devicemgmt.wsdl)
- [ONVIF Media2 WSDL](https://www.onvif.org/ver20/media/wsdl/media.wsdl)
- [ONVIF Media1 WSDL](https://www.onvif.org/ver10/media/wsdl/media.wsdl)
- [C420 support and model specifications](https://www.tp-link.com/kr/business-networking/vigi-network-camera/easycam-c420/)
- [C420 50/60 Hz frame-rate specification](https://static.tp-link.com/upload/product-overview/2025/202504/20250409/EasyCam%20C420%28UN%291.0%20Datasheet.pdf)

The firmware web RPC is distinct from the separately enabled OpenAPI service on
port 20443. This implementation does not enable that service.
