# Shale — Producer

## 38. Producer

The producer is the host program that turns cameras into laminae:
`shale serve producer` ([§5](01-overview.md#5-components),
[§33.4](10-security.md#334-joining-and-adoption)). The storage side never
knows any of this: nodes store bytes, the Control Plane places and indexes
them ([§22](07-storage-node.md#22-storage-node-internals)). This document is
the producer's own design: what it takes in, how it cuts, how it runs capture
processes, how it finds and registers cameras, and how it chooses the values
it negotiates.

### 38.1 Inputs

Every source reaches the producer as **one byte stream of fragmented MP4**,
or as raw frames of something else ([§38.9](#389-pushed-sources-and-raw-frames)).
Where the stream comes from is the only difference:

| Kind | Who runs it | Typical use |
|---|---|---|
| **Managed capture** | the producer spawns and supervises a capture process per source ([§38.3](#383-managed-capture)) | USB cameras, IP cameras, CSI cameras on a Pi |
| **Push** (`input: push`) | a process on the host writes the stream to the producer's listener, `producer.push`, in the node's upload contract ([§38.9](#389-pushed-sources-and-raw-frames)): fragmented MP4 (`kind: mp4`, the default), or raw frames (`kind: raw`) for what is not video | recording software the operator already runs; vendor SDKs; a robot's sensor streams |
| **File** | `file:` plays a recording through ffmpeg, `raw:` replays one without it, both looped | tests |
| **Demo** (`demo:`) | the producer spawns ffmpeg on a picture and a tone it draws for itself, no device and no file | a tutorial, a walk-through, a bench with no camera to hand |

The contract is the same for all three:

- **Fragmented MP4** (ISO BMFF): an init segment, `ftyp` and a `moov` with
  `mvex` and no samples, then fragments, each a `moof` and its `mdat`,
  with sample offsets that count from the fragment's own `moof`
  (`default-base-is-moof`). That is what `ffmpeg -f mp4 -movflags
  frag_keyframe+empty_moov+default_base_moof` writes, and what a browser's
  Media Source Extensions take as they are. Every keyframe starts a
  fragment, and no fragment lasts longer than `frag_duration`
  (`producer.fragment_duration`, 200 ms unless set; 20 ms to 2 s). A
  managed capture writes live beside this stream, in fragments of its own
  ([§38.7](#387-live-output)); a stream Shale does not mux is what live
  gets as well, so its viewers are as far behind as its fragments are long.
  Any prefix of such a stream plays up to its last whole fragment,
  which is what an incomplete lamina needs
  ([§15](04-write-path.md#15-partial-laminae)). The first producer wrote
  MPEG-TS; it moved to fragmented MP4 because the consumer is a browser,
  which plays it without transmuxing, seeks inside a lamina by the index
  the lamina ends with ([§23.1](07-storage-node.md#231-self-describing-laminae)),
  and exports a range by concatenation. A tool that emits TS goes through
  `ffmpeg -f mpegts -i - -c copy` and the muxer flags above, in front of
  the producer ([§38.3](#383-managed-capture)).
- A keyframe at least every 2 seconds ([§12.6](04-write-path.md#126-upload-profile-negotiation)).
- All streams together at or below the source's `max_bitrate`. Audio goes in
  the same stream when a source has it: a camera's own audio as the camera
  sends it, a microphone only when configured, since recording sound in
  public places is restricted in many jurisdictions
  ([producer bench](producer-bench.md)); `audio: {codec: none}` drops it
  ([§38.3](#383-managed-capture)). `producer.audio: {codec: none}` drops it
  from every source that says nothing of its audio, which includes every
  camera a catalog hands the producer: their specifications carry no
  audio, so this is how a host records no sound from its managed cameras.

The producer never decodes or encodes. It reads box headers and the tables
of `moov` and `moof`, nothing inside a sample.

**A demo source.** `shale serve producer --demo 3` records three cameras
that are not there: `demo:testsrc2`, `demo:cellauto` and `demo:life`, at
720p30 with a tone each (440, 554 and 659 Hz), which is a producer doing
everything it ever does — registering its cameras, negotiating a ceiling,
cutting on the phase, uploading, feeding the relay — with nothing attached.
Every pattern **moves**: a still image encodes to a tenth of what a camera
sends, so a demo drawn from colour bars would teach the wrong numbers.
`demo:` alone is the first pattern, and the size and rate a source declares
are the ones drawn. The sound is made here, so `audio.codec` is `aac`,
`opus` or `none`, never `copy`.

A segment is the producer's word for what it sends. The cluster keeps it as
a lamina, with the state [§8](02-data-model.md#8-state-model) gives it, and
the producer never sees that state: it holds a segment until a node has it,
and then forgets it.

### 38.2 Cutting segments

The producer keeps, per source, the init segment it last saw. A segment
boundary is the first fragment whose video begins with a sync sample, a
keyframe, at or after the moment the boundary is due; `trun`'s first sample
flags say so. The new segment starts with the init segment followed by that
fragment, so each lamina plays on its own. The parameter sets (H.264's SPS
and PPS; a VPS too for H.265) live in the init segment's `avcC` or `hvcC`,
written once by the muxer for the whole stream, so an encoder's habit of
writing them into the bitstream once and never again (ffmpeg 8's
`h264_v4l2m2m`, #84) no longer touches the archive; what matters is that
the muxer got them, which ffmpeg takes from the encoder.

The reader turns the stream into the frames a raw source sends
([§38.9](#389-pushed-sources-and-raw-frames)): the init segment is the
prefix frame, a fragment a data frame, a key fragment one a lamina may be
cut before. From there the cutter, the uploader and the tee know one
shape; the container is known in the reader and nowhere after it.

When a segment closes the producer appends its **index**: an `mfra` with
one `tfra` entry per key fragment, its `tfdt` and its byte offset in the
lamina, and the `mfro` that says how big the index is, so a reader takes
the last 16 bytes, then the index, then any keyframe by HTTP Range
([§23.1](07-storage-node.md#231-self-describing-laminae)). The index is
last because a live upload streams the lamina as it grows. A lamina cut
short has none ([§15](04-write-path.md#15-partial-laminae)) and reads
sequentially.

A boundary is due:

- at the source's staggered phase ([§12.2](04-write-path.md#122-resumable-part-uploads)),
  every agreed segment duration;
- **early**, at the first key fragment after the segment has produced
  `max_bitrate × duration` bytes while its phase boundary is still ahead. A
  stream running at its ceiling reaches that amount exactly at the phase,
  so it is never cut early; one running above it is. The bytes that arrive
  between the decision and the keyframe, at most one keyframe interval plus
  one encoder burst, are what `max_length`'s headroom was sized for
  ([§12.6](04-write-path.md#126-upload-profile-negotiation)), so the node
  refuses nothing. The segment closes cleanly a little short, the next one
  starts at that keyframe, and the following boundary is the next phase
  point as usual. This is the safety net for a ceiling guessed too low
  ([§38.5](#385-choosing-the-ceiling)).

`date_started` is the wall-clock time at which the segment's first key
fragment arrived. `date_ended` is the arrival time of the next segment's
first key fragment, so consecutive segments tile the timeline exactly, or
the time of the last fragment when the source stops. Both go into the upload's headers
([§12.2](04-write-path.md#122-resumable-part-uploads)). Wall-clock stamping
is accurate to the pipe's latency, tens of milliseconds, which is enough.

In **live** mode ([§12.2](04-write-path.md#122-resumable-part-uploads)) the
bytes stream to the node as they arrive, and the producer keeps what its
`retain` policy says: the whole segment until it is committed; under
`written`, only what the node has not yet reported durable, at the price
that such a segment ends where its node has it if that node dies; or, under
`accepted`, only what its satellite has not yet said it holds, the
satellite delivering the segment, at the price that what the satellite
held is lost if it dies ([§41.9](18-satellite.md#419-retain-accepted)). A
segment the satellite holds whole is **handed off**: it leaves the queue,
counted beside stored, lost and cut. A satellite that will not take a
segment passes it through, and the producer keeps that one as under
`committed`; with no satellite at all, `accepted` is `committed`. In
buffered mode the segment is complete at the next cut and uploaded then.

### 38.3 Managed capture

The producer runs one **capture process** per managed source and reads
fragmented MP4 from its standard output. The default tool is **ffmpeg**;
`capture: gstreamer` runs a V4L2 camera through **GStreamer** instead
(below), which is what a Raspberry Pi's encoder wants. Any program that
writes fragmented MP4 to its standard output satisfies the contract
([§38.1](#381-inputs)), so a vendor tool can take its place per source as
a command (tier 3).

**Why ffmpeg.** One binary covers V4L2 and RTSP inputs, ALSA audio, and
every hardware encoder the producer is likely to meet (`h264_v4l2m2m` on a
Raspberry Pi, VAAPI, QSV, NVENC), and the distribution's own build is
enough: the [producer bench](producer-bench.md) ran on Raspberry Pi OS's
ffmpeg unchanged. Its flags are what most operators already know, and the
command the producer runs can be copied into a shell and reproduced. A
process boundary keeps Shale's binary static and its license its own, and a
crashing encoder takes down one camera, not the producer. GStreamer would
make the cut simpler, since its application sink hands over each buffer with
its keyframe flag, but only when embedded in the process, which costs the
static binary; as a subprocess it has no advantage over ffmpeg.

**Why GStreamer too.** That held until a Pi carried three USB cameras
([producer bench](producer-bench.md#three-cameras-gstreamer-against-ffmpeg)).
Through ffmpeg the Pi's encoder is constant-rate (`h264_v4l2m2m` cannot
select its variable-rate mode), and decoding three MJPEG streams and
converting them for it took 3.35 of the Pi 400's four cores. GStreamer's
`v4l2h264enc` reaches the variable-rate mode through a V4L2 control, and the
same three cameras took about one core, at 30 frames a second each. So
`capture: gstreamer` exists for one case, a V4L2 camera encoded by the
host with the microphone beside it if it has one, and does not try to be
ffmpeg: no RTSP and no tier 2, each refused at start rather than ignored.
Dark scenes ([§38.10](#3810-dark-scenes)) are measured its own way. Its pipeline writes MPEG-TS, and the second stage
below turns that into fragmented MP4, so ffmpeg is still on the host and
what the producer reads is the same.

**Configuration, in three tiers.** The producer translates the first tier
into ffmpeg arguments, passes the second through, and leaves the third alone.

```yaml
cp: https://cp.example.com:7400

producer:
  set: lobby                # the set this host is adopted for
  uplink: 40Mbps            # optional; bounds the sum of the ceilings (§38.5)
  ffmpeg: /usr/bin/ffmpeg   # default: from PATH
  gstreamer: /usr/bin/gst-launch-1.0   # for capture: gstreamer; default: from PATH
  fragment_duration: 100ms  # the longest fragment recorded, 200ms by default (§38.1); live has its own (§38.7)
  audio: {codec: none}      # optional: no sound from any source without its own `audio`, managed cameras included

  sources:
    - alias: door             # tier 1: structured, portable
      input: v4l2:/dev/video0
      format: mjpeg           # what the camera delivers: mjpeg | yuyv | h264
      size: 1920x1080
      fps: 30
      encoder: auto           # auto | h264_v4l2m2m | h264_vaapi | h264_nvenc | libx264 | ...
      max_bitrate: auto       # or 4Mbps; the ceiling of §12.6
      keyframe_interval: 2s
      audio: {device: alsa:hw:1, bitrate: 64kbps}   # a microphone, or alsa:/dev/snd/by-path/…; absent: a USB camera has no audio
      controls: {exposure_dynamic_framerate: 0}     # V4L2 controls, set before every start
      idle: {dark_after: 10m}   # skip the segments of a dark scene (§38.10); absent: store everything

    - alias: yard
      input: rtsp://10.1.2.40/stream1
      format: h264            # already encoded: remuxed with -c copy, no encoding
      max_bitrate: onvif      # read from the camera (§38.4)
      # audio: {codec: copy}  # the camera's own audio as it sends it (the default); aac, opus, none

    - alias: gate             # tier 2: structured plus overrides
      input: v4l2:/dev/video2
      format: mjpeg
      size: 1280x720
      fps: 30
      encoder: libx264
      max_bitrate: 2Mbps
      encoder_options: {preset: veryfast, tune: zerolatency}   # -preset veryfast -tune zerolatency
      extra_input_args: [-thread_queue_size, "512"]
      extra_output_args: [-x264-params, "nal-hrd=cbr"]

    - alias: porch            # a Raspberry Pi's camera through GStreamer
      capture: gstreamer
      input: v4l2:/dev/v4l/by-path/platform-fd500000.pcie-pci-0000:01:00.0-usb-0:1.1:1.0-video-index0
      format: mjpeg
      size: 1280x720
      fps: 30
      encoder: auto           # under gstreamer: auto | v4l2h264enc | x264enc | copy
      max_bitrate: 2.2Mbps
      controls: {exposure_dynamic_framerate: 0}
      # the camera's microphone, by its USB port as the camera is: aac (+ Opus) | opus | none
      audio: {device: "alsa:/dev/snd/by-path/platform-fd500000.pcie-pci-0000:01:00.0-usb-0:1.1:1.2"}

    - alias: roof             # tier 3: your own command; stdout must be fragmented MP4
      command: >
        rpicam-vid -t 0 --codec h264 --inline --intra 60 --bitrate 4000000 -o -
        | ffmpeg -f h264 -i - -c copy -f mp4 -movflags frag_keyframe+empty_moov+default_base_moof -frag_duration 200000 -
      max_bitrate: 4.5Mbps
```

**Translation** of tier 1:

| Field | ffmpeg |
|---|---|
| `input: v4l2:…`, `format`, `size`, `fps` | `-f v4l2 -input_format <format> -video_size <size> -framerate <fps> -i <device>` |
| `input: rtsp://…` | `-rtsp_transport tcp -i <url>`, with a socket timeout, and `-c:v copy` when `format: h264` |
| `encoder: auto` | the first that works on this host: `h264_v4l2m2m`, `h264_vaapi`, `h264_qsv`, `h264_nvenc`, else `libx264 -preset veryfast` with a warning about CPU |
| `max_bitrate` | encoders with rate control (`libx264`, VAAPI, NVENC, QSV): capped VBR, `-maxrate <video ceiling> -bufsize <2 × ceiling>` around a quality target; encoders that only take a target (`h264_v4l2m2m`): CBR at `-b:v <video ceiling>`. The video ceiling is `max_bitrate` minus the audio bitrate for each audio track (two, unless the archive's is Opus), divided by 1.05 for the container and the muxer's slack, so the muxed stream stays under the ceiling |
| `keyframe_interval` | `-g <fps × interval> -force_key_frames expr:gte(t,n_forced*<interval>)`, with the agreed interval ([§12.6](04-write-path.md#126-upload-profile-negotiation)), 2 s by default |
| `audio` | two tracks ([§38.7](#387-live-output)): the archive's, and Opus beside it for live. A camera's own audio: `-map 0:v:0 -map 0:a:0? -map 0:a:0? -c:a:0 copy -c:a:1 libopus -b:a:1 <bitrate>`, with `-c:a:0 aac -b:a:0 <bitrate>` when `codec: aac`; a microphone (`device`): `-f alsa -i <device>` as a second input, mapped twice, `-c:a:0 aac`, where the device is ALSA's name (`alsa:hw:1`) or a path under `/dev/snd` (`alsa:/dev/snd/by-path/…`) resolved to its card (`hw:<card>,0`) at every start, since a card's number follows the order the USB devices came up in and identical webcams share one name; `codec: opus` is one track, `-c:a libopus -b:a <bitrate>`, since Opus is what live plays; `-an` for `none`, and for a USB camera without a microphone. Audio in a codec MP4 has no entry for, G.711 from an IP camera above all, makes the muxer refuse at start (`Could not find tag for codec pcm_mulaw`); that line on stderr restarts the capture once, encoding the audio as AAC, with a log line saying so; the refused process is ended, not waited for (below). A source without `audio` takes `producer.audio` when it is set; that takes only `codec: none`, since a microphone is one source's and a codec that keeps sound is each source's choice. With `none` the audio's share is not added to the ceiling a source proposes |
| output (fixed) | `-f mp4 -movflags frag_keyframe+empty_moov+default_base_moof -frag_duration <fragment_duration in µs> -`: fragmented MP4, every keyframe a fragment and none longer than `fragment_duration`, 200 ms by default ([§38.1](#381-inputs)). `h264_v4l2m2m` writes `-f mpegts -` instead, into a second ffmpeg (below). With the live output beside it ([§38.7](#387-live-output)): `-flags +global_header -f tee "[f=mp4:<the same>]pipe:1\|[f=mp4:<the same, frag_duration=30000>:onfail=ignore]pipe:3"`, every stream mapped |
| `controls` | not ffmpeg: V4L2 controls set on the device through the ioctls `v4l2-ctl -c` uses, by v4l2-ctl's names, before every start of the capture, since a re-plugged camera forgets them. A control the device does not have, or a value outside its range, is a warning in the log and the rest are set |

Every encoded Opus output explicitly resamples to 48 kHz, including the live
helper. An 8 kHz G.711 input can otherwise produce a 48 kHz MP4 sample entry
with 8 kHz in `dOps`, a mismatch that
[Chromium rejects](https://github.com/chromium/chromium/blob/main/media/formats/mp4/box_definitions.cc).

The producer records which encoder `auto` chose and shows it in its
heartbeat ([§38.6](#386-health-and-heartbeats)).

**Translation** under `capture: gstreamer`, into `gst-launch-1.0 -q -e …`:

| Field | GStreamer |
|---|---|
| `input: v4l2:…`, `size`, `fps` | `v4l2src device=<device> ! <caps>,width=<w>,height=<h>,framerate=<fps>/1`, 1280×720 at 30 fps when unsaid |
| `format` | `mjpeg` (the default): `image/jpeg … ! jpegdec`, in software, since the Pi's JPEG decoder takes two streams at most and a third leaves it wedged until a reboot; `yuyv`: `video/x-raw,format=YUY2`; `h264`: `video/x-h264`, copied, or decoded (`avdec_h264`) when an encoder is named. Then `videoconvert ! video/x-raw,format=I420` for the encoder |
| `encoder: auto` | `v4l2h264enc` when this host's GStreamer has it (`gst-inspect-1.0 --exists`), else `x264enc`; `copy` only with `format: h264` |
| `max_bitrate` | `v4l2h264enc extra-controls=controls,video_bitrate=<target>,video_bitrate_mode=0,…`: variable-rate, averaging the target, which is 90% of the video ceiling (as above), since the encoder takes no peak cap and averaged 5% over its target; `x264enc bitrate=<target in kbit/s> vbv-buf-capacity=1000` |
| `keyframe_interval` | `h264_i_frame_period=<fps × interval>` (`key-int-max` for x264), and `repeat_sequence_header=1` so every keyframe carries its parameter sets; then `video/x-h264,level=(string)4.1` (4.2 above 1080p30), as the encoder otherwise picks a level too low for 720p30 |
| `audio` | a microphone only (`device`, named as for ffmpeg): `alsasrc device=<hw:…> ! audioconvert ! audioresample ! audio/x-raw,rate=48000,channels=1`, then AAC (`avenc_aac`, `fdkaacenc` or `voaacenc`, the first this host has) with `opusenc` beside it for live ([§38.7](#387-live-output)), or `opusenc` alone for `codec: opus`, at `bitrate`; both out of the video ceiling as with ffmpeg. A V4L2 camera sends no audio of its own, so `copy`, or a codec without a `device`, is refused. On a Pi 400 a microphone costs about a quarter of a core: AAC and Opus at 64 kbps, 16–20% of a core in the encoders, the rest in the pipeline ([bench](producer-bench.md#three-cameras-gstreamer-against-ffmpeg)) |
| output (fixed) | `mpegtsmux name=mux ! fdsink fd=1`, the video into it at PID 65 after `h264parse config-interval=-1`, the AAC at 66 and the Opus at 67, so the streams come out of the second stage video first; into the second stage below, which maps `0:v:0` then `0:a?` and, with a microphone, probes 3 s, since the sound starts before the camera's first frame |
| `controls` | as with ffmpeg: set on the device before every start |
| `idle` | what the camera sends, split before anything is decoded (`tee name=pic`, the recording on through `queue max-size-buffers=2`), one picture a second, decoded when it is MJPEG, grey and 160 pixels wide, to fd 3 (`videorate drop-only=true ! image/jpeg,framerate=1/1 ! jpegdec ! videoscale ! videoconvert ! video/x-raw,format=GRAY8,… ! fdsink fd=3`), which the producer reads and measures as blackframe would ([§38.10](#3810-dark-scenes)). The encoder takes its pictures from the decoder as it does without `idle:`: a tee between them, on the Pi's `v4l2h264enc`, made gst-launch abort asking for 4 GiB unless the encoder's allocation query was dropped. **Not recommended on the Pi:** in the one run of this pipeline with three cameras (25 min), every camera lost frames in bursts that the same cameras did not lose without `idle:`, and why is not known; the producer warns at start ([bench](producer-bench.md#three-cameras-gstreamer-against-ffmpeg)) |

**A second stage for the Raspberry Pi's encoder.** It also serves
`capture: gstreamer`, whose pipeline writes MPEG-TS for it. `h264_v4l2m2m` hands
ffmpeg no parameter sets, so ffmpeg's mp4 muxer writes an empty `avcC`
and leaves the samples in Annex B, a file nothing decodes; and it flags
every frame a keyframe, so `frag_keyframe` would make a fragment per
frame and mark each a sync sample. The producer runs that encoder as two
processes: the first writes MPEG-TS, the second reads it and writes
fragmented MP4 with `-c copy` (`-map 0 -c copy -bsf:a:0 aac_adtstoasc`,
then the muxer flags above with `delay_moov`). The TS demuxer's parser finds the parameter
sets and decides the keyframes from the slices, so what comes out is what
`libx264` writes: `avcC` with the SPS, a fragment per `fragment_duration` and per real
keyframe, AAC re-framed for MP4 (`aac_adtstoasc`, which a TS's ADTS
needs). The AAC's configuration is known only once that filter has seen a
packet, and `empty_moov` alone writes the init segment before then, with
an `esds` that has none, which a browser refuses to decode; `delay_moov`
holds the init segment until the first fragment, by when it is known. It
costs a process and no CPU. The live output ([§38.7](#387-live-output)) is
the second stage's, a second `-c copy` output to `pipe:3`. Either stage's stderr is read as
one: the muxer's refusal of an audio codec restarts both with AAC, as it
does the one-stage capture. A first stage whose second ended is interrupted
two seconds later, and the capture starts again.

**A process that failed is ended.** ffmpeg from 7.0 on can hang as it stops
on an error: one of its threads can set the demuxer going again just after
all were told to stop, and the process then reads the camera for ever and
writes nothing. So when ffmpeg refuses the audio or the live output, or
says that one of its threads ended with an error, Shale interrupts it, and
kills it after five seconds, instead of waiting for it to exit.

**Controls worth setting.** A Logitech camera ships with
`exposure_dynamic_framerate: 1` and halves its frame rate in low light to
lengthen the exposure: a source configured at 30 fps records 15 in the
evening, and nothing but the heartbeat's `frame_rate` says so. `0` keeps
the frame rate and lets the picture darken instead, which is what a
recording wants. `power_line_frequency` (1 for 50 Hz, 2 for 60 Hz) stops
the flicker under mains lighting; `focus_automatic_continuous: 0` stops a
camera hunting for focus. `shale producer scan` prints every control a
camera has with its current value ([§38.4](#384-discovery-and-registration)).

**Supervision.** The producer starts each capture process, reads its output,
restarts it with backoff when it exits, and logs its standard error.
**It stops one gracefully:** an interrupt (SIGINT) to the process's own
process group, so both sides of a tier-3 pipeline hear it, and a kill to
the group if it has not ended within 5 seconds. A second stage is sent
nothing and ends at the end of its input, after the first stage flushed
into it. ffmpeg on an interrupt writes its trailer and exits;
`gst-launch -e` sends end-of-stream through the pipeline, which drains the
encoder. That matters on a Pi: a GStreamer pipeline killed mid-stream can
leave the codec wedged (`mmal … timed out`) until a reboot, and every
capture after it fails. The producer itself ends this way on SIGTERM as on
Ctrl-C, and its systemd unit sends the stop to the producer alone
(`KillMode=mixed`), so the captures are not killed beside it. While a
process is down the source's segment is closed as "the camera stopped"
([§15](04-write-path.md#15-partial-laminae)) and the next one starts when
frames return. Ten seconds after a start the producer checks what it is
getting: a keyframe interval above 2 s or a measured rate at the ceiling is
logged as a warning with the source's alias, since either will show up as
early cuts or poor motion quality.

### 38.4 Discovery and registration

`shale producer scan` prints what this host can see, as a configuration
skeleton to edit:

- **USB and CSI cameras**: every `/dev/video*` device with its formats,
  frame sizes, and frame rates (V4L2 enumeration), whether it delivers
  H.264 itself, and its controls with their current values. The `size`
  proposed is the largest of 1080p, 720p, and 480p the camera lists, so
  the skeleton runs as printed, and a camera with
  `exposure_dynamic_framerate` gets it turned off in the skeleton
  ([§38.3](#383-managed-capture)).
- **IP cameras**: ONVIF WS-Discovery on the local network. With credentials,
  each camera's media profiles: stream URL, resolution, frame rate, the
  configured bitrate limit, and the GOP length, which are exactly the values
  the producer would otherwise have to guess.
- **Audio devices**: ALSA capture devices.
- **Encoders**: which encoders ffmpeg on this host can open, in the order
  `auto` tries them ([§38.3](#383-encoding)). A build lists encoders for
  hardware it does not have; only those that open are printed.

`shale producer probe [--sources …]` runs each configured source for 30
seconds and reports sustained frame rate, CPU per stream, SoC temperature,
and which encoder engaged, the way the bench did. It answers "how many
cameras can this host carry", not "what bitrate should they have".

**Registration.** After the host is adopted, the producer makes sure every
source in its configuration exists in its set (`SourceService.Add`,
idempotent by alias). The Control Plane assigns ordinals. Removing a source
from the configuration only stops recording it; erasing the `Source` is an
admin's action, because it ends the source's history.

### 38.5 Choosing the ceiling

`max_bitrate` is a contract ([§12.6](04-write-path.md#126-upload-profile-negotiation)):
the node enforces it, the forecast and the link check assume it. So it has
to be a declared number. What Shale can do is choose that number well, and
the way to do it is **not a one-time probe**. A minute of encoding at start-up
describes one scene at one time of day: the bench measured a constant-quality
encoder spending 8.6 Mbps on sensor noise at night, which says nothing about
the same camera at noon or with a car in view. Instead, `max_bitrate: auto`
is a loop with three parts.

1. **A starting value that needs no measurement.**

   | Source | Starting ceiling |
   |---|---|
   | managed capture | from the mode: 640×480@30 → 1 Mbps, 1280×720@30 → 2 Mbps, 1920×1080@15 → 2.5 Mbps, 1920×1080@30 → 4 Mbps, 2560×1440@30 → 8 Mbps, 3840×2160@30 → 12 Mbps; H.265 × 0.6. The table lives in the producer's configuration and comes from the bench, where hardware H.264 at these rates met its target within 5% |
   | `onvif` | the bitrate limit the camera is configured with ([§38.4](#384-discovery-and-registration)), × 1.05 for the container, plus the audio bitrate: the camera's limit is the encoder's, and the ceiling covers the container |
   | any other pass-through stream | the peak one-second rate over the first 60 s × 1.5, logged as a guess |

2. **A guard that costs no bytes.** A segment that has produced
   `max_bitrate × duration` bytes before its phase boundary is running
   above its ceiling, and is cut at the next keyframe
   ([§38.2](#382-cutting-segments)). After an early cut the producer raises
   that source's ceiling by 25% at its next negotiation, whatever its rate
   control: the stream exceeded what was declared, so the declaration was
   wrong. It is the declaration that moves: the encoder keeps its cap until
   its next start, since an encoder given more would spend more and could
   overrun the raised ceiling as it did the old. A ceiling guessed too low
   therefore costs a few short segments and nothing else.

3. **Starvation, measured by the producer.** A capped-VBR encoder that
   needs more bits than its cap allows sits at the cap and raises its
   quantizer, which is where motion loses detail. Bitrate alone cannot tell
   that apart from a night of sensor noise, which also sits at the cap, so
   the producer looks at the shape of the time spent at the cap, second by
   second:

   | Term | Definition |
   |---|---|
   | second at the cap | a second whose trailing keyframe interval holds at least 95% of what the ceiling allows for that interval. Measured per bare second, every other second would carry an I-frame and look like a spike ([producer bench](producer-bench.md)) |
   | episode | 3 to 60 consecutive seconds at the cap. Shorter is one keyframe's spike; longer is a scene condition (noise, rain, snow, a crowd) that more bits would only spend on noise |
   | starved | at least 50 episodes in a day, while fewer than 10% of the day's seconds were at the cap |

   Both counts travel in the producer's heartbeat ([§38.6](#386-health-and-heartbeats)),
   and the CP adds them up on the `Source`. A day is the 24 hours from the
   first report after the last day ended; the next report starts a new one.
   For a starved source the console **suggests** raising the ceiling by 25%,
   with the hours of the day the episodes fell in, so a person can see
   whether it is traffic or weather. A set with `auto_raise: on` applies the
   suggestion itself, at most once a day: when the source is starved and
   its last raise was at least 24 hours ago. A raise starts a new day, since
   what a source did at its old ceiling says nothing of the new one. The CP
   keeps the raise on the source and moves the set's profile version, so
   the producer negotiates again at its next heartbeat, and from then on
   the CP agrees at least the raised ceiling for as long as `auto_raise` is
   on ([§12.6](04-write-path.md#126-upload-profile-negotiation)): a producer
   that starts again from its starting ceiling keeps the raise, and turning
   `auto_raise` off hands the ceiling back to what the producer proposes.
   The producer re-launches the encoder with the new cap at the next segment
   boundary: the segment closes there as on any cut, what the old process
   writes while it stops is not kept, and the new process's stream opens
   the next segment, a second or two late. The default is off, because the
   episode filter makes the guess good, not certain.

   Only a source the producer encodes with a variable rate is adjusted this
   way, and its heartbeat says which it is: `libx264`, VAAPI, QSV and NVENC
   under `-maxrate`, and GStreamer's `v4l2h264enc`
   ([§38.3](#383-managed-capture)). A CBR source (`h264_v4l2m2m`,
   GStreamer's `x264enc`) is never adjusted this way: it sits at its ceiling
   by definition, and its quality is a choice, not an observation. Nor is a
   stream passed through, whose rate is the camera's encoder's and does not
   follow the ceiling; a command's stream; or a camera a `CameraBinding`
   manages, whose ceiling its published specification pins
   ([camera control plane](camera-control-plane.md)). These are only
   suggested. Ceilings are never lowered automatically. A loose ceiling
   costs only headroom in the link check, and the console suggests lowering
   it when a source never exceeds half of it.

Every step stays inside the `UploadPolicy` cap, the set's
`max_bitrate_total`, and the producer's `uplink` when one is declared: the
sum of the set's ceilings × 1.2, plus the sum once more when the producer's
live policy is `always` ([§39.2](16-relay.md#392-assignment)), must fit it
([§12.2](04-write-path.md#122-resumable-part-uploads)). The producer says
its `uplink` in its heartbeat, and the CP holds a raise to the rule the
producer's own uplink check uses. A raise counts the set's ceilings as its
next negotiation agrees them, every raise already applied included. When a
raise would break one of these, the loop stops and warns instead: the
ceiling stays where it is, the CP logs the limit with what the raise needs
and what the limit allows when it first holds one back, and keeps both on
the source, which the console shows beside the suggestion, with since when.
The raise is applied at the first report after the limit moves. A set
without `auto_raise` is told the same, since a person raising the ceiling
would meet the same limit.

**Cameras that wait.** A catalog's cameras are taken up together or not at
all. The producer keeps the cameras it records, and holds back the new or
changed ones, when any of these refuses them:
- its `uplink`: the managed ceilings × 2.2, recording and live at once;
- its `buffer`: their first segments' RAM;
- the set's `max_bitrate_total`, the upload policy, or the assignment's 500
  cameras;
- a catalog that changed while it was admitted.

It says which, and with what amounts, as an `AdmissionWait` in its heartbeat:
- the reason;
- what admission needs and what it has;
- the cameras waiting;
- the catalog revision;
- since when.

The CP refuses for its own reasons with an `AdmissionWait` attached as the
error's detail, so the producer reports those without reading an error
message. The CP keeps the wait on the producer's status (`shale producer
get`), and the console's Cameras page shows it on the set and on each waiting
camera. The wait ends when they start, or when the catalog changes and
another reason or none applies.

The **segment duration** follows the ceiling, 64 MB ÷ ceiling by default,
and is re-derived when the ceiling changes. Link parameters (`idle_timeout`,
`abandon_timeout`, `allocation_horizon`) are not probed: the defaults suit
LAN and WAN links, and a wireless producer sets a longer idle timeout in its
configuration.

### 38.6 Health and heartbeats

The producer sends `ProducerService.Heartbeat` every
`producer_heartbeat_interval` (30 s): per source its input state (`up`,
`down`, `starting`), frame rate, measured rate over the last minute,
keyframe interval, encoder, its rate control (VBR, CBR, or the camera's
stream copied), restarts, early cuts, the seconds at the
cap and episodes since the last heartbeat ([§38.5](#385-choosing-the-ceiling)),
and whether its scene is dark and its segments skipped ([§38.10](#3810-dark-scenes));
for the host, CPU, temperature, uplink usage, and the `uplink` it declares;
and why cameras its
catalog names wait to start, when they do ([§38.5](#385-choosing-the-ceiling)). Consoles show a camera
that went dark, and the Control Plane's `date_seen` on the `Producer` row
comes from it ([§35.3](12-api.md#353-entities), [§31](09-operations.md#31-observability)).
A producer whose heartbeats have been missing for `producer_down_after`
(90 s, three heartbeats) is shown as down, and so are all of its sources.

**A capture that stalls.** A camera can stop delivering frames for minutes
while the process that reads it keeps running: a USB camera's driver stops
handing frames over, and nothing exits. The laminae of those minutes do not
exist, and the stream may not say so. A capture with a second stage (a
`h264_v4l2m2m` encoder, or GStreamer) remuxes MPEG-TS, and when the frames
come back ffmpeg sees the jump in the timestamps (`timestamp
discontinuity`), rebases them, and writes an fMP4 as continuous as if
nothing had happened: no frame is long, and `frame_gaps` would count
nothing. What follows reads like a storage problem -- the live upload
starves, the node times out, the resume fails and the lamina is finalized
incomplete -- when it was the camera. So the producer measures a capture
against the wall clock, which does not rebase:

- **Quiet.** A capture that has delivered no fragment for 5 s, or two
  keyframe intervals if that is longer, is stalled: logged as a warning
  while it lasts (`capture stalled: the source delivers nothing`), and
  again when it resumes, with how long it was (`capture resumed after
  delivering nothing`). Each one counts in
  `shale.producer.capture_stalls{source}` and its length in
  `shale.producer.capture_stalled_seconds{source}`.
- **What the timestamps hid.** At each fragment the producer compares the
  wall time since the last one with the media time. Wall time past the
  media, beyond the same threshold, is frames that never came and that the
  timestamps no longer show, and it counts in `frame_gaps` and
  `frames_missed` like a long frame does. A stall the timestamps do show
  is the long frame's to count, so nothing counts twice.
- **ffmpeg's own word.** The `timestamp discontinuity` line is a warning
  and counts in `shale.producer.timestamp_discontinuities{source}`, where it
  was one more line at info.
- **The heartbeat.** `up` needs a keyframe within the last 10 s, so a
  stall shows as the input down at the next heartbeat, and the console
  marks the camera `input down`.

A pushed stream ([§38.9](#389-pushed-sources-and-raw-frames)) may pause on purpose, and
has its idle window instead; it is not watched for stalls.

**A link that stalls.** Every connection between a host and the Control
Plane, and between a producer and its relay, carries an HTTP/2 keepalive:
a ping every 10 s, on an idle connection too, answered within 5 s or the
connection is closed and the next call redials. A producer on WiFi sees
its link stall now and then, for tens of seconds, most often when a live
session starts and the tee's bytes join the uploads; without the
keepalive that was a heartbeat timed out at its 10 s deadline and a
connection the server ended a minute later. With it the stall costs one
call and a redial. What the stall does to the bytes themselves is the
uplink's problem ([§38.5](#385-choosing-the-ceiling)): recording is
retained and retried, and live viewers get what the link carries.

### 38.7 Live output

The producer never serves viewers. It keeps one gRPC stream to the relay
the CP assigned it ([§39.2](16-relay.md#392-assignment)), and:

- attaches with the publish token from its `Negotiate` or heartbeat answer,
  and asks `ProducerService.Relay` for a fresh assignment the moment the
  stream breaks;
- on `Start {source}`, tees that source's live fragments (below) into the
  relay stream, the init segment first, beginning at the next key fragment,
  one message per fragment, and stops on `Stop {source}`. The samples are
  the ones it stores, never encoded twice: the video, and the audio as **two tracks**,
  the archive's (the camera's audio as it sends it, or the AAC of
  [§38.3](#383-managed-capture)) and **Opus beside it**, encoded in the
  capture process, because browsers play no audio but Opus over WebRTC
  ([§39.4](16-relay.md#394-viewers)) and HLS players take no Opus. The
  second track costs the audio bitrate once more in the lamina (64 kbps by
  default) and one audio decode and one Opus encode per source, a percent
  or two of a core, whether or not anyone watches; the relay takes the
  Opus and never looks at the other, and a recording plays in an HLS
  player from its AAC. `audio.codec: opus` makes one track do for both, at
  the price of a recording HLS players do not take. A stream the producer
  does not encode, a `command:` source or a `raw:` input, carries whatever
  it carries, and audio in it that is not Opus goes through the **live
  helper**: one `ffmpeg -i pipe:0 -c:v copy -c:a libopus` per watched
  source, fed from the tee, whose output is what the relay gets. It runs
  only while the source is watched, adds about half a second before the
  first frame, and is supervised like a capture process: started again at
  the next keyframe when it exits, and after three exits the bytes go as
  they are, silent for the viewer but alive; a host without ffmpeg sends
  the bytes as they are;
- counts live into its uplink budget ([§38.5](#385-choosing-the-ceiling)):
  every camera once more under the `always` policy, the cameras usually
  watched under `on_demand` ([§39.2](16-relay.md#392-assignment)), since a
  camera on the relay costs its bitrate once more;
- **hands the live to its satellite** where it can
  ([§41.8](18-satellite.md#418-live-fan-out)): a source whose live
  uploads go through the satellite (`upload_via: satellite` or `auto`, the
  upload mode `live`), whose stream needs no live helper (video with Opus
  audio, or none), under `producer.live_feed: auto`, the default. Each live
  request through the satellite says where its live begins
  (`Shale-Live`), past a backlog older than 2 s; the satellite feeds the
  relay from the upload, and the relay stops the producer's tee for that
  source. The tee stays attached and starts again the moment the relay
  hands the source back: a request that goes directly, a satellite that
  fails or stops. The heartbeat says which sources it hands over
  (`UploadReport.live_sources`), which is what the CP gives the satellite
  a feed token for. A camera that needs the helper, a raw input, and every
  source under `live_feed: producer` or `upload_via: direct` stay on the
  tee, as before satellites. Such a source costs its bitrate once on the
  uplink, not twice; its viewers are a `fragment_duration` further behind
  than from the tee, since the upload carries the recording's fragments.
  Where that matters more than the uplink, `live_feed: producer`, or a
  shorter `fragment_duration`.

**The live output.** A frame at the start of a fragment leaves the muxer
with the last one of it, so live that is sent the recording's fragments is
as far behind the camera as they are long. The ffmpeg that muxes a managed
capture therefore writes the packets it has twice: the recording to its
standard output, as it does alone, and live to a pipe of its own, in
fragments of a frame or so (30 ms at most, or one frame when that is
longer). The camera is read once and nothing is encoded twice. The
recording is byte for byte the one it would be without: the same fragments,
the same laminae, the same index. Both begin with the same init segment and
keep the same decode times.

| Source | Live gets |
|---|---|
| `rtsp:`, `v4l2:`, `demo:`, `file:` through ffmpeg | the live output, through ffmpeg's tee muxer |
| `h264_v4l2m2m`, `capture: gstreamer` | the live output, a second output of the second stage ([§38.3](#383-managed-capture)) |
| `command:`, `push`, `raw:` | the stream's own fragments as they come: Shale does not mux them, and a sample is not known before its `moof` is. Write short ones (`-frag_duration 30000`) for a source meant to be watched |
| `extra_output_args`, or an `encoder_options` that speaks to the muxer (`movflags`, `flags`, …) | the recording's fragments: those options would not reach the tee, and the recording is not to change for live's sake |
| `fragment_duration` of 30 ms or less | the recording's fragments, as short already |
| an ffmpeg without the tee muxer, or an input whose packets the tee refuses (MPEG-TS copied in one stage) | the recording's fragments: the capture says so on stderr, is started again at once without a live output, logs a warning and does not ask again until the producer restarts |
| a capture that does not keep running with a live output, whatever the reason: one that recorded nothing, or three in a row that ended within a minute | the recording's fragments, for one run: the next start goes without a live output, with a warning, and the one after asks for it again. An input ffmpeg could not open, a camera that is away, does not count |
| live handed to a satellite, below | the recording's fragments, read out of the upload |

Measured from a synthetic RTSP camera at 25 fps beginning to send a frame
to a WHEP viewer having all of it, everything on one host: a median of
81 ms, two frames, whether what is recorded is in fragments of 200 ms or of
a second; it was 241 ms and 1,004 ms. One of the two frames is the
muxer's, which knows a sample's duration when the next one comes. The boxes
of the shorter fragments cost the uplink about 60 kbit/s a camera with
sound (8 KB/s, 30 fragments a second), and nothing in the store.

**Live never holds the recording.** The live pipe is always read, whoever
watches and whatever takes it on: more than 8 MiB unread there ends live's
stream, with a warning, and not the process. What the relay does not take
in time is dropped, per source: beyond 128 fragments or 8 MiB waiting, or
once a fragment has waited 2 s.
After a drop nothing of that source is sent until its next key fragment,
since a picture with a hole in it does not decode before that; live is what
is new, and the recording has the rest. A live output that ends before its
capture hands live back to the recording's fragments, from the first key
fragment it had not sent.

A camera meant to be watched live records H.264 Main or High profile, which
browsers play without transcoding. Its audio is recorded as the camera
sends it, with the Opus track beside it, so it plays live with sound and
in an HLS player alike ([§39.3](16-relay.md#393-from-the-producer)).

### 38.8 What the producer does not do

- Decode, encode, or look inside a frame. The capture process does that,
  and so does the live helper, another ffmpeg ([§38.7](#387-live-output)).
- Serve viewers. Live viewing goes through the relay
  ([§38.7](#387-live-output)), never through the producer's own uplink to
  each viewer.
- Control cameras: no PTZ, no exposure, no motion detection. A system that
  needs them sits beside the producer and reads recordings through the
  `Timeline` ([§17](05-read-path.md#17-read-path)) or watches live through
  the relay.

### 38.9 Pushed sources and raw frames

A pushed source (`input: push`) is written to the producer by a process on
the host, at the listener `producer.push` names: `unix:/run/shale/push.sock`,
or `tcp://127.0.0.1:7450` for a writer in a container. The contract is the
node's upload ([§12.2](04-write-path.md#122-resumable-part-uploads)), one
per source, that never completes while the source runs:

```text
PUT  /sources/<alias>/frames   Upload-Offset: o   Upload-Complete: ?0 | ?1
                               body = the stream from o (Content-Length, or chunked)
       → 204  Upload-Offset: cur   taken up to cur
       → 409  Upload-Offset: cur   o is not cur, or a request is already open
HEAD /sources/<alias>/frames   → Upload-Offset: cur, Upload-Complete: ?0 | ?1
```

- The offset counts the bytes of the stream the producer has taken. A
  writer keeps what is above the last `204` and, after a disconnect, asks
  `HEAD` and sends from there; a request at any other offset is refused
  with the right one. One request is open per source at a time.
- `?0` is the normal state: the stream goes on in the next request. `?1`
  ends the stream: the open segment is cut at once (`Stopped`), the
  offset returns to zero, and the next request begins a new stream.
- A request with no bytes for `push_idle` (30 s) is answered `204` and
  ended, and a stream with no bytes for that long closes its open segment
  as stopped; both stay open for the next bytes. A sensor that reports
  nothing for a while does not hold a lamina open, and its next record
  starts the next one.
- What the bytes are is the source's `kind` in the producer's
  configuration; the request does not say. `mp4`, the default, is the
  contract of [§38.1](#381-inputs), cut at keyframes like a capture's
  stdout. `raw` is frames:

```text
frame = kind (1) | timestamp (8, unix ns, big-endian; 0 = none) | length (4, big-endian) | bytes
kind   0  data     a lamina may be cut before this frame
       1  prefix   kept, and prepended to every lamina that starts after it;
                   replaced by the next prefix frame
```

This is the shape the producer reads a camera's own stream into
([§38.2](#382-cutting-segments)): a prefix frame is what the init segment
is, a data frame boundary what a key fragment is, the timestamp what the
stream's own clock is, and the producer knows one shape after its reader.
The schedule stays the producer's, as for a camera: the staggered phase, the
epoch rule and the early cut past `max_bitrate × duration`
([§38.2](#382-cutting-segments), [§25](07-storage-node.md#25-lamina-size)),
with the cut moved to the next frame boundary. A raw source declares
`max_bitrate`, since there is no camera mode to guess it from, and a
stream under about 0.28 Mbps makes a small lamina every quarter epoch, so
low-rate records belong multiplexed into one source.

- Data times are the frames' timestamps when the writer gives them,
  arrival otherwise ([§10](02-data-model.md#10-time-semantics)). A writer
  flushing what it kept while offline lands its records with their own
  times, within `max_backlog_age`. `date_ended` is the next lamina's
  first frame, or the last frame when the stream ended.
- Only the bytes between the frame headers are stored: a lamina is the
  prefix followed by whole records, and a reader that knows the format
  reads it as a file. An incomplete lamina
  ([§15](04-write-path.md#15-partial-laminae)) ends in whole records plus
  at most one torn one.
- What the bytes are is the source's `content_type`
  ([§7](02-data-model.md#7-source-set-zone-epoch)): a raw source's
  configuration names it (`content_type: application/x-mcap`), the
  producer proposes it when it negotiates, and the CP keeps it unless a
  person set another. A stream source is `video/mp4`; a raw source with
  no name is `application/octet-stream`.
- No live output ([§38.7](#387-live-output)): a raw source has nothing a
  relay could show. The producer says at negotiation which of its sources
  it can show (`live_capable`: a stream it reads, not frames it takes),
  and `Live` and the publish token go by that rather than by the content
  type, which a writer can call anything ([§39.3](16-relay.md#393-from-the-producer)).
- A self-delimiting format needs one frame per record and one prefix
  frame per header. For MCAP: the magic, the Header and every Schema and
  Channel so far go in the prefix frame, resent whole when a channel is
  added; one Chunk record makes a data frame; a lamina lacks a Footer,
  which MCAP's stream readers accept.

`shale producer push [--to ADDR] ALIAS [FILE]` is the reference writer: it
sends a file, or stdin, in requests of a part each, resumes from `HEAD`,
and completes the stream at the end (`--open` leaves it open). A pushed
source is not probed ([§38.4](#384-discovery-and-registration)); whatever
pushes it is not the producer's process.

### 38.10 Dark scenes

A camera without infrared sees nothing once the lights are off, and in an
office or a lab ten dark minutes mean everybody left and forgot the
camera. Storing that video is cost without a reader: the night is most of
the day. A source with `idle:` skips it.

```yaml
producer:
  sources:
    - alias: bench
      input: v4l2:/dev/video0
      format: mjpeg
      size: 1280x720
      fps: 30
      idle:
        dark_after: 10m      # this long dark, and the segments are skipped
        threshold: 0.10      # a pixel is dark at or below this luma (0..1)
```

- **Lit: everything is stored**, as without `idle:`. There is no motion
  gating: a lit, static scene is stored.
- **Dark for `dark_after`: storing stops.** Capture goes on, so live
  viewing works and the measurement runs; the segments that open while
  the scene is dark are held in RAM and, at their close, skipped instead
  of uploaded. The CP is told (`LaminaService.Skip`): the lamina becomes
  `SKIPPED` with the span and the reason, and the timeline shows the span
  as a `DARK` gap ([§19](05-read-path.md#19-reader-semantics)), not
  `NOT_RECEIVED`, so a camera nobody is watching is told from a camera
  that died. Skipping is not failing: nothing is `LOST`, no attempt is
  reported, and the row leaves with row retention
  ([§20.4](06-retention-gc.md#204-row-retention)).
- **Lit again: storing resumes at once**, with the segment that is open,
  so up to one segment of what came before the light is stored with it:
  the pre-roll costs nothing, the producer held the segment anyway. The
  next dark spell starts the clock again. Brightness alone decides: the
  lights coming on, a torch, a door opening are all lit frames, and a
  webcam cannot see motion in the dark anyway.
- **What measures it** is the capture's own ffmpeg: a one-frame-per-second
  branch of the video runs through `blackframe` (98 % of the pixels at or
  below `threshold`) into nothing, `-vf split[v][m];[m]fps=1,blackframe,nullsink;[v]null`,
  and it prints a line per dark second on stderr, which the producer reads
  like every other line the process writes. The process runs at info
  level for that, and the lines ffmpeg prints about its inputs and
  outputs are dropped from the log. A second without a line is lit.
  Under `capture: gstreamer` there is no blackframe: the pipeline sends
  one picture a second, grey and 160 pixels wide, to a pipe of its own
  (fd 3), and the producer counts its pixels at or below `threshold`, 98 %
  of them for a dark second, as blackframe does on the full picture
  ([§38.3](#383-managed-capture)). On the Pi that measuring branch has
  cost the recording frames, and it is not recommended there until the
  measure is taken outside the capture pipeline. Only
  a source the producer encodes can be measured: a copied stream
  (`format: h264`, `encoder: copy`) is never decoded, and `idle:` on one
  is refused. An `extra_output_args` with its own `-vf` replaces the
  measuring branch, and the scene is never dark.
- **What it does not do.** A covered lens is dark too; live view is the
  tell. A camera whose exposure stretches in low light halves its frame
  rate before the scene is dark, which is `controls:`
  ([§38.3](#383-managed-capture)), and the encoder keeps running at its
  rate while dark: lowering it needs a restart both ways and is not done.
- **What shows.** The heartbeat's `dark` per source
  ([§38.6](#386-health-and-heartbeats)), `shale.producer.dark{source}`
  and `shale.producer.segments{outcome=skipped}` on the producer,
  `shale.cp.laminae_skipped{reason}` on the CP
  ([§31](09-operations.md#31-observability)), and the log at the two
  transitions: `dark: storing suspended` and `lit: storing resumed`.
