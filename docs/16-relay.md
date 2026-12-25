# Shale — Relay

## 39. Relay

The Relay is the live path: it takes a producer's streams and fans them out
to viewers over WebRTC. It exists so that nobody watches a camera *through
the producer*, which is a small machine on a small uplink, and so that live
viewing and recording never share a path. The Relay holds no state, reads no
lamina, and is never between a producer and a Storage Node
([§1](01-overview.md#1-what-shale-is-for)).

```text
                     ┌──────────── Control Plane ────────────┐
                     │  assigns a relay to each producer      │
                     │  signs publish tokens and view tokens  │
                     └───────┬───────────────────────┬────────┘
                             │                       │
        the same fragments   ▼                       ▼
Producer ──────────────► Relay ═══ WebRTC ═══► viewers: people (a browser)
   │      gRPC stream, at all        WHEP           and Reader hosts
   │      times or on demand
   └──────────────────► Storage Node   (recording, unchanged, §12)
```

### 39.1 What it is

- A **host** like a Storage Node: `shale serve relay --cp <url>`, adopted by
  an operator, holding a certificate the CP issues and renews
  ([§33.4](10-security.md#334-joining-and-adoption)). It is a global entity
  (`Relay`, domain 24) and talks to the cluster API for heartbeats and the
  key set.
- It knows nothing about tenants, sites, or people. Like a Storage Node it
  trusts one thing: a CP signature on a token
  ([§33.2](10-security.md#332-access-tokens)). A producer presents a
  **publish token**, a viewer a **view token**.
- It moves bytes and re-packetizes them. Nothing is transcoded here. The
  one transcode in the whole system is audio to Opus, because browsers
  play no other audio over WebRTC ([§39.4](#394-viewers)), and the producer
  does it on its side, as a second audio track its capture writes beside
  the archive's ([§38.7](15-producer.md#387-live-output)).
- Two or more relays are the normal case. Each producer is assigned one
  ([§39.2](#392-assignment)), so a whole set is always on one relay.

### 39.2 Assignment

The CP assigns every producer a relay and records it on the `Producer` row.
The assignment is **sticky**: it changes only when the relay is down, when
an operator moves the producer, or when a relay is erased; and, for a
producer with a satellite, when its satellite cannot reach the relay and
can reach another.

- **Which relay.** A `Site` may carry a `relay_selector`, a set of labels
  (e.g. `region: seoul`). Relays carry `labels`. A producer gets a relay
  whose labels match its site's selector, and any relay when the site has
  none. Among the candidates the CP takes the one with the least attached
  bitrate (the sum of its producers' `max_bitrate_total`s), so load spreads
  without a scheduler.
- **With a satellite** ([§41.2](18-satellite.md#412-assignment)), the relay
  is also one the satellite says it can reach: its labels match the
  satellite's `relay_selector` as well as the site's. When none does, the
  site's rule alone decides, the producer feeds the relay itself, and its
  row says so (`unfed`). A producer an operator moved (`shale relay
  assign`) is left where it was put until that relay is down or its
  satellite changes.
- **How the producer learns it.** The `Negotiate` answer and every
  `ProducerService.Heartbeat` answer carry the current assignment: the
  relay's endpoints from the address resolver
  ([§34.10](11-deployment.md#3410-node-addresses)) and a **publish token**.
  `ProducerService.Relay` asks for it on demand, which a producer does the
  moment its relay connection breaks.
- **Live policy.** The `Producer` row carries `live`: **`always`**, the
  default, has the relay start every source of the producer the moment it
  attaches and stop none, so the relay holds each camera's recent window
  ([§39.4](#394-viewers)) whether or not anyone watches; **`on_demand`**
  starts a source when a viewer arrives and stops it `relay_idle_stop`
  after the last one leaves, for a producer whose uplink cannot carry its
  cameras twice ([§38.5](15-producer.md#385-choosing-the-ceiling)). The CP
  writes the policy into the publish token, which is how the relay learns
  it without asking ([§39.7](#397-security)), and into the assignment, so
  a producer whose policy changed attaches again within a heartbeat. A
  tenant admin sets it with `shale producer patch`, with the row's
  `date_updated` as any patch takes it:

  ```sh
  V=$(shale producer get -o json @acme/lobby-pi | jq -r .dateUpdated)
  shale producer patch @acme/lobby-pi "{\"live\":\"LIVE_POLICY_ON_DEMAND\",\"date_updated\":\"$V\"}"
  ```
- **Relay down.** A relay heartbeats every `relay.heartbeat_interval`
  (2 s) and is **down** once the CP has not heard it for
  `control.relay_down_after` (6 s): three heartbeats in a row that did not
  arrive, where one late or lost one moves nobody. That is far shorter
  than a Storage Node's `node_down_after` (30 s,
  [§27](09-operations.md#27-node--device--sink-health-and-quarantine)),
  because a relay holds nothing and a viewer is waiting on it, while a
  node that is wrongly held down costs reads and placement. From then on
  `Live` stops naming the relay and the CP reassigns each of its producers
  when it next asks. A producer whose stream broke asks every second for
  a minute, so it attaches to the new relay within a second of the CP
  holding the old one down; one whose stream is intact asks at its
  heartbeat. Viewers follow by asking `Live` again
  ([§39.4](#394-viewers)). Recording is untouched throughout.

  The two values go together: a deployment whose relays reach the CP
  over a slow or lossy link raises both, keeping `relay_down_after` at
  three heartbeats or more, and the viewer's wait grows by as much.
  A relay held down while it is up, because the CP did not hear it, is up
  again from its next heartbeat, with nothing to repair. Producers that
  asked in the meantime were moved and stay where they were moved, since
  the assignment is sticky; the relay takes producers again as any other
  does. A viewer still on it keeps its session but no longer gets the
  moved producer's cameras, and asks `Live` again to find them.

### 39.3 From the producer

The producer dials the relay, never the other way round: producers sit
behind NAT and relays are servers. It keeps **one gRPC stream** to its relay
for as long as it runs (`RelayIngest.Attach`,
[§35.8](12-api.md#358-relay-ingest-and-whep)):

```text
Producer  Hello {publish token}          aud = relay, the producer's sources, its live policy
Relay     Start {source}                 at once under `always`; when someone watches, on demand
Producer  Data {source, bytes, t1, t2} ... fragments of a frame or so, Opus among their audio
Relay     Stop {source}                  on demand only: nobody has watched for relay_idle_stop
```

- **Start and Stop follow the policy** ([§39.2](#392-assignment)). Under
  `always` the relay says `Start` for every source the token names as soon
  as it has welcomed the producer, and never `Stop`: the producer's uplink
  carries its cameras twice, once to the store and once to the relay, and
  the relay has every camera's recent window at all times. Under
  `on_demand` no viewer means no bytes: when a viewer arrives the relay
  sends `Start`, the producer begins at the next keyframe so the first
  bytes are playable, and when the last viewer leaves the relay waits
  `relay_idle_stop` (10 s), which absorbs a page reload, then sends
  `Stop`.
- **The same samples.** The producer sends the source's live fragments, the
  init segment first and then one message per fragment. They are a frame or
  so long, whatever the recording's are
  ([§38.7](15-producer.md#387-live-output)), or, from a source without a
  live output or from a satellite, the recording's own. The relay is told
  neither and needs to know neither: a fragment is a fragment, so a producer
  that predates the live output and a relay that does work with newer ones,
  in either order. What is in them is what goes into the lamina, never
  encoded twice: the video, the archive's audio, and the
  Opus track its capture writes beside it for this purpose
  ([§38.7](15-producer.md#387-live-output)). The relay takes the samples
  out of each fragment for WebRTC, with the parameter sets from the init
  segment in front of every keyframe; fragments the tee dropped for a
  slow relay, up to the next key fragment, are skipped fragment numbers
  (`mfhd`), which the relay sees. Only a stream the producer
  does not encode is remuxed on its way, by the live helper, when its audio
  is not Opus. On the uplink it costs a camera's bitrate on top of
  recording, every camera under `always` and the watched ones on demand,
  and the uplink budget of [§38.5](15-producer.md#385-choosing-the-ceiling)
  counts it.
- **Timed.** Each `Data` says, on the producer's clock, when the producer
  had the payload (`date_read`, t1: from its capture, or from the live helper)
  and when it handed it to the stream (`date_sent`, t2); the relay notes when
  it came off the stream (t3). From them it measures the producer's queue,
  `shale.relay.producer_queue_ms` (t2 − t1), and the uplink,
  `shale.relay.uplink_ms` (t3 − t2): the stream's buffers, the producer's
  Wi‑Fi and the network, which nothing on the producer can see. Both carry
  `producer`, the producer host's actor, so a host on Wi‑Fi is told from
  one on a wire. The uplink
  is read across two clocks, so both hosts keep NTP; a payload that arrives
  before it was sent is counted in `shale.relay.uplink_skewed` instead. A
  producer that predates the stamps sends neither, and is not measured.
- **Codecs for live.** A camera that will be watched live should record
  H.264 Main or High profile, which every browser plays; the relay serves
  H.265 only to a viewer whose offer includes it and refuses the others.
  Audio arrives as Opus either way: as the track the producer's capture
  writes beside the archive's, as the only track (`audio.codec: opus`), or
  from the live helper for a stream the producer did not encode. The relay
  takes the Opus stream the tables name and ignores any other audio, and
  follows the tables of whatever it is sent, so the helper's stream need
  not share the camera's PIDs.
- **No keyframe on request.** A viewer joining mid-stream cannot make the
  encoder produce a keyframe (ffmpeg gives no way to), so the relay keeps
  the current group of pictures in memory instead ([§39.4](#394-viewers)).
  A keyframe is of no use without its parameter sets, and an encoder may
  write those once and never again ([§38.2](15-producer.md#382-segments)):
  the producer puts the last ones it saw in front of the keyframe an
  attachment starts at, and the relay keeps the last ones it saw and puts
  them in front of any keyframe that arrives without, across
  re-attachments — so what a joining viewer gets first decodes.
- The publish token lives `publish_token_ttl` (24 h) and is checked at
  `Hello`. A producer re-attaching after that asks the CP for a fresh one.

**A second kind of feeder: the satellite.** A producer whose live uploads
go through a satellite may hand it the live of its sources
([§41.8](18-satellite.md#418-live-fan-out)); the satellite then feeds the
relay from the upload, and the producer's uplink carries the stream once.
It keeps one stream per such producer, the producer's own protocol, with
two differences:

```text
Satellite Hello {feed token}             op feed, aud = relay, the producer as actor, the sources it handed over, the satellite as feeder
Satellite Feed {sources}                 those it feeds now: whose live upload passes through it
Relay     Start {source} / Stop {source} as to a producer
Satellite Data {source, bytes, t1, t2}   the fragments it reads out of the upload
```

- **Who.** A feed token is the CP's, in the satellite's heartbeat answer:
  the producer's publish token in all but its operation (`feed`), the
  sources (only those the producer handed over that its own token names)
  and `feeder`, the satellite. The relay takes it only from the host whose
  client certificate names that satellite and verifies against the CA
  ([§39.7](#397-security)), and only for the sources it names. A relay that
  predates satellites refuses the operation, and the CP gives no satellite
  a feed token for a relay that does not say, in its heartbeat, that it
  takes satellites: such a relay never sees one.
- **One feeder.** A source has one feeder at a time. Every stream whose
  token names a source is one of its publishers; the feeder is a satellite
  that feeds it, the last to say so in a `Feed`, else the producer's own
  stream, the last one authorized. A fresh `Hello` of the producer's, which
  every heartbeat brings, takes nothing from a satellite. A publisher whose
  capture grant is older than the source's is not elected, so a satellite
  whose token lags a new capture leaves the source to the producer's stream
  until its token catches up. When the feeder changes, the one that fed is
  told `Stop` and the new one `Start`, if the source is started; it begins
  at its next key fragment with the init segment in front, as at any
  `Start`, and what a publisher that is not the feeder sends is dropped.
- **Handoffs.** The satellite says it feeds a source when its live upload
  passes through it, and stops saying so when the upload breaks, at once,
  or when no lamina follows for 3 s: the source goes back to the
  producer's stream, started. A satellite's stream that ends hands its
  sources back the same moment. A viewer waits at most for the next
  keyframe either way.
- **Capture control stays the producer's.** A satellite sends no `Reset`;
  the producer's own stream still does, and the relay takes it while a
  satellite feeds the source.
- **Timed** as the producer's: `date_read` is when the satellite had the
  whole fragment, and `producer_queue_ms` and `uplink_ms` carry the
  satellite's actor, its own queue and its own link.

### 39.4 Viewers

A viewer is a person in a browser or a system such as a monitoring wall.
The contract is the same for both; only how they prove themselves to the
tenant API differs: a person signs in, a system is a Reader host with a
certificate ([§33.1](10-security.md#331-trust-model)).

```text
1. Viewer   SetService.Live {set}   or   SourceService.Live {source}
2. CP       per source: relay endpoints (address resolver), view token,
            WHEP URL; every source of a set on the same relay
3. Viewer   POST <relay>/whep/<source>   Content-Type: application/sdp
            Authorization: Shale <view token>      body: SDP offer
   Relay    201, Location: /whep/<session>, body: SDP answer
4. Viewer   plays; before the token expires, SetService.Live again and
            PATCH <relay>/whep/<session>   Authorization: Shale <fresh token>
   Relay    204: the session now ends with the fresh token
5. Viewer   DELETE <relay>/whep/<session> when done
```

- **WHEP** is the IETF WebRTC egress protocol, so any WHEP-capable player
  works, and a browser needs no Shale code beyond the `Live` call.
- The **view token** is an access token with `op = view`: `aud` is the
  relay, it names one source and the actor, and it lives `view_token_ttl`
  (1 h). The relay ends a session when its token expires, so a viewer still
  watching calls `Live` again before then and **renews** the session: a
  `PATCH` of the session with the fresh token and no body, answered 204,
  moves the session's end to the fresh token's, and the picture does not
  stop. The token has to name the session's source and its actor, or the
  answer is 403; a session already gone is 404, and the viewer opens a new
  one, as one does against a relay that answers `PATCH` with 404 because it
  predates renewal. WHEP's own `PATCH` carries an ICE fragment; this one
  carries no body and is Shale's. The console renews a minute ahead
  (§40). The wall and site membership decide who gets one
  ([§33.1](10-security.md#331-trust-model)). One an app asked for on a
  person's behalf names the app as `delegator` too and lives minutes
  ([§33.8](10-security.md#338-viewing-on-a-persons-behalf)); the relay
  logs it beside the actor when a session opens, and it grants nothing.
- **Instant start.** The relay keeps, per active source, every sample since
  the last keyframe (at most one keyframe interval, about a megabyte at
  4 Mbps). A joining viewer receives that keyframe, with the parameter
  sets in front of it, at once, and starts within a fraction of a second
  instead of waiting for the next keyframe. The rest of the group of
  pictures follows **faster than real time**, and what the camera sends
  meanwhile queues behind it, until the viewer has caught up with the live
  edge and gets what comes as every viewer does. Each frame follows the one
  before by its duration over twelve or its bytes at 16 Mbit/s, whichever
  is longer, and never by more than a third of its duration: a quiet
  scene's group, small frames mostly, at twelve times real time, a busy
  one held to 16 Mbit/s on the viewer's link and to three times real time
  at the least. The group is as old as its keyframe: two seconds behind,
  the most a keyframe interval of two seconds leaves, is under a second to
  catch up; the twelve a smart codec measured between a C420's keyframes
  (#244) took six at three times real time and take about one now.
  It gets nothing before its connection is up, and every frame of the
  group and after it once, in order, never a frame twice or out of order,
  either of which breaks the picture until the next keyframe; the sound
  starts at the live edge. Sent at once, as the group used to be, it was
  a megabyte in milliseconds, more than a socket's receive buffer of the
  kernel's default size (208 kB) holds: a hundred viewers joining at once
  lost thousands of packets, and a wall of eight up to three frames a
  run. Measured by WHEP viewers on a wall of eight cameras through one
  relay, `Live` to the first frame that decodes on its own: 10 to 36 ms,
  a median of 16 to 26; to the live edge half a second after that, and
  no frame broken. A hundred viewers of a 4 Mbps camera joining at once:
  the first frame a median of 240 to 365 ms after the offer, the live
  edge about a second after it, no packet lost for good and no frame
  broken, where the group sent at once lost 3,700 to 8,400 packets and
  broke 10 to 50 frames.
- **Lost packets** are sent again. The answer offers `nack` feedback (and
  RTX) for the video, and the relay keeps each viewer's last 512 video
  packets, about 1.2 s at 4 Mbps and 400 ms of a group caught up at
  16 Mbit/s, to send again the ones a viewer's NACK names. A PLI or
  a FIR, a viewer's ask for a keyframe, is read and not acted on: the
  relay cannot have the camera make one, and sending the group again
  would put frames already sent back into the stream. What NACKs could
  not mend, the next keyframe does, at most a keyframe interval later.
  The history costs about a megabyte a viewer ([§39.5](#395-capacity)).
  Measured by a viewer that loses one video packet in 25 on arrival: every
  frame came whole, where without the responder about one in twenty
  broke.
- **Paced.** A producer's live fragments are a frame or so, which goes on as
  it comes. One that sends the recording's, or a satellite, sends up to
  `fragment_duration` of frames at a time (200 ms by default), and the relay
  sends each sample to the viewers when its
  timestamp says, not the fragment's frames at once. A burst every half
  second made a browser's jitter buffer, which starts small, stall at the
  fragments' pace until it had grown to a fragment: the picture stopped and
  went, worst right after joining. The clock is set by the first sample
  sent; a sample more than 100 ms late goes at once and the clock keeps its
  pace from there, and a jump of more than 3 s starts it over. With nobody
  watching nothing is paced. Measured by a WHEP viewer, arrival minus
  timestamp spread over 468 ms unpaced and 2 ms paced. A clock moved late
  would otherwise stay there, what follows on time waiting as long as the
  late one was late and every viewer that much further behind; measured,
  one uplink hiccup of about 200 ms left three viewers about 210 ms
  further behind for the 25 minutes they watched (#244). So when even a
  fragment's earliest sample would wait, the clock is behind the arrivals
  and comes back: by a fifth of the fragment's span at most, so the
  viewers get frames at most a quarter faster than real time until it is
  back, never in a burst. The same brings back a clock that a camera's
  running fast pulls ahead. `shale.relay.pace_delay_ms` is how long each
  fragment's earliest sample waits past the fragment's arrival,
  `shale.relay.pace_resets{why}` counts the moves, and
  `shale.relay.pace_recovered_ms` how far the clock was brought back.
- **Timed frames.** A viewer that opens its session with `?timing=1` gets,
  inside every video access unit before its first slice, an SEI message
  (user data unregistered, UUID `8f0a5b63-4e1c-4d2f-9a6e-5368616c6554`) a
  decoder skips: a version byte (1) and six big-endian int64s, the frame's
  decode time on the stream's clock in nanoseconds, which names it, then t1
  to t4 in Unix nanoseconds, zero where unknown. t1 and t2 are the
  producer's ([§39.3](#393-from-the-producer)), t3 when the fragment came
  here, t4 when this viewer was sent the frame. For every viewer, timed or
  not, t4 − t3 is `shale.relay.hold_ms`, by `path`: `paced`, a frame sent
  at its time, and `catch_up`, one of the group of pictures a joining
  viewer is handed, as old as the keyframe it starts from. The viewer reads the SEI from the encoded frame (an encoded
  transform), notes when it had the frame (t5) and showed it (t6, both
  from `requestVideoFrameCallback`), and reports what only it can see,
  `POST /whep/<session>/timing` with its view token, a list of frames each
  with `network` (t5 − t4), `playout` (t6 − t5) and `total` (t6 − t1) in
  milliseconds: `shale.relay.viewer_network_ms`, `viewer_playout_ms` and
  `viewer_total_ms`. The answer is when the relay received the report and
  replied, in Unix milliseconds on its clock, which the viewer measures its
  own against as NTP does, so a browser's clock need not be right; network
  and total are read with that offset, and one that comes out a little
  below zero by its error is recorded as zero. A report holds at most 3600
  frames, and a span past a minute is dropped as not live.
- **The recent window.** Nothing is read from a Storage Node before it
  commits ([§17](05-read-path.md#17-read-path)), so the one stretch of a
  camera nobody can read is the open lamina's, and that is what the relay
  keeps: per source, the last `rewind_seconds` of the fragments as the
  producer sent them, where `rewind_seconds` is what the publish token
  says ([§33.2](10-security.md#332-access-tokens)) and the CP sized it
  from the longest segment duration among the producer's sources plus
  15 s for the last part and the commit, so the window always reaches
  back past the end of the last lamina a Storage Node can serve. It is not
  a setting: at 2 Mbps and the default 64 MB target that is 256 s + 15 s,
  at a 4 MiB target 17 s + 15 s, and in bytes always about one lamina.

  ```text
  GET <relay>/recent/<source>?since=<seconds>   Authorization: Shale <view token>
      → 200  Content-Type: video/mp4
             Shale-Recent-Start: <when the first keyframe came, RFC 3339>
             Shale-Recent-Seconds: <how long the window from it is>
      → 404  nothing kept yet
  ```

  The answer is one fragmented MP4 in the shape of a lamina: the init
  segment first, then the fragments from the oldest key fragment kept, or
  from the oldest that came within `since` seconds, without the index a
  closed lamina ends with; a browser's Media Source Extensions take it as
  it is, and so does ffmpeg. It is a snapshot, not a stream: a viewer
  plays it, then joins live over WHEP, or asks again. The same encoder
  wrote it and the laminae, so the decode times run on across them, and a
  player that has the laminae from `Timeline` and this blob has the camera
  from the archive to now with nothing between. `Live` hands out the URL as
  `recent_url` beside `whep_url`, good for the same view token. The relay
  never grows into a playback server: what is older than the window is the
  Storage Nodes' to serve, as it is today.

  What was never sent is not in it: under `on_demand` the window fills
  from the first viewer on. A fragment the producer dropped for a slow
  relay, or a stream that broke, leaves a tear, which the relay sees as a
  skipped fragment number, and the window is handed out from the next key
  fragment after the last tear, never across one. A relay that
  restarts, or a producer that attaches again, begins an empty window.
- **Latency** is the producer's pipe, one TCP hop, and the browser's jitter
  buffer: one to two seconds glass to glass. Enough for CCTV. If a wireless
  producer ever needs less, the producer-to-relay hop can move to QUIC
  without touching the viewer side.
- **NAT.** The relay offers host candidates and, when configured, STUN and
  TURN (`ice`, [§36.1](13-configuration.md#361-configuration-reference)).
  Inside one network no configuration is needed; viewers on the internet
  need a reachable relay or a TURN server.
- **Limits.** `max_viewers` per relay (500) and `viewers_per_actor` (16,
  from the token's actor), like a node's read sessions
  ([§17.4](05-read-path.md#174-read-locality-and-parallelism)).
- **Browsers.** A browser trusts the public CAs, not the shale CA, and a
  page's `fetch` to a certificate it does not trust fails without a word.
  So the WHEP listener, which serves `/whep/` and `/recent/` both, can
  serve an **external certificate** instead of the host's
  (`whep_cert_file`, `whep_key_file`, e.g. Let's Encrypt from cert-manager
  mounted as files), read again when the files change, so a renewal needs
  no restart ([§33.5](10-security.md#335-tls)). `whep_advertise` names the
  listener as that certificate does, a host or host:port, and the CP hands
  a name out as it is rather than through the address resolver
  ([§34.10](11-deployment.md#3410-node-addresses)): `Live` answers
  `https://live.example.com:7441/whep/<source>`. Ingest keeps the host
  certificate and its own address, since producers verify it against the
  shale CA ([§39.7](#397-security)).
- **Cross-origin.** The console is on another origin than the relay. The
  WHEP listener answers any origin, as the data plane does
  ([§40.5](17-console.md#405-playback)): the view token is the credential,
  not a cookie. The preflight allows `Authorization` and `Content-Type`,
  and a `POST` exposes `Location` and `Link`, so a page can end its
  session; `/recent/` exposes `Shale-Recent-Start` and
  `Shale-Recent-Seconds`.

Watching a set of eight cameras is eight WHEP sessions to one relay. That
is cheap for a browser and shares one ICE path. A single session carrying
several tracks is a later optimization, not part of the first relay.

### 39.5 Capacity

A relay does no encoding. Its cost is packetization and encryption, so its
limit is egress and viewer count:

```text
egress   = Σ over watched sources of (viewers × bitrate)
example  = 100 viewers × 4 Mbps = 400 Mbps, a fraction of one 10 GbE port
```

Hundreds of viewers per relay are ordinary. Measured with the relay, the
producer and a hundred WebRTC viewers in one process, on one camera of
4 Mbps: 402 to 420 Mbps out, every viewer at the camera's rate, no packet
lost over 15 s and no viewer more than 172 ms without one. A relay per site is the usual
shape, both for the labels in [§39.2](#392-assignment) and so that a
site's viewers and producers share a network.

Memory is the recent windows ([§39.4](#394-viewers)): per source, its
bitrate × its window, which is about one lamina, 64 MB at the default
target; sixteen cameras are a gigabyte. `rewind_budget` (1 GiB) bounds
what the windows hold together: over it, the largest window loses its
oldest bytes, so a relay never grows past what it was given, and its
heartbeat reports both numbers (`rewind_bytes`, `rewind_budget`). The CP
passes over a relay whose windows are at their budget when another fits
([§39.2](#392-assignment)), and takes it only when there is no other.

Beside the windows, each viewer holds its NACK history, its last 512
video packets in buffers of the MTU ([§39.4](#394-viewers)): about a
megabyte, measured as 100 MB more heap for those hundred viewers, so
500 MB at `max_viewers`.

What the **first relay leaves out**: relay-to-relay cascades for one camera
watched from many regions, a lower-resolution sub-stream for viewers on
poor links (many IP cameras produce one; the producer could forward it),
multi-track sessions, and playing recordings through the relay. Recordings
are read from Storage Nodes as they are today
([§17](05-read-path.md#17-read-path)); the relay serves the one stretch
they cannot, the open lamina's.

### 39.6 Failures

| Failure | Effect | Recovery |
|---|---|---|
| Relay process restarts | every session and attachment drops; the relay has no state to recover, and the recent windows start empty. A stopping relay is graceful for two seconds, then ends what is still open, so an attached producer never keeps a dying relay alive | producers re-attach: the same relay at other endpoints is a restart, and the link moves as soon as a heartbeat brings the new ones; viewers ask `Live` again; the windows fill again from the re-attach on |
| Relay down | as above, and the CP reassigns its producers once it has not heard the relay for `relay_down_after` (6 s, three of its 2 s heartbeats); until then `Live` still names it | producers whose stream broke ask every second and move as soon as the CP holds the relay down; a viewer asking `Live` again has a picture within `relay_down_after`, a second, and the next keyframe (5.9 to 7.9 s as measured at the defaults, against 31.5 s with relays held to `node_down_after`); recording unaffected |
| Relay held down while up | the CP did not hear it for `relay_down_after`, though it serves on: the producers that ask in that time (at their heartbeat, since their stream is intact) are moved to another relay, and `Live` names that one | the relay is up again from its next heartbeat that arrives; moved producers stay where they are, its viewers of their cameras ask `Live` again; raise `relay_down_after` with `relay.heartbeat_interval` where this recurs |
| Producer's uplink saturated by live | live bytes and recording compete; the tee drops live bytes rather than hold the recording, the producer's heartbeat counts them, and each drop tears the recent window, which is handed out from the next keyframe after it | the uplink budget counts every camera once more under `always` ([§38.5](15-producer.md#385-choosing-the-ceiling)); the operator sizes the uplink, or sets the producer `on_demand` ([§39.2](#392-assignment)) |
| Producer down | its cameras are off for viewers and for recording alike | as in [§15](04-write-path.md#15-partial-laminae) |
| Satellite that feeds a source down, or its upload breaks | the relay hands the source back to the producer's own stream the moment the satellite's stream ends, or the satellite stops saying it feeds it ([§41.8](18-satellite.md#418-live-fan-out)) | the producer's tee feeds it from its next keyframe; the satellite takes it again once the producer's live uploads pass through it |
| CP down | no new `Live` and no new publish tokens; open sessions and attachments continue | as for reads ([§12.1](04-write-path.md#121-flow)): run the CP highly available |

### 39.7 Security

- The relay authenticates to the cluster API with its host certificate and
  serves producers and viewers over TLS with the same certificate, whose
  names follow the address resolver like a node's
  ([§33.5](10-security.md#335-tls)). The WHEP listener may serve an
  external certificate instead, for browsers ([§39.4](#394-viewers));
  ingest always serves the host certificate.
- Producers and viewers are authorized by CP-signed tokens only. The relay
  never asks the CP anything about them.
- A satellite is authorized by a CP-signed feed token **and** its host
  certificate: ingest asks every caller for a client certificate and
  verifies none at the handshake, so a producer that presents one or none
  attaches as before, and a feed token is taken only from a caller whose
  certificate verifies against the CA bundle the relay holds, is good for
  a client, and names the satellite the token names. A stolen feed token
  alone buys nothing; a satellite's certificate buys no more than the
  sources the token names, for ten minutes. WHEP never asks a browser for
  a certificate.
- What a leaked view token buys is one camera for one hour. What a leaked
  publish token buys is the ability to feed false video for that producer's
  cameras to viewers for up to a day, which is why it names the relay and
  the sources and why erasing the producer revokes it at the next `Hello`.
- A compromised relay can serve any stream it carries to anyone and feed
  viewers anything: erase it and adopt the machine again. It cannot reach
  recordings, because it holds no token for a Storage Node.

### 39.8 What the relay does not do

- Record, replay, or read laminae. It keeps the open lamina's fragments as
  the recent window and hands them out as one fragmented MP4
  ([§39.4](#394-viewers)), and nothing older.
- Transcode video, or change resolution or frame rate.
- Talk to cameras or producers on its own initiative: it only answers
  connections that carry a token.
- Decide who may watch. The tenant API decides; the relay checks a
  signature.
