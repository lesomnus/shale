# Ubuntu with systemd

One template unit, `shale@.service`, runs any role (§34.6):

```sh
install -m 0755 shale /usr/bin/shale
install -m 0644 shale@.service /etc/systemd/system/
useradd --system --home /var/lib/shale --shell /usr/sbin/nologin shale
install -d -o shale -g shale -m 0700 /var/lib/shale
install -d -m 0755 /etc/shale
# /etc/shale/shale.yaml: see below
systemctl daemon-reload
systemctl enable --now shale@storage       # or all, control, cluster, producer, reader, relay, satellite, edge, camera-worker
journalctl -fu shale@storage
```

The unit has root copy the machine's DMI UUID to `/run/shale-host/product_uuid`,
since only root reads it and shale is not root: it is what a reinstalled
machine is recognized by. A host adopted before the unit did so keeps the
identity it was adopted under.

If `shale init` fails, mend what it says and run it again: it finishes what
the first one began.

A three-machine cluster with one Control Plane process:

```yaml
# the first machine: both APIs and a node in one process (§34.7)
state: /var/lib/shale
db:
  driver: sqlite3
  dsn: "file:/var/lib/shale/control/shale.db?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
  migrate: true
watch:
  broker: memory
auth:
  roster:                 # people are roster's, which runs elsewhere (§33.1)
    addr: roster.example.com:443
    key: file:/etc/shale/roster.key   # the deployment key roster's operator minted for Shale
server:
  addr: ":7400"
  http:
    allow_web: true       # the console, at https://cp.example.com:7402/ (§40)
cluster:
  addr: ":7401"           # the other nodes dial this
  http:
    allow_web: true
    origins: ["https://cp.example.com:7402"]   # where the console is opened from
control:
  auto_adopt: false       # adopt each node once: shale node adopt @<alias>, or from the console; true lets in whoever reaches Join
  names: ["cp.example.com"]
storage:
  sinks:
    - path: /mnt/hdd01    # a whole HDD: capacity and device detected
```

```yaml
# every other machine: a Storage Node
state: /var/lib/shale
cp: https://10.1.2.73:7401
storage:
  sinks:
    - path: /mnt/hdd01
    - path: /mnt/hdd02
    # a directory with no disk of its own (a lab): declare its identity
    # - path: /srv/shale/sink
    #   capacity: 50GiB
    #   device: lab-davy-1
  # for the console's Playback in a browser: a certificate from a public CA
  # on the data plane, and the name it carries (§40.5); renewed files are
  # read again, and producers upload to the same name
  # cert_file: /etc/letsencrypt/live/hdd1.example.com/fullchain.pem
  # key_file: /etc/letsencrypt/live/hdd1.example.com/privkey.pem
  # advertise: hdd1.example.com:7410
```

## The package

`deploy/deb/build.sh [version] [amd64|arm64]` builds a Debian package with
the binary, the template unit, and configuration examples in `/etc/shale`; its
postinst makes the `shale` user and `/var/lib/shale`, and starts nothing.
Every [release](https://github.com/lesomnus/shale/releases) has one per
architecture, and CI attaches them to every run.

The package also includes `/etc/shale/shale-edge.yaml.example`, the optional
renderer `/usr/share/shale/edge/camera_lan.py`, and the guides under
`/usr/share/doc/shale/docs/managed-edge.md` and
`/usr/share/doc/shale/deploy/edge/README.md`. The two guides retain their relative
links in the package, including the linked CP policy, credential and driver
guides. The renderer's OS dependencies are optional package
suggestions; installing Shale does not configure interfaces or enable DHCP.

From a source checkout, `python3 -m unittest discover -s deploy/deb -p 'test_*.py'`
checks both package architectures' installed files, permissions, guide links
and the packaged renderer's offline execution. This uses a stub binary instead
of compiling Go or the console; it does not qualify the application binary or
change any network/service state.

```sh
sudo dpkg -i shale_0.1.0_amd64.deb
sudo cp /etc/shale/shale.yaml.example /etc/shale/shale.yaml   # then edit
sudo systemctl enable --now shale@storage
```

The service user needs the `video` group for USB cameras and `audio` for
microphones (the package adds both); `arecord -l` names the card.

### Upgrading

Installing a newer package over an older one replaces `/usr/bin/shale` and
the unit, and restarts nothing: every running `shale@<role>` stays on the
previous binary until it is restarted, and the postinst names each of them.

```sh
sudo dpkg -i shale_0.2.0_amd64.deb
# shale: shale@storage.service runs the previous binary until: systemctl restart shale@storage.service
sudo systemctl restart shale@storage
```

When is the operator's to say, because a restart is not free: a Storage
Node's laminae are UNAVAILABLE while it is down and uploads go to the next
candidate, so nodes go one at a time, and a producer's captures stop and
start again with it. The Control Plane and the relays go before the hosts,
as under Kubernetes
([§34.5](../../docs/11-deployment.md#345-kubernetes)); a release that asks
for more says so in its upgrade notes
([§32](../../docs/09-operations.md#32-cli--processes)).

## A managed camera edge host

For ONVIF cameras managed by the CP, use `/etc/shale/shale-edge.yaml.example`
as the starting point for `/etc/shale/shale.yaml`, then run `shale@edge`.
Use the **tenant API on 7400**, `tenant` and the deployment's `ca_hash`.
The example contains no USB/manual Sources or local policy/credential files:
those are supplied by the approved central workflow. `shale@camera-worker`
runs only the managed Worker; `shale@producer` retains its standalone behavior.
`shale@all` does not include either managed edge role.

Read `docs/managed-edge.md` in the source tree or
`/usr/share/doc/shale/docs/managed-edge.md` in the Debian package before
switching existing services. In particular, stop and disable the standalone
Producer and Worker units before `shale@edge` uses their state directories.
Preserve both machine identities; approve and assign each role separately.
Do not delete state to perform the migration.

For a dedicated Ethernet camera LAN with Wi-Fi uplink, see
`deploy/edge/README.md` or `/usr/share/doc/shale/deploy/edge/README.md`.
Its optional DHCP daemon is a separate service. The Shale service needs no
DHCP network capabilities, bridge, NAT or IP forwarding.

## A Raspberry Pi as a producer

The arm64 package runs on Raspberry Pi OS (64-bit). `ffmpeg` from the
distribution carries the `h264_v4l2m2m` encoder the Pi's hardware offers,
which `shale producer scan` picks when it opens; a USB camera at 1080p30
records at about 4 Mbps with the SoC around 50% busy. Give the producer
`cp:` (the tenant API), `tenant:`, and one source per camera, adopt it
with `shale producer adopt`, and it records from then on, surviving
ffmpeg restarts and losing nothing while the control plane is down that
its RAM buffer can hold (§38).

```yaml
# a relay, one per site (§39): producers dial :7430, viewers :7431 (WHEP)
state: /var/lib/shale
cp: https://cp.example.com:7401
relay:
  ingest_addr: ":7430"
  whep_addr: ":7431"
  # ice: ["stun:stun.example.com:3478"]   # for viewers behind NAT
  # for the console in a browser: a certificate from a public CA on WHEP
  # only, and the name it carries (§39.4); renewed files are read again
  # whep_cert_file: /etc/letsencrypt/live/live.example.com/fullchain.pem
  # whep_key_file: /etc/letsencrypt/live/live.example.com/privkey.pem
  # whep_advertise: live.example.com
```

```yaml
# the producer beside the cameras (§38.3)
state: /var/lib/shale
cp: https://10.1.2.73:7400
producer:
  sources:
    - alias: door
      input: v4l2:/dev/video0
      format: mjpeg
      size: 1920x1080
      fps: 30
      encoder: auto
      max_bitrate: auto
#     audio:
#       device: alsa:plughw:2,0  # the camera's microphone; plughw converts what hw: cannot
#       codec: opus              # Opus plays live as it is; aac, the default, plays through the live helper (§38.7)

```

On the first machine, before its unit starts, make the CA and the keys, as
the user the service runs as: run as root, `init` leaves files in
`/var/lib/shale` that the service cannot open.

```sh
sudo -u shale shale --config /etc/shale/shale.yaml init
sudo systemctl enable --now shale@all
```

Then adopt each host after its first join, a node on the cluster API and a
producer on the tenant API:

```sh
shale node adopt @<alias>
shale producer adopt @acme/<alias> '{"set":"@acme/<set>"}'
```
