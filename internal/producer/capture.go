package producer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/credential"
	"github.com/lesomnus/shale/internal/fmp4"
)

// Managed capture (§38.3): one capture process per source, ffmpeg by
// default, its standard output the source's fragmented MP4 stream,
// restarted with backoff when it exits.

// SourceConfig is one source as configured (§38.3, the three tiers).
type SourceConfig struct {
	Alias string
	Name  string
	// Input: `v4l2:/dev/video0`, `rtsp://...`, `file:/path.mp4` (tests),
	// or `push` for a stream a process writes to the producer's listener
	// (§38.1, §38.9).
	Input string
	// InputCredential resolves an immutable streaming credential at each start.
	InputCredential *camera.CredentialRef
	Scope           camera.EnrollmentScope
	Labels          map[string]string
	Onvif           *OnvifConfig
	MaxBitrateOnvif bool
	// Kind is what a pushed stream is: `mp4` (the default), cut at
	// keyframes, or `raw`, frames cut at frame boundaries (§38.9).
	Kind string
	// ContentType is what the laminae of a raw source are, for whoever
	// reads them, e.g. `application/x-mcap`; proposed to the CP, which
	// keeps it unless a person set another (§38.9). A stream source is
	// `video/mp4`.
	ContentType string
	// Format is what the camera delivers: mjpeg | yuyv | h264 | h265.
	Format string
	Size   string
	Fps    int
	// Fragment bounds a fragment of the stream, FragDuration when zero:
	// the producer's `fragment_duration` (§38.2).
	Fragment time.Duration
	// Capture is the tool that runs the camera: ffmpeg (the default) or
	// gstreamer, for a V4L2 camera on the Raspberry Pi's encoder (§38.3).
	Capture string
	// Encoder: auto | h264_v4l2m2m | h264_vaapi | h264_qsv | h264_nvenc |
	// libx264 | copy; under gstreamer auto | v4l2h264enc | x264enc | copy.
	Encoder string
	// MaxBitrate is the declared ceiling in bits per second; 0 is auto.
	MaxBitrate int64
	// MaxBitrateAuto says the ceiling is chosen from the mode (§38.5).
	MaxBitrateAuto   bool
	KeyframeInterval time.Duration
	Audio            *AudioConfig
	// Controls are V4L2 controls set on a `v4l2:` device by name before
	// every capture start, e.g. exposure_dynamic_framerate: "0" (§38.3).
	Controls map[string]string
	// Idle, when set, skips the segments of a scene dark for longer than
	// it allows (§38.10); only a source the producer encodes can be
	// measured.
	Idle *IdleConfig
	// Tier 2: options passed through.
	EncoderOptions  map[string]string
	ExtraInputArgs  []string
	ExtraOutputArgs []string
	// Tier 3: a whole command, run with `sh -c`; its stdout is fragmented
	// MP4 (§38.1).
	Command string
	Zone    string
	// RawLoops is how many times a `raw:` input plays before the capture
	// ends, as a camera that stops would; 0 is forever. Tests only.
	RawLoops int
}

// AudioConfig is a source's audio (§38.3): a microphone beside the camera,
// and what the stream carries.
type AudioConfig struct {
	// Device is an ALSA capture device, `alsa:hw:1`, or a path under
	// /dev/snd, `alsa:/dev/snd/by-path/…`, resolved to its card at every
	// start; empty means the camera's own audio, if it sends any.
	Device string
	// Bitrate is the encoded rate in bits per second, 64 kbps by default;
	// it also sizes the Opus track for live (§38.7).
	Bitrate int64
	// Codec is one of AudioCodecs; empty is `copy` for a camera's audio and
	// `aac` for a microphone. Either gets an Opus track beside it (§38.7).
	Codec string
}

// AudioCodecs are the values of `audio.codec` (§38.3).
var AudioCodecs = map[string]string{
	"copy": "the camera's audio as it sends it, the default for a camera",
	"aac":  "encoded as AAC, the default for a microphone",
	"opus": "encoded as Opus only, one track for the archive and live both (§38.7)",
	"none": "no audio",
}

// DefaultAudioBitrate is the encoded rate when none is configured.
const DefaultAudioBitrate = 64_000

// audioBitrate is the configured rate or the default.
func (c SourceConfig) audioBitrate() int64 {
	if c.Audio != nil && c.Audio.Bitrate > 0 {
		return c.Audio.Bitrate
	}

	return DefaultAudioBitrate
}

// audioCodec is the configured codec, lower-cased, or empty.
func (c SourceConfig) audioCodec() string {
	if c.Audio == nil {
		return ""
	}

	return strings.ToLower(strings.TrimSpace(c.Audio.Codec))
}

// audioShare is what a source's audio takes of its ceiling: its track, and
// the Opus track beside it unless the archive's is Opus already (§38.7).
func (c SourceConfig) audioShare() int64 {
	switch c.audioCodec() {
	case "none":
		// No track, so nothing of the ceiling.
		return 0
	case "opus":
		return c.audioBitrate()
	}

	return 2 * c.audioBitrate()
}

// hasMic says a microphone is configured.
func (c SourceConfig) hasMic() bool { return c.Audio != nil && c.Audio.Device != "" }

// The content types a source proposes when its configuration names none
// (§38.9).
const (
	ContentTypeMP4 = "video/mp4"
	ContentTypeRaw = "application/octet-stream"
)

// contentType is what this source's laminae are (§38.9).
func (c SourceConfig) contentType() string {
	if c.ContentType != "" {
		return c.ContentType
	}
	if c.Kind == KindRaw {
		return ContentTypeRaw
	}

	return ContentTypeMP4
}

// FragDuration is the default bound on a fragment of what a capture records
// (§38.2); every keyframe starts a fragment too. `producer.fragment_duration`
// sets another. Live does not wait for these: a capture has an output of its
// own for it (LiveFragDuration). It does where there is none, a source whose
// one stream is both (split.go), and through a satellite, which reads live
// out of the upload (§41.8).
const FragDuration = 200 * time.Millisecond

// The bounds `fragment_duration` is held to: a frame or two at the least,
// and no more than a keyframe interval's worth.
const (
	MinFragDuration = 20 * time.Millisecond
	MaxFragDuration = 2 * time.Second
)

// fragment is the source's fragment duration, FragDuration unless set.
func (c SourceConfig) fragment() time.Duration {
	if c.Fragment > 0 {
		return c.Fragment
	}

	return FragDuration
}

// MuxArgs are the muxer's arguments: fragmented MP4 that plays as it
// streams (an init segment first, fragments with offsets of their own),
// no fragment longer than `frag`.
func MuxArgs(frag time.Duration) []string {
	return []string{
		"-f", "mp4",
		"-movflags", "frag_keyframe+empty_moov+default_base_moof",
		"-frag_duration", strconv.FormatInt(frag.Microseconds(), 10),
	}
}

// RemuxMuxArgs are the muxer's arguments in a second stage (§38.3): the
// same, with the init segment held until the first fragment. AAC out of a
// TS has its configuration only once `aac_adtstoasc` saw a packet, and an
// init segment written before that has an `esds` without it, which no
// browser decodes; `delay_moov` writes it once the configuration is known.
func RemuxMuxArgs(frag time.Duration) []string {
	return []string{
		"-f", "mp4",
		"-movflags", "frag_keyframe+empty_moov+delay_moov+default_base_moof",
		"-frag_duration", strconv.FormatInt(frag.Microseconds(), 10),
	}
}

// StartingCeiling is the table of §38.5: a ceiling from the mode, with no
// measurement.
func StartingCeiling(size string, fps int, codec string) int64 {
	w, h := parseSize(size)
	if fps <= 0 {
		fps = 30
	}
	pixels := w * h
	var mbps float64
	switch {
	case pixels <= 640*480:
		mbps = 1
	case pixels <= 1280*720:
		mbps = 2
	case pixels <= 1920*1080:
		mbps = 4
		if fps <= 15 {
			mbps = 2.5
		}
	case pixels <= 2560*1440:
		mbps = 8
	default:
		mbps = 12
	}
	if fps > 30 {
		mbps *= float64(fps) / 30
	}
	if strings.Contains(strings.ToLower(codec), "265") || strings.Contains(strings.ToLower(codec), "hevc") {
		mbps *= 0.6
	}

	return int64(mbps * 1e6)
}

func parseSize(v string) (int, int) {
	parts := strings.SplitN(strings.ToLower(v), "x", 2)
	if len(parts) != 2 {
		return 1920, 1080
	}
	w, _ := strconv.Atoi(parts[0])
	h, _ := strconv.Atoi(parts[1])
	if w <= 0 || h <= 0 {
		return 1920, 1080
	}

	return w, h
}

// EncoderOrder is what `auto` tries (§38.3).
var EncoderOrder = []string{"h264_v4l2m2m", "h264_vaapi", "h264_qsv", "h264_nvenc", "libx264"}

// TsOverhead is the container's share of the ceiling (§38.3).
const TsOverhead = 1.05

// Args builds the ffmpeg command line for a source (§38.3, tier 1 and 2).
// `ceiling` is the agreed max_bitrate and `keyframe` the agreed interval.
func Args(c SourceConfig, encoder string, ceiling int64, keyframe time.Duration) []string {
	return captureArgs(c, encoder, ceiling, keyframe, false)
}

// captureArgs is Args, with the live output beside the recording's when
// split says so (split.go).
func captureArgs(c SourceConfig, encoder string, ceiling int64, keyframe time.Duration, split bool) []string {
	var args []string
	level := "warning"
	if c.Idle != nil {
		// blackframe reports at info level (§38.10); the lines the level
		// lets through are filtered where they are read.
		level = "info"
	}
	args = append(args, "-hide_banner", "-loglevel", level, "-nostats")
	args = append(args, c.ExtraInputArgs...)

	input := c.Input
	switch {
	case strings.HasPrefix(input, "v4l2:"):
		args = append(args, "-f", "v4l2")
		if c.Format != "" && c.Format != "h264" && c.Format != "h265" {
			args = append(args, "-input_format", c.Format)
		} else if c.Format == "h264" {
			args = append(args, "-input_format", "h264")
		}
		if c.Size != "" {
			args = append(args, "-video_size", c.Size)
		}
		if c.Fps > 0 {
			args = append(args, "-framerate", strconv.Itoa(c.Fps))
		}
		args = append(args, "-i", strings.TrimPrefix(input, "v4l2:"))
	case strings.HasPrefix(input, "rtsp://"):
		args = append(args, "-rtsp_transport", "tcp", "-timeout", "5000000", "-i", input)
	case strings.HasPrefix(input, "file:"):
		// A recording played at its own pace, for tests.
		args = append(args, "-re", "-stream_loop", "-1", "-i", strings.TrimPrefix(input, "file:"))
	case isDemo(input):
		// A picture ffmpeg draws for itself, paced to the clock so it
		// records like a camera (§38.1). New refused an unknown pattern
		// before any of this ran.
		d, _ := demoOf(input)
		args = append(args, "-re", "-f", "lavfi", "-i", d.Filter(c.Size, c.Fps))
	default:
		args = append(args, "-i", input)
	}

	// Audio (§38.3): a microphone is a second input and is encoded; a
	// camera's own audio is copied as it is unless `audio.codec` says to
	// encode or drop it; a USB camera has none. What a camera sends and MP4
	// cannot carry is caught by audioRefused once the muxer says so.
	mic := c.hasMic()
	codec := c.audioCodec()
	usb := strings.HasPrefix(input, "v4l2:")
	demo := isDemo(input)
	silent := codec == "none" || (usb && !mic)
	switch {
	case mic:
		args = append(args, "-f", "alsa", "-i", strings.TrimPrefix(c.Audio.Device, "alsa:"))
	case demo && !silent:
		// A demo source's tone is a second input, as a microphone is:
		// there is no camera stream to copy it from.
		d, _ := demoOf(input)
		args = append(args, "-f", "lavfi", "-i", fmt.Sprintf("sine=frequency=%d:sample_rate=%d", d.Tone, DemoSampleRate))
	}

	// Video. The audio's share of the ceiling is its track, and the Opus
	// track beside it unless the archive's is Opus already (§38.7).
	audioBps := int64(0)
	if !silent {
		audioBps = c.audioShare()
	}
	videoCeiling := videoCeiling(ceiling, audioBps)

	if encoder == "copy" || ((c.Format == "h264" || c.Format == "h265") && encoder == "") {
		args = append(args, "-c:v", "copy")
	} else {
		args = append(args, "-c:v", encoder)
		fps := c.Fps
		if fps <= 0 {
			fps = 30
		}
		if keyframe <= 0 {
			keyframe = 2 * time.Second
		}
		g := int(float64(fps) * keyframe.Seconds())
		args = append(args, "-g", strconv.Itoa(g), "-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%g)", keyframe.Seconds()))
		switch encoder {
		case "h264_v4l2m2m":
			// Takes a target only: CBR at the video ceiling (§38.3, bench).
			// Its four default capture buffers run out whenever the pipe is
			// read a moment late ("All capture buffers returned to
			// userspace"), which drops frames on a Pi carrying three cameras.
			args = append(args, "-b:v", strconv.FormatInt(videoCeiling, 10), "-num_capture_buffers", "16")
		case "libx264":
			args = append(args, "-preset", "veryfast", "-crf", "23", "-maxrate", strconv.FormatInt(videoCeiling, 10), "-bufsize", strconv.FormatInt(2*videoCeiling, 10))
		default:
			args = append(args, "-maxrate", strconv.FormatInt(videoCeiling, 10), "-bufsize", strconv.FormatInt(2*videoCeiling, 10), "-b:v", strconv.FormatInt(videoCeiling*3/4, 10))
		}
		// Every encoder here takes yuv420p; a camera's MJPEG decodes to
		// yuvj422p, which h264_v4l2m2m refuses outright.
		args = append(args, "-pix_fmt", "yuv420p")
		if c.Idle != nil {
			args = append(args, "-vf", c.Idle.filter())
		}
	}
	bps := strconv.FormatInt(c.audioBitrate(), 10)
	// Resample only encoded Opus to its 48 kHz clock. With an 8 kHz camera
	// input FFmpeg otherwise writes a 48 kHz MP4 sample entry but retains 8 kHz
	// in dOps and the track timescale, which browsers reject during parsing.
	switch {
	case silent:
		if split {
			// The tee muxer takes only streams that are mapped.
			args = append(args, "-map", "0:v:0")
		}
		args = append(args, "-an")
	case codec == "opus":
		// Opus is what live plays, so one track does for both (§38.7).
		if mic || demo {
			args = append(args, "-map", "0:v:0", "-map", "1:a:0")
		} else if split {
			args = append(args, "-map", "0:v:0", "-map", "0:a:0?")
		}
		args = append(args, "-c:a", "libopus", "-b:a", bps, "-ar:a", "48000")
	default:
		// Two tracks (§38.7): the archive's, which is the camera's audio
		// as it sends it or AAC when `codec` or a microphone says so, and
		// Opus beside it for the relay, so nothing runs while a camera is
		// watched. The audio is mapped twice; a camera without any matches
		// neither map and records silent.
		audio := "0:a:0?"
		if mic || demo {
			// The second input's sound with the first input's picture,
			// whatever else either carries; raw PCM has to be encoded.
			audio = "1:a:0"
		}
		args = append(args, "-map", "0:v:0", "-map", audio, "-map", audio)
		if codec == "aac" || mic || demo {
			args = append(args, "-c:a:0", "aac", "-b:a:0", bps)
		} else {
			// `copy`, or nothing said: the camera's audio as it sends it.
			args = append(args, "-c:a:0", "copy")
		}
		args = append(args, "-c:a:1", "libopus", "-b:a:1", bps, "-ar:a:1", "48000")
	}
	for k, v := range c.EncoderOptions {
		args = append(args, "-"+k, v)
	}
	args = append(args, c.ExtraOutputArgs...)
	if Remuxed(encoder) {
		// The second stage muxes (§38.3): this one writes TS for it.
		args = append(args, "-f", "mpegts")
	} else if split {
		return append(args, SplitMuxArgs(c.fragment())...)
	} else {
		args = append(args, MuxArgs(c.fragment())...)
	}
	args = append(args, "-")

	return args
}

// RemuxEncoders are the encoders whose output goes through a second ffmpeg
// before it is fragmented MP4 (§38.3): they hand ffmpeg no parameter sets,
// so its mp4 muxer writes an empty `avcC` and leaves the samples in Annex
// B, and they flag every frame a keyframe. A TS in between fixes both: the
// demuxer's parser finds the parameter sets and the keyframes.
var RemuxEncoders = map[string]bool{"h264_v4l2m2m": true}

// Remuxed says whether an encoder's output goes through the second stage.
func Remuxed(encoder string) bool { return RemuxEncoders[encoder] }

// RemuxArgs is the second stage: the first's TS in, the same streams out
// as fragmented MP4. AAC out of a TS is ADTS-framed and MP4 wants it raw
// (`aac_adtstoasc`); the probe is kept short since it is what the first
// keyframe waits for.
func RemuxArgs(aac bool, frag time.Duration) []string {
	return remuxArgs(aac, frag, false)
}

func remuxArgs(aac bool, frag time.Duration, split bool) []string {
	args := []string{
		"-hide_banner", "-loglevel", "warning", "-nostats",
		"-probesize", "262144", "-analyzeduration", "500000",
		"-f", "mpegts", "-i", "pipe:0",
	}

	return append(args, remuxOutputs([]string{"-map", "0"}, aac, frag, split)...)
}

// remuxOutputs are a second stage's outputs: the recording's, and the live
// one beside it when split (split.go). Everything is copied, so a second
// output costs no encoding.
func remuxOutputs(maps []string, aac bool, frag time.Duration, split bool) []string {
	output := func(frag time.Duration, to string) []string {
		args := append(slices.Clone(maps), "-c", "copy")
		if aac {
			args = append(args, "-bsf:a:0", "aac_adtstoasc")
		}

		return append(append(args, RemuxMuxArgs(frag)...), to)
	}
	args := output(frag, "pipe:1")
	if split {
		args = append(args, output(LiveFragDuration, livePipe)...)
	}

	return args
}

// raw is the file input of §38.1 with no capture process: the recording,
// fragmented MP4, is read at its own pace, a fragment's duration between
// fragments, looped `RawLoops` times (forever when 0), which is what tests
// use where there is no ffmpeg.
func (c *Capture) raw(ctx context.Context, read func(r io.Reader)) error {
	path := strings.TrimPrefix(c.Source.Input, "raw:")
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	pr, pw := io.Pipe()
	c.mu.Lock()
	c.up = true
	c.started = time.Now()
	c.mu.Unlock()
	go func() {
		defer pw.Close()
		next := time.Now()
		for loop := 0; c.RawLoops == 0 || loop < c.RawLoops; loop++ {
			r := fmp4.NewReader(bytes.NewReader(b))
			for {
				u, err := r.Next()
				if err != nil {
					break
				}
				if u.Frag != nil {
					if v := u.Frag.Video(r.Init()); v != nil && r.Init().Video().Timescale > 0 {
						next = next.Add(time.Duration(v.Duration()) * time.Second / time.Duration(r.Init().Video().Timescale))
					}
					if d := time.Until(next); d > 0 {
						select {
						case <-ctx.Done():
							return
						case <-time.After(d):
						}
					}
				}
				if _, err := pw.Write(u.Bytes()); err != nil {
					return
				}
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()
	read(pr)
	pr.Close()
	c.mu.Lock()
	c.up = false
	c.mu.Unlock()
	if ctx.Err() != nil {
		return nil
	}

	return errRawEnded
}

var errRawEnded = fmt.Errorf("recording ended")

// AvailableEncoders lists the encoders ffmpeg on this host offers.
func AvailableEncoders(ctx context.Context, ffmpeg string) ([]string, error) {
	out, err := exec.CommandContext(ctx, ffmpeg, "-hide_banner", "-encoders").Output()
	if err != nil {
		return nil, err
	}
	re := regexp.MustCompile(`(?m)^\s*V[A-Z.]{5}\s+(\S+)`)
	var vs []string
	for _, m := range re.FindAllStringSubmatch(string(out), -1) {
		vs = append(vs, m[1])
	}

	return vs, nil
}

// PickEncoder is `auto` (§38.3): the first of EncoderOrder ffmpeg offers
// and that can open, else libx264 with a warning about CPU.
func PickEncoder(ctx context.Context, ffmpeg string, log *slog.Logger) string {
	vs, err := AvailableEncoders(ctx, ffmpeg)
	if err != nil {
		return "libx264"
	}
	have := map[string]bool{}
	for _, v := range vs {
		have[v] = true
	}
	for _, e := range EncoderOrder {
		if !have[e] {
			continue
		}
		if e == "libx264" {
			log.Warn("no hardware encoder found; libx264 costs CPU per stream")
			return e
		}
		if encoderOpens(ctx, ffmpeg, e) {
			return e
		}
	}

	return "libx264"
}

// encoderOpens tries a one-frame encode, since an encoder ffmpeg lists is
// not always one this machine can open (a VAAPI build without a GPU).
func encoderOpens(ctx context.Context, ffmpeg, encoder string) bool {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	args := []string{"-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "color=c=black:s=320x240:r=5", "-frames:v", "3", "-c:v", encoder}
	if encoder == "h264_v4l2m2m" {
		args = append(args, "-b:v", "500k", "-pix_fmt", "yuv420p")
	}
	args = append(args, "-f", "null", "-")
	cmd := exec.CommandContext(ctx, ffmpeg, args...)

	return cmd.Run() == nil
}

// Capture runs one source's capture process and hands its output to a
// reader function until the context ends.
type Capture struct {
	Ffmpeg       string
	AuthProvider camera.AuthProvider
	// AuthProviderForAttempt binds a fully constructed Source incarnation after
	// BeforeAttempt succeeds, immediately before leasing input credentials.
	AuthProviderForAttempt func() camera.AuthProvider
	// Gst is gst-launch, for a source captured through GStreamer.
	Gst    string
	Source SourceConfig
	Log    *slog.Logger
	// Encoder is what auto chose, once it did.
	Encoder string
	// aacEnc is the AAC encoder a GStreamer capture chose, once it did.
	aacEnc string
	// Profile answers the agreed ceiling and keyframe interval when a
	// process starts, so a new cap takes effect at the next start, which
	// the producer makes the next segment boundary (Outdated, §38.5).
	Profile func() (ceiling int64, keyframe time.Duration)
	// RawLoops is how many times a `raw:` input is played; 0 is forever.
	RawLoops int
	// Remux runs the second stage whatever the encoder (tests).
	Remux bool
	// OnLine sees every line the process writes to stderr first, and
	// answers true for one it consumed, which is then neither logged nor
	// kept as the last error (§38.10). It must return promptly: an attempt
	// joins both stages' diagnostic callbacks before releasing credentials.
	OnLine func(line string) bool
	// OnDark is told every dark second a GStreamer capture measured, for a
	// source with `idle:` (§38.10); ffmpeg's are lines, for OnLine.
	OnDark func()
	// BeforeAttempt obtains a fresh server fence before opening any managed
	// input. A disconnected capture cannot start a new incarnation offline.
	BeforeAttempt func(context.Context) error
	OnCredential  func(*camera.CredentialRef)
	OnAttemptDone func(context.Context)
	// Live, when set, is handed the capture's live output (split.go) on a
	// goroutine of its own, until the process ends; a capture that has none
	// never calls it, and Split says which it is. What it leaves unread is
	// discarded: nothing it does holds the process up.
	Live func(r io.Reader)

	mu       sync.Mutex
	restarts int64
	up       bool
	started  time.Time
	lastErr  string
	// audioFallback is the codec the camera's audio is encoded with from
	// the next start on, set by CheckAudio (§38.3).
	audioFallback string
	// cancel ends the running process; kicked says it was ended on purpose.
	cancel context.CancelFunc
	kicked bool
	// running is what the process running now, or the last one, was
	// started with.
	running started
	// split says the running process has a live output being read, and live
	// is its read end, nil for one that was not asked for any. unsplit says
	// this host's ffmpeg, or this input, does not take one, so none is asked
	// for again.
	split   bool
	live    *os.File
	unsplit bool
	// doubts counts what the starts with a live output came to
	// (splitEnded); inputLost says the running process could not open its
	// input.
	doubts    int
	inputLost bool
}

// started is what a capture process was started with: its encoder,
// "copy" for a stream it passes through and empty when it runs none of
// Shale's (a command, a raw input), and the agreed ceiling and keyframe
// interval it took (§38.5).
type started struct {
	encoder  string
	ceiling  int64
	keyframe time.Duration
}

// rateControlOf is how an encoder spends the ceiling it is given (§38.3,
// §38.5): h264_v4l2m2m and GStreamer's x264enc take a target and hold it,
// every other one runs capped VBR (ffmpeg's encoders under -maxrate, the
// Pi's v4l2h264enc variable-rate around its target).
func rateControlOf(encoder string) api.RateControl {
	switch encoder {
	case "":
		return api.RateControl_RATE_CONTROL_UNSPECIFIED
	case "copy":
		return api.RateControl_RATE_CONTROL_COPY
	case "h264_v4l2m2m", "x264enc":
		return api.RateControl_RATE_CONTROL_CBR
	default:
		return api.RateControl_RATE_CONTROL_VBR
	}
}

// RateControl is how the encoder of the running process, or of the last
// one, spends the ceiling (§38.5); unspecified before the first start.
func (c *Capture) RateControl() api.RateControl {
	c.mu.Lock()
	defer c.mu.Unlock()

	return rateControlOf(c.running.encoder)
}

// Outdated says the running process encodes with a ceiling or keyframe
// interval other than the agreed one now: it takes the agreed one at its
// next start (§38.5). A stream passed through, or a command's, takes
// neither and never is.
func (c *Capture) Outdated() bool {
	c.mu.Lock()
	run, up := c.running, c.up
	c.mu.Unlock()
	if !up || run.encoder == "" || run.encoder == "copy" || c.Profile == nil {
		return false
	}
	ceiling, keyframe := c.Profile()

	return ceiling != run.ceiling || keyframe != run.keyframe
}

// Restart ends the running process on purpose, so that it starts again
// at once with the agreed profile as it is now (§38.5); it is neither a
// failure nor a restart the heartbeat counts.
func (c *Capture) Restart() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel == nil {
		return
	}
	c.kicked = true
	c.cancel()
}

// stopLocked ends the running process: one that said it cannot go on is not
// waited for to end by itself. FFmpeg from 7.0 on may never: its scheduler
// can set a demuxer going again after it told every thread to stop (a race
// in schedule_update_locked and sch_stop), and it then reads the camera for
// ever and writes nothing. It takes no interrupt either by then, and is
// killed after stopGrace.
func (c *Capture) stopLocked() {
	if c.cancel != nil {
		c.cancel()
	}
}

// taskFailed looks for ffmpeg's word that one of its threads failed, which
// ends the process, or should (stopLocked). It is a failure like any other,
// restarted with backoff.
func (c *Capture) taskFailed(line string) {
	if !strings.Contains(line, "Terminating thread with return code -") {
		return
	}
	c.mu.Lock()
	c.stopLocked()
	c.mu.Unlock()
}

// inputRefused looks for ffmpeg's word that it could not open its input, a
// camera that is away: nothing the live output has a part in.
func (c *Capture) inputRefused(line string, sanitize credential.Sanitizer) {
	in := c.Source.Input
	for _, scheme := range []string{"v4l2:", "file:"} {
		in = strings.TrimPrefix(in, scheme)
	}
	// The second is how ffmpeg says it before 6.1.
	if !strings.Contains(line, "Error opening input") && (in == "" || !strings.HasPrefix(line, sanitize.Redact(in)+":")) {
		return
	}
	c.mu.Lock()
	c.inputLost = true
	c.mu.Unlock()
}

// begin records what a process is started with.
func (c *Capture) begin(encoder string, ceiling int64, keyframe time.Duration) {
	c.mu.Lock()
	c.running = started{encoder: encoder, ceiling: ceiling, keyframe: keyframe}
	c.mu.Unlock()
}

// audioRefused looks at what the capture says on stderr (§38.3): a
// camera's audio in a codec MP4 has no entry for (G.711 above all) makes
// the muxer refuse at start, and the capture is restarted encoding it as
// AAC, once. It answers true when the line was that refusal.
func (c *Capture) audioRefused(line string) bool {
	if !strings.Contains(line, "Could not find tag for codec") || !strings.Contains(line, "codec not currently supported in container") {
		return false
	}
	in := c.Source.Input
	if c.Source.Command != "" || strings.HasPrefix(in, "raw:") || strings.HasPrefix(in, "v4l2:") || isDemo(in) || c.Source.hasMic() {
		return false
	}
	if codec := c.Source.audioCodec(); codec != "" && codec != "copy" {
		return false
	}
	c.mu.Lock()
	if c.audioFallback != "" {
		c.mu.Unlock()
		return false
	}
	c.audioFallback = "aac"
	c.kicked = true
	c.stopLocked()
	c.mu.Unlock()
	c.Log.Warn("the camera's audio cannot be stored as it is (MP4 has no entry for it); encoding it as AAC from now on, or set audio.codec", "source", c.Source.Alias, "said", line)

	return true
}

// AudioFallback is the codec CheckAudio settled on, or empty.
func (c *Capture) AudioFallback() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.audioFallback
}

// Restarts is how many times the process was restarted.
func (c *Capture) Restarts() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.restarts
}

// Up says whether the process is running now.
func (c *Capture) Up() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.up
}

// LastError is what the process said last on stderr.
func (c *Capture) LastError() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.lastErr
}

// Run starts the process, feeds `read` its output, and restarts it with
// backoff when it exits. `read` returns when the stream ends.
func (c *Capture) Run(ctx context.Context, read func(r io.Reader)) error {
	backoff := time.Second
	for {
		began := time.Now()
		err := c.once(ctx, read)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errKicked) {
			// Ended on purpose, to start again with other arguments.
			continue
		}
		if time.Since(began) > healthyRun {
			// A run that lasted is not part of a crash loop: the next
			// restart is quick again.
			backoff = time.Second
		}
		if err != nil {
			c.mu.Lock()
			c.restarts++
			c.lastErr = err.Error()
			c.mu.Unlock()
			c.Log.Warn("capture exited", "source", c.Source.Alias, "err", err.Error(), "restart_in", backoff.String())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// applyControls sets the source's V4L2 controls on its device before a
// start (§38.3): a camera forgets them when re-plugged, and a restart is
// when that shows.
func (c *Capture) applyControls() {
	dev, ok := strings.CutPrefix(c.Source.Input, "v4l2:")
	if !ok || len(c.Source.Controls) == 0 {
		return
	}
	set, errs := setControls(dev, c.Source.Controls)
	if len(set) > 0 {
		c.Log.Info("controls", "source", c.Source.Alias, "set", strings.Join(set, " "))
	}
	for _, err := range errs {
		c.Log.Warn("control not set", "source", c.Source.Alias, "err", err.Error())
	}
}

// errKicked is a process ended, or that ended, on purpose: for the audio
// to be encoded (audioRefused), or for the encoder to take the agreed
// profile (Restart). It is started again at once.
var errKicked = errors.New("capture restarted on purpose")

// stopGrace is how long a capture process has, once interrupted, to end
// on its own before its process group is killed (§38.3).
const stopGrace = 5 * time.Second

// endGrace is how long a capture process has to end once its stream did.
const endGrace = 2 * time.Second

// gst is gst-launch: as configured, else on PATH.
func (c *Capture) gst() string {
	if c.Gst != "" {
		return c.Gst
	}

	return "gst-launch-1.0"
}

// healthyRun is how long a capture has to run for its exit to count as an
// ordinary stop rather than the next turn of a crash loop.
const healthyRun = time.Minute

func (c *Capture) once(ctx context.Context, read func(r io.Reader)) error {
	if c.BeforeAttempt != nil {
		if err := c.BeforeAttempt(ctx); err != nil {
			return err
		}
	}
	if c.OnAttemptDone != nil {
		defer c.OnAttemptDone(ctx)
	}
	provider := c.AuthProvider
	if c.AuthProviderForAttempt != nil {
		provider = c.AuthProviderForAttempt()
	}
	return credential.WithInput(ctx, provider, c.Source.Scope, camera.DeviceHint{}, c.Source.InputCredential, c.Source.Input, func(input string, sanitize credential.Sanitizer) error {
		if c.OnCredential != nil {
			var used *camera.CredentialRef
			if c.Source.InputCredential != nil {
				ref := *c.Source.InputCredential
				used = &ref
			}
			// WithInput invokes this only after an exact reference lease check.
			c.OnCredential(used)
		}
		src := c.Source
		src.Input = input
		return c.onceResolved(ctx, read, src, sanitize)
	})
}
func (c *Capture) onceResolved(ctx context.Context, read func(r io.Reader), src SourceConfig, sanitize credential.Sanitizer) error {
	if strings.HasPrefix(src.Input, "raw:") {
		return c.raw(ctx, read)
	}
	ceiling, keyframe := c.Profile()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.mu.Lock()
	c.cancel, c.kicked = cancel, false
	c.split, c.live, c.inputLost = false, nil, false
	fallback := c.audioFallback
	c.mu.Unlock()
	if src.hasMic() {
		dev, err := alsaDevice(src.Audio.Device)
		if err != nil {
			return err
		}
		a := *src.Audio
		a.Device = "alsa:" + dev
		src.Audio = &a
	}
	if fallback != "" {
		a := AudioConfig{}
		if src.Audio != nil {
			a = *src.Audio
		}
		a.Codec = fallback
		src.Audio = &a
	}
	var cmd *exec.Cmd
	// darkPipe, when set, starts reading a GStreamer capture's measured
	// pictures once the process holds its end of the pipe.
	var darkPipe func()
	remux := c.Remux
	// split says the process that muxes writes live beside the recording.
	split := false
	// secondArgs is the second stage's command line.
	var secondArgs []string
	if src.Command != "" {
		c.begin("", ceiling, keyframe)
		cmd = exec.CommandContext(ctx, "/bin/sh", "-c", src.Command)
	} else if src.gstreamer() {
		encoder := src.Encoder
		if encoder == "" || encoder == "auto" {
			if src.Format == "h264" {
				encoder = "copy"
			} else {
				if c.Encoder == "" {
					c.Encoder = PickGstEncoder(ctx, c.gst())
					c.Log.Info("encoder", "source", src.Alias, "chosen", c.Encoder)
				}
				encoder = c.Encoder
			}
		}
		c.begin(encoder, ceiling, keyframe)
		aac, opus := src.gstAudio()
		if aac && c.aacEnc == "" {
			c.aacEnc = PickGstAAC(ctx, c.gst())
			c.Log.Info("audio encoder", "source", src.Alias, "chosen", c.aacEnc)
		}
		// The pipeline writes TS, which the second stage makes fragmented
		// MP4, as for h264_v4l2m2m (§38.3).
		remux = true
		split = c.splits(src, true)
		secondArgs = gstRemuxArgs(aac, aac || opus, src.fragment(), split)
		args := GstArgs(src, encoder, ceiling, keyframe, c.aacEnc)
		c.Log.Info("capture", "source", src.Alias, "cmd", sanitize.Redact(c.gst()+" "+strings.Join(args, " ")+" | "+c.Ffmpeg+" "+strings.Join(secondArgs, " ")))
		cmd = exec.CommandContext(ctx, c.gst(), args...)
		if src.Idle != nil && encoder != "copy" {
			// The measured pictures come on fd 3 (§38.10).
			r, w, err := os.Pipe()
			if err != nil {
				return err
			}
			cmd.ExtraFiles = []*os.File{w}
			defer r.Close()
			dw, dh := darkSize(src.Size)
			darkPipe = func() {
				w.Close()
				go readDark(r, dw, dh, src.Idle.threshold(), func() {
					if c.OnDark != nil {
						c.OnDark()
					}
				})
			}
			defer w.Close()
		}
	} else {
		encoder := src.Encoder
		if encoder == "" || encoder == "auto" {
			if src.Format == "h264" || src.Format == "h265" || strings.HasPrefix(strings.ToLower(src.Input), "rtsp") {
				encoder = "copy"
			} else {
				if c.Encoder == "" {
					c.Encoder = PickEncoder(ctx, c.Ffmpeg, c.Log)
					c.Log.Info("encoder", "source", src.Alias, "chosen", c.Encoder)
				}
				encoder = c.Encoder
			}
		}
		c.begin(encoder, ceiling, keyframe)
		if c.Remux && !Remuxed(encoder) {
			// Forced: the first stage writes TS as a remuxed encoder's does.
			RemuxEncoders[encoder] = true
			defer delete(RemuxEncoders, encoder)
		}
		remux = Remuxed(encoder)
		split = c.splits(src, remux)
		args := captureArgs(src, encoder, ceiling, keyframe, split && !remux)
		cmdline := c.Ffmpeg + " " + strings.Join(args, " ")
		if remux {
			secondArgs = remuxArgs(src.aacArchive(), src.fragment(), split)
			cmdline += " | " + c.Ffmpeg + " " + strings.Join(secondArgs, " ")
		}
		c.Log.Info("capture", "source", src.Alias, "cmd", sanitize.Redact(cmdline))
		cmd = exec.CommandContext(ctx, c.Ffmpeg, args...)
	}
	cmd.Env = append(os.Environ(), "AV_LOG_FORCE_NOCOLOR=1")
	stopped := stopGracefully(cmd, true, stopGrace)
	defer stopped()
	c.applyControls()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer stdout.Close()
	// Give exec a Writer so Wait joins its own copying goroutine before it
	// closes the pipe. StderrPipe would let Wait discard unread diagnostics
	// when the process exits before our scanner gets scheduled.
	stderr := &captureDiagnostics{capture: c, sanitize: sanitize}
	cmd.Stderr = stderr
	defer stderr.finish()
	// The second stage (§38.3), when the encoder needs one: the first's
	// TS in, fragmented MP4 out.
	var second *exec.Cmd
	first := stdout
	var secondStderr *captureDiagnostics
	if remux {
		if secondArgs == nil {
			secondArgs = RemuxArgs(src.aacArchive(), src.fragment())
		}
		second = exec.CommandContext(ctx, c.Ffmpeg, secondArgs...)
		second.Env = cmd.Env
		// It ends when the first stage does, having written what that
		// flushed on its way out.
		secondStopped := stopGracefully(second, false, stopGrace)
		defer secondStopped()
		second.Stdin = stdout
		out, err := second.StdoutPipe()
		if err != nil {
			return err
		}
		defer out.Close()
		secondStderr = &captureDiagnostics{capture: c, sanitize: sanitize}
		second.Stderr = secondStderr
		defer secondStderr.finish()
		stdout = out
	}
	var live *liveOutput
	if split {
		muxer := cmd
		if second != nil {
			muxer = second
		}
		var err error
		if live, err = c.newLiveOutput(muxer); err != nil {
			return err
		}
		defer live.close()
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	if darkPipe != nil {
		darkPipe()
	}
	if second != nil {
		if err := second.Start(); err != nil {
			cancel()
			cmd.Wait()

			return err
		}
	}
	c.mu.Lock()
	c.up = true
	c.started = time.Now()
	began := c.started
	c.mu.Unlock()
	if live != nil {
		c.readLive(live)
	}
	seen := &fragmentSeen{r: stdout}
	read(seen)
	// Nothing more is recorded of this process, so it is to end. One that
	// does not, a first stage whose second died or a stream the reader gave
	// up on, is ended; what it still writes is taken from it, since a stage
	// held up in a write does not end cleanly.
	late := time.AfterFunc(endGrace, cancel)
	defer late.Stop()
	go io.Copy(io.Discard, stdout)
	if second != nil {
		go io.Copy(io.Discard, first)
	}
	err = cmd.Wait()
	stderr.finish()
	if second != nil {
		if err2 := second.Wait(); err == nil {
			err = err2
		}
		secondStderr.finish()
	}
	if live != nil {
		live.join()
	}
	// Both Wait calls have joined their diagnostic callbacks before clearing
	// attempt state or releasing the credential lease.
	c.mu.Lock()
	c.up = false
	c.cancel = nil
	kicked := c.kicked
	c.mu.Unlock()
	if kicked {
		return errKicked
	}
	c.splitEnded(split, seen.any, time.Since(began))
	if err != nil {
		return err
	}

	return fmt.Errorf("capture ended")
}

// scanStderr reads what a stage says on stderr: the dark detector's lines,
// the muxer's refusal of the audio, and the rest as the last error.
func (c *Capture) scanStderr(stderr io.Reader) {
	c.scanStderrWith(stderr, credential.InputSanitizer(c.Source.Input))
}
func (c *Capture) scanStderrWith(stderr io.Reader, sanitize credential.Sanitizer) {
	sc := bufio.NewScanner(stderr)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		c.stderrLine(sc.Text(), sanitize)
	}
}

func (c *Capture) stderrLine(raw string, sanitize credential.Sanitizer) {
	line := sanitize.Redact(strings.TrimSpace(raw))
	if line == "" {
		return
	}
	if c.OnLine != nil && c.OnLine(line) {
		return
	}
	if c.audioRefused(line) || c.splitRefused(line) {
		return
	}
	c.taskFailed(line)
	c.inputRefused(line, sanitize)
	if c.Source.Idle != nil && !c.Source.gstreamer() && !strings.HasPrefix(line, "[") {
		// At info level ffmpeg also describes its inputs and
		// outputs at the start; what a component says is tagged.
		// GStreamer measures elsewhere and says only what is wrong.
		return
	}
	c.mu.Lock()
	c.lastErr = line
	c.mu.Unlock()
	c.Log.Info("ffmpeg", "source", c.Source.Alias, "line", line)
}

// captureDiagnostics is owned by one command's exec copying goroutine. It
// frames complete lines before redaction; a split write cannot expose a partial
// credential to OnLine or logs. finish runs only after Wait joins that goroutine.
type captureDiagnostics struct {
	capture  *Capture
	sanitize credential.Sanitizer
	pending  []byte
	discard  bool
}

func (w *captureDiagnostics) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		end := bytes.IndexByte(p, '\n')
		size := len(p)
		if end >= 0 {
			size = end
		}
		if !w.discard {
			if len(w.pending)+size > 1<<20 {
				clear(w.pending)
				w.pending = nil
				w.discard = true
			} else {
				w.pending = append(w.pending, p[:size]...)
			}
		}
		p = p[size:]
		if end < 0 {
			break
		}
		if !w.discard {
			w.capture.stderrLine(string(w.pending), w.sanitize)
		}
		clear(w.pending)
		w.pending = w.pending[:0]
		w.discard = false
		p = p[1:]
	}
	return n, nil
}

func (w *captureDiagnostics) finish() {
	if !w.discard && len(w.pending) > 0 {
		w.capture.stderrLine(string(w.pending), w.sanitize)
	}
	clear(w.pending)
	w.pending = nil
	w.discard = false
}

// aacArchive says the archive's audio track is AAC: what a camera's copied
// audio is taken to be, or what `codec: aac` and a microphone make.
func (c SourceConfig) aacArchive() bool {
	codec := c.audioCodec()
	usb := strings.HasPrefix(c.Input, "v4l2:")
	silent := codec == "none" || (usb && !c.hasMic())

	return !silent && codec != "opus"
}

// LiveArgs is the ffmpeg command of the live helper (§38.7): a source's
// fragmented MP4 in, the same video and its audio as Opus out, in
// fragments of its own.
// The probe is kept short, since it is what a viewer waits for.
func LiveArgs(bitrate int64, frag time.Duration) []string {
	if bitrate <= 0 {
		bitrate = DefaultAudioBitrate
	}
	args := []string{
		"-hide_banner", "-loglevel", "warning", "-nostats",
		"-probesize", "262144", "-analyzeduration", "500000",
		"-f", "mp4", "-i", "pipe:0",
		"-map", "0:v:0", "-map", "0:a:0?",
		"-c:v", "copy", "-c:a", "libopus", "-b:a", strconv.FormatInt(bitrate, 10), "-ar:a", "48000",
		"-flush_packets", "1",
	}
	args = append(args, MuxArgs(frag)...)

	return append(args, "pipe:1")
}
