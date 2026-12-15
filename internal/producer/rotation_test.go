package producer

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRotationValidatesCapturePath(t *testing.T) {
	for _, angle := range []float64{-361, 361, math.NaN(), math.Inf(1)} {
		require.ErrorContains(t, (SourceConfig{Rotation: angle}).ValidateRotation(), "between -360 and 360")
	}
	copied := SourceConfig{Input: "rtsp://camera/main", Format: "h264"}
	for _, angle := range []float64{-360, 0, 360} {
		copied.Rotation = angle
		require.NoError(t, copied.ValidateRotation())
	}
	copied.Rotation = 90
	require.ErrorContains(t, copied.ValidateRotation(), "explicit video encoder")
	copied.Encoder = "copy"
	require.ErrorContains(t, copied.ValidateRotation(), "encoder: copy")
	copied.Encoder = "libx264"
	require.NoError(t, copied.ValidateRotation())
	for _, source := range []SourceConfig{
		{Input: InputPush, Rotation: 90},
		{Command: "capture", Rotation: 90},
		{Input: "raw:fixture", Rotation: 90},
	} {
		require.ErrorContains(t, source.ValidateRotation(), "video decoded and encoded by the producer")
	}
}

func TestVAAPIRotationSharesTheVideoFilter(t *testing.T) {
	c := SourceConfig{
		Input: "v4l2:/dev/video0", Format: "mjpeg", Rotation: 270,
		Idle:            &IdleConfig{DarkAfter: time.Minute},
		ExtraOutputArgs: []string{"-vf", "format=nv12,hwupload", "-bf", "0"},
	}
	require.NoError(t, c.ValidateRotation())
	args := strings.Join(Args(c, "h264_vaapi", 2_000_000, 2*time.Second), " ")
	require.Equal(t, 1, strings.Count(args, " -vf "))
	require.Contains(t, args, "nullsink;[v]null,format=nv12,hwupload,transpose_vaapi=cclock")
	require.Contains(t, args, "-pix_fmt vaapi")
	require.Contains(t, args, "-bf 0")

	c.Rotation = 22.5
	args = strings.Join(Args(c, "h264_vaapi", 2_000_000, 2*time.Second), " ")
	require.Contains(t, args, "nullsink;[v]null,rotate=")
	require.Contains(t, args, ":c=black,format=nv12,hwupload")
	require.NotContains(t, args, "transpose_vaapi")

	c.ExtraOutputArgs = []string{"-vf", "split[a][b];[b]nullsink;[a]null"}
	require.ErrorContains(t, c.ValidateRotation(), "one unlabeled video filter chain")
}

func TestRotationEncodesOrientedFrames(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("no ffmpeg")
	}
	ffprobe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("no ffprobe")
	}
	// One landscape frame with a red mark off both axes. Check both the
	// dimensions and the mark's new position after encoding and decoding.
	var ppm bytes.Buffer
	fmt.Fprintln(&ppm, "P6\n64 40\n255")
	for y := range 40 {
		for x := range 64 {
			if x >= 9 && x <= 19 && y >= 4 && y <= 14 {
				ppm.Write([]byte{255, 0, 0})
			} else {
				ppm.Write([]byte{0, 0, 0})
			}
		}
	}
	input := filepath.Join(t.TempDir(), "mark.ppm")
	require.NoError(t, os.WriteFile(input, ppm.Bytes(), 0600))

	for _, tc := range []struct {
		angle      float64
		w, h, x, y int
	}{
		{360, 64, 40, 14, 9},
		{90, 40, 64, 30, 14},
		{-90, 40, 64, 9, 49},
		{180, 64, 40, 49, 30},
		{30.5, 76, 68, 28, 15},
		{-30.5, 76, 68, 17, 33},
	} {
		t.Run(fmt.Sprintf("%g", tc.angle), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			source := SourceConfig{
				Input: input, Rotation: tc.angle, Fps: 25,
				Audio:          &AudioConfig{Codec: "none"},
				EncoderOptions: map[string]string{"threads": "1"},
			}
			var stderr bytes.Buffer
			encode := exec.CommandContext(ctx, ffmpeg, Args(source, "libx264", 2_000_000, 2*time.Second)...)
			encode.Stderr = &stderr
			mp4, err := encode.Output()
			require.NoError(t, err, stderr.String())
			probe := exec.CommandContext(ctx, ffprobe, "-v", "error", "-select_streams", "v:0",
				"-show_entries", "stream=width,height", "-of", "csv=p=0:s=x", "pipe:0")
			probe.Stdin = bytes.NewReader(mp4)
			out, err := probe.Output()
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%dx%d", tc.w, tc.h), strings.TrimSpace(string(out)))
			decode := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-i", "pipe:0", "-frames:v", "1",
				"-threads", "1", "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1")
			decode.Stdin = bytes.NewReader(mp4)
			pixels, err := decode.Output()
			require.NoError(t, err)
			require.Len(t, pixels, tc.w*tc.h*3)
			pos := (tc.y*tc.w + tc.x) * 3
			require.Greater(t, pixels[pos], byte(180), "red marker follows the declared turn")
			require.Less(t, pixels[pos+1], byte(40))
			require.Less(t, pixels[pos+2], byte(40))
		})
	}
}
