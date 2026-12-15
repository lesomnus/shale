package producer

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ValidateRotation checks that capture has decoded video available to rotate.
// A full turn has the same meaning as zero, including on copied streams.
func (c SourceConfig) ValidateRotation() error {
	if math.IsNaN(c.Rotation) || c.Rotation < -360 || c.Rotation > 360 {
		return fmt.Errorf("rotation must be between -360 and 360 degrees")
	}
	if rotationAngle(c.Rotation) == 0 {
		return nil
	}
	switch {
	case c.Command != "", c.Input == InputPush, strings.HasPrefix(c.Input, "raw:"), c.Kind == KindRaw:
		return fmt.Errorf("rotation needs video decoded and encoded by the producer")
	case c.Encoder == "copy":
		return fmt.Errorf("rotation requires a video encoder; encoder: copy passes through compressed video")
	case c.Encoder == "" || c.Encoder == "auto":
		format := strings.ToLower(c.Format)
		if format == "h264" || (!c.gstreamer() && (format == "h265" || strings.HasPrefix(strings.ToLower(c.Input), "rtsp"))) {
			return fmt.Errorf("rotation on a passthrough source requires an explicit video encoder")
		}
	}
	for _, arg := range c.ExtraInputArgs {
		name, _, _ := strings.Cut(arg, "=")
		if videoFilterOption(strings.TrimPrefix(name, "-")) {
			return fmt.Errorf("rotation takes a custom video filter in extra_output_args")
		}
	}
	for name := range c.EncoderOptions {
		if videoFilterOption(name) {
			return fmt.Errorf("rotation takes a custom video filter in extra_output_args")
		}
	}
	_, _, err := rotationOutputArgs(c.ExtraOutputArgs)
	return err
}

// rotationAngle keeps equivalent angles on the same filter path.
func rotationAngle(degrees float64) float64 {
	angle := math.Mod(degrees, 360)
	switch {
	case angle > 180:
		return angle - 360
	case angle <= -180:
		return angle + 360
	}
	return angle
}

func videoFilterOption(name string) bool {
	switch name {
	case "vf", "filter", "filter:0", "filter:v", "filter:v:0",
		"filter_complex", "filter_complex_script", "lavfi",
		"filter_script", "filter_script:0", "filter_script:v", "filter_script:v:0":
		return true
	}
	return false
}

// A single unlabeled video filter chain can be appended to the rotation.
// Custom graphs with their own links cannot safely be spliced into it.
func rotationOutputArgs(args []string) ([]string, string, error) {
	var rest []string
	var filter string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		name, _, inline := strings.Cut(arg, "=")
		if !strings.HasPrefix(name, "-") || !videoFilterOption(name[1:]) {
			rest = append(rest, arg)
			continue
		}
		switch name {
		case "-vf", "-filter:v", "-filter:v:0", "-filter:0":
			if !inline && filter == "" && i+1 < len(args) {
				filter = strings.TrimSpace(args[i+1])
				if filter != "" && !strings.HasPrefix(filter, "-") && !strings.ContainsAny(filter, ";[]") {
					i++
					continue
				}
			}
		}
		return nil, "", fmt.Errorf("rotation supports one unlabeled video filter chain in extra_output_args")
	}
	return rest, filter, nil
}

const vaapiUpload = "format=nv12,hwupload"

func rotatedVideoFilter(measure, custom string, angle float64, encoder string) string {
	var filters []string
	if measure != "" {
		// The rotation belongs to the recording branch, after the dark
		// measurement branches off. Its black borders are not a dark scene.
		filters = append(filters, measure)
	}
	if encoder == "h264_vaapi" && (custom == "" || custom == vaapiUpload) {
		var direction string
		switch angle {
		case 90:
			direction = "clock"
		case -90:
			direction = "cclock"
		case 180:
			direction = "reversal"
		}
		if direction != "" {
			return strings.Join(append(filters, vaapiUpload, "transpose_vaapi="+direction), ",")
		}
		custom = vaapiUpload
	}
	filters = append(filters, softwareRotationFilter(angle))
	if custom != "" {
		filters = append(filters, custom)
	}
	return strings.Join(filters, ",")
}

func softwareRotationFilter(angle float64) string {
	switch angle {
	case 90:
		return "transpose=clock"
	case -90:
		return "transpose=cclock"
	case 180:
		return "hflip,vflip"
	}
	// A subsampled encoder needs even dimensions. The expanded canvas
	// retains the corners of the source instead of cropping them.
	radians := strconv.FormatFloat(angle*math.Pi/180, 'g', -1, 64)
	return fmt.Sprintf("rotate=%[1]s:ow=ceil(rotw(%[1]s)/2)*2:oh=ceil(roth(%[1]s)/2)*2:c=black", radians)
}

func rotatedSize(angle float64, width, height int) (int, int) {
	switch angle {
	case 0, 180:
		return width, height
	case 90, -90:
		return height, width
	}
	sin, cos := math.Sincos(angle * math.Pi / 180)
	w, h := float64(width), float64(height)
	return roundEven(w*math.Abs(cos) + h*math.Abs(sin)), roundEven(w*math.Abs(sin) + h*math.Abs(cos))
}

func roundEven(n float64) int { return int(math.Ceil(n/2)) * 2 }

func gstRotationArgs(angle float64, width, height int) []string {
	switch angle {
	case 0:
		return nil
	case 90:
		return []string{"videoflip", "video-direction=90r", "!"}
	case -90:
		return []string{"videoflip", "video-direction=90l", "!"}
	case 180:
		return []string{"videoflip", "video-direction=180", "!"}
	}
	// rotate does not change caps. Center the input on a square that can
	// contain it at any angle, then crop the rotated black canvas to its box.
	canvas := roundEven(math.Hypot(float64(width), float64(height)))
	outW, outH := rotatedSize(angle, width, height)
	radians := strconv.FormatFloat(-angle*math.Pi/180, 'g', -1, 64) // rotate uses the opposite sign
	return []string{
		"videoconvert", "!", "video/x-raw,format=AYUV", "!",
		"videobox", "autocrop=true", "!", fmt.Sprintf("video/x-raw,width=%d,height=%d", canvas, canvas), "!",
		"rotate", "angle=" + radians, "!",
		"videobox", "autocrop=true", "!", fmt.Sprintf("video/x-raw,width=%d,height=%d", outW, outH), "!",
	}
}
