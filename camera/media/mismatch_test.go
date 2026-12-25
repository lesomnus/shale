package media_test

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/credential"
	"github.com/lesomnus/shale/camera/media"
)

// The credential path sanitizes errors down to their class. What differed
// must come through it, and nothing of the credential with it.
func TestMismatchSaysWhatDifferedThroughTheCredentialPath(t *testing.T) {
	scope := camera.EnrollmentScope{TenantID: "tenant", SetID: "s", ProducerID: "p", NetworkID: "lan"}
	store := credential.FileProvider{Dir: filepath.Join(t.TempDir(), "private")}
	ref, err := store.Prepare(t.Context(), scope, camera.AuthStreaming, "input", camera.CredentialMaterial{Username: "camera", Password: "hidden-secret"})
	if err != nil {
		t.Fatal(err)
	}
	// Five seconds at 30 fps, a keyframe every 25 frames, arriving over 0.8 s.
	probe := script(t, "echo 'packet|stream_index=0|pts_time=0|dts_time=0|size=100|flags=K_'\nsleep 0.8\n"+gopPackets([]int{0, 25, 50, 75, 100, 125, 150}, false, false, false))
	v := media.Verifier{AuthProvider: store, NetworkScope: "lan", Ffprobe: probe}
	request := camera.MediaRequest{Scope: scope, NetworkScope: "lan", CredentialRef: &ref, Duration: time.Second,
		Profile: camera.MediaProfile{StreamURI: "rtsp://127.0.0.1:1/controlled"},
		Desired: camera.DesiredState{Codec: "h265", Width: 640, Height: 360, FPS: 15, Bitrate: 10, GOP: 10}}
	_, err = v.Verify(t.Context(), request)
	var mismatch *camera.MediaMismatchError
	if !errors.As(err, &mismatch) || !errors.Is(err, media.ErrMismatch) {
		t.Fatalf("mismatch lost its detail: %v", err)
	}
	got := map[string][2]string{}
	for _, d := range mismatch.Differences {
		got[d.Field] = [2]string{d.Expected, d.Measured}
	}
	bitrate := got[camera.PresetFieldBitrate]
	if bitrate[0] != "10" || bitrate[1] == "" {
		t.Fatalf("bitrate: %v", bitrate)
	}
	delete(got, camera.PresetFieldBitrate)
	want := map[string][2]string{camera.PresetFieldCodec: {"hevc", "h264"}, camera.PresetFieldResolution: {"640x360", "1920x1080"}, camera.PresetFieldFPS: {"15", "30"}, camera.PresetFieldGOP: {"10", "25"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if mismatch.RatesOnly() || strings.Contains(err.Error(), "hidden-secret") {
		t.Fatalf("wrong classification or text: %v", err)
	}
}

// Fewer frames than the camera is set to are measured and told, not refused.
func TestVerifierMeasuresAReducedRate(t *testing.T) {
	probe := script(t, "echo 'packet|stream_index=0|pts_time=0|dts_time=0|size=100|flags=K_'\nsleep 0.8\n"+gopPackets([]int{0, 25, 50, 75, 100, 125, 150}, false, false, false))
	v := media.Verifier{NetworkScope: "lan", Ffprobe: probe}
	request := camera.MediaRequest{Scope: camera.EnrollmentScope{TenantID: "tenant", NetworkID: "lan"}, NetworkScope: "lan", Duration: time.Second,
		Profile: camera.MediaProfile{StreamURI: "rtsp://127.0.0.1:1/controlled", FPS: 60},
		Desired: camera.DesiredState{Codec: "h264", FPS: 60}}
	got, err := v.Verify(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Complete || got.Profile.FPS < 29.9 || got.Profile.FPS > 30.1 {
		t.Fatalf("measured %+v", got)
	}
}
