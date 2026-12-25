package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
)

// The control plane refuses the general writes of every camera entity, so
// help does not offer them; what does their work is there instead.
func TestCameraCommandsOfferNoRefusedWrite(t *testing.T) {
	var c cmd.Config
	verbs := map[string]bool{}
	for _, group := range Cmd(&c).Commands {
		if !strings.HasPrefix(group.Name, "camera-") {
			continue
		}
		for _, v := range group.Commands {
			require.NotContains(t, []string{"add", "patch", "erase"}, v.Name, group.Name)
			verbs[group.Name+" "+v.Name] = true
		}
	}
	for _, v := range []string{
		"camera-network configure", "camera-device claim", "camera-device observe",
		"camera-assignment assign", "camera-assignment snapshot", "camera-assignment handover",
		"camera-binding bind", "camera-binding set-collect",
		"camera-credential import", "camera-credential verify", "camera-credential revoke",
		"camera-worker adopt", "camera-worker pending", "camera-policy enroll", "camera-job get",
	} {
		require.True(t, verbs[v], v)
	}
}

func TestReadCameraMaterial(t *testing.T) {
	const secret = "never-said"
	write := func(text string, mode os.FileMode) string {
		path := filepath.Join(t.TempDir(), "account.json")
		require.NoError(t, os.WriteFile(path, []byte(text), mode))
		return path
	}
	good := `{"username":"admin","password":"` + secret + `"}`
	v, err := readCameraMaterial(nil, write(good, 0600))
	require.NoError(t, err)
	require.Equal(t, cameraMaterial{"admin", secret}, v)
	v, err = readCameraMaterial(strings.NewReader(good), "-")
	require.NoError(t, err)
	require.Equal(t, secret, v.Password)

	link := filepath.Join(t.TempDir(), "link")
	require.NoError(t, os.Symlink(write(good, 0600), link))
	for name, path := range map[string]string{
		"readable by others": write(good, 0640),
		"a link":             link,
		"absent":             filepath.Join(t.TempDir(), "absent"),
		"another field":      write(`{"username":"admin","password":"`+secret+`","token":"x"}`, 0600),
		"two documents":      write(good+good, 0600),
		"no JSON":            write(secret, 0600),
		"unnamed":            "",
	} {
		_, err := readCameraMaterial(nil, path)
		require.Error(t, err, name)
		require.NotContains(t, err.Error(), secret, name)
	}
}

func TestReadCredentialReference(t *testing.T) {
	want := api.CameraCredentialReference_builder{Provider: "cp", Id: "a", Version: "b", Purpose: "management"}.Build()
	alone := `{"provider":"cp","id":"a","version":"b","purpose":"management"}`
	answer := `{"credential":` + alone + `,"deviceId":"AAAA","revoked":false}`
	path := filepath.Join(t.TempDir(), "reference.json")
	require.NoError(t, os.WriteFile(path, []byte(answer), 0644))
	for _, v := range []string{alone, answer, path} {
		got, err := readCredentialReference(v)
		require.NoError(t, err)
		require.True(t, want.GetId() == got.GetId() && want.GetVersion() == got.GetVersion() && want.GetPurpose() == got.GetPurpose())
	}
	// The wrong file, an account's, is not repeated.
	_, err := readCredentialReference(`{"username":"admin","password":"never-said"}`)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "never-said")
}
