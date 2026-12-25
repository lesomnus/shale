package hostid

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
)

const (
	dmi     = api.HardwareIdKind_HARDWARE_ID_KIND_DMI
	machine = api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID
	uuid    = "4C4C4544-0042-3510-8054-B4C04F4A4D32"
)

// at points Sources into a directory of the test's: the DMI UUID, the
// unit's copy of it and the machine-id, each there when it is not empty.
func at(t *testing.T, product, unit, id string) {
	t.Helper()
	dir := t.TempDir()
	was := Sources
	t.Cleanup(func() { Sources = was })
	Sources = []Source{
		{Path: filepath.Join(dir, "product_uuid"), Kind: dmi},
		{Path: filepath.Join(dir, "copy"), Kind: dmi, Copy: true},
		{Path: filepath.Join(dir, "machine-id"), Kind: machine},
	}
	for i, v := range []string{product, unit, id} {
		if v != "" {
			require.NoError(t, os.WriteFile(Sources[i].Path, []byte(v+"\n"), 0o600))
		}
	}
}

func TestReadsTheUnitsCopy(t *testing.T) {
	x := require.New(t)
	at(t, "", uuid, "feed")
	v, err := Read()
	x.NoError(err)
	x.Equal(Identity{"4c4c4544-0042-3510-8054-b4c04f4a4d32", dmi}, v)
	before, err := ReadBefore(t.TempDir())
	x.NoError(err)
	x.Equal(Identity{"feed", machine}, before, "a release before the copy read this")

	at(t, "", "00000000-0000-0000-0000-000000000000", "feed")
	v, err = Read()
	x.NoError(err)
	x.Equal(Identity{"feed", machine}, v, "a UUID that names nothing is not one")
	x.Contains(Why(), "names no machine")
	x.Contains(Why(), "no such file")
}

func TestHeld(t *testing.T) {
	x := require.New(t)
	dir := t.TempDir()
	_, ok, err := Held(dir)
	x.NoError(err)
	x.False(ok)
	x.NoError(Hold(dir, Identity{"serial with a space", dmi}))
	v, ok, err := Held(dir)
	x.NoError(err)
	x.True(ok)
	x.Equal(Identity{"serial with a space", dmi}, v)

	x.NoError(os.WriteFile(heldPath(dir), []byte("garbage\n"), 0o600))
	_, _, err = Held(dir)
	x.Error(err, "not read as another machine")
}
