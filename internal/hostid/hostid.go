// Package hostid reads the hardware identity a host joins with (§33.4).
//
// The order is fixed and not configurable (§36.1): the DMI product UUID, the
// device-tree serial number on boards without DMI such as a Raspberry Pi,
// and only then /etc/machine-id, which does not survive a reinstall and is
// reported as such. The UUID is root's to read, so for a service that is not
// root the unit leaves a copy (deploy/systemd).
package hostid

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lesomnus/shale/api"
)

// Identity is what was read and where it came from.
type Identity struct {
	Id   string
	Kind api.HardwareIdKind
}

// Source is a file an identity is read from.
type Source struct {
	Path string
	Kind api.HardwareIdKind
	// Copy is the unit's copy of a file only root reads, which no release
	// before it read.
	Copy bool
}

// Sources is the files tried, in order. A test may point them elsewhere.
var Sources = []Source{
	{Path: "/sys/class/dmi/id/product_uuid", Kind: api.HardwareIdKind_HARDWARE_ID_KIND_DMI},
	{Path: "/run/shale-host/product_uuid", Kind: api.HardwareIdKind_HARDWARE_ID_KIND_DMI, Copy: true},
	{Path: "/sys/firmware/devicetree/base/serial-number", Kind: api.HardwareIdKind_HARDWARE_ID_KIND_DEVICE_TREE},
	{Path: "/etc/machine-id", Kind: api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID},
}

// Read answers the first identity found.
func Read() (Identity, error) { return read(Sources) }

// Why says what became of each source better than /etc/machine-id, for the
// line a host logs when it falls back to that.
func Why() string {
	var out []string
	for _, s := range Sources {
		if s.Kind == api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID {
			continue
		}
		if _, err := os.ReadFile(s.Path); err != nil {
			out = append(out, err.Error())
		} else {
			out = append(out, s.Path+": names no machine")
		}
	}

	return strings.Join(out, "; ")
}

func read(sources []Source) (Identity, error) {
	for _, s := range sources {
		b, err := os.ReadFile(s.Path)
		if err != nil {
			continue
		}

		// A device-tree string is NUL-terminated.
		v := strings.TrimSpace(strings.TrimRight(string(b), "\x00\n"))
		if v == "" {
			continue
		}

		// Some boards ship a DMI UUID of all zeros or all Fs, which names
		// nothing.
		if s.Kind == api.HardwareIdKind_HARDWARE_ID_KIND_DMI && placeholder(v) {
			continue
		}

		return Identity{Id: strings.ToLower(v), Kind: s.Kind}, nil
	}

	return Identity{}, errors.New("hostid: no hardware identity found")
}

// ReadOr answers the first identity found, and when the machine offers none
// at all (a container with no DMI and no machine-id), one made up once and
// kept in `dir`. It is reported as MACHINE_ID: it does not survive losing
// the directory, and the host says so.
func ReadOr(dir string) (Identity, error) { return readOr(dir, Sources) }

// ReadBefore is ReadOr as releases before the unit's copy did it: what a
// host such a release had adopted joined under.
func ReadBefore(dir string) (Identity, error) {
	return readOr(dir, slices.DeleteFunc(slices.Clone(Sources), func(s Source) bool { return s.Copy }))
}

func readOr(dir string, sources []Source) (Identity, error) {
	if v, err := read(sources); err == nil {
		return v, nil
	}
	p := filepath.Join(dir, "host-id")
	if b, err := os.ReadFile(p); err == nil {
		if v := strings.TrimSpace(string(b)); v != "" {
			return Identity{Id: v, Kind: api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID}, nil
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return Identity{}, err
	}
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return Identity{}, err
	}
	v := hex.EncodeToString(b)
	if err := os.WriteFile(p, []byte(v+"\n"), 0o600); err != nil {
		return Identity{}, err
	}

	return Identity{Id: v, Kind: api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID}, nil
}

func heldPath(dir string) string { return filepath.Join(dir, "hardware-id") }

// Held is the identity a host was adopted under, as Hold wrote it down in
// its state directory; false when none was.
func Held(dir string) (Identity, bool, error) {
	b, err := os.ReadFile(heldPath(dir))
	if errors.Is(err, os.ErrNotExist) {
		return Identity{}, false, nil
	}
	if err != nil {
		return Identity{}, false, err
	}
	kind, id, ok := strings.Cut(strings.TrimSpace(string(b)), " ")
	k, known := api.HardwareIdKind_value[kind]
	if !ok || !known || id == "" {
		return Identity{}, false, fmt.Errorf("%s: not `<kind> <id>`", heldPath(dir))
	}

	return Identity{Id: id, Kind: api.HardwareIdKind(k)}, true, nil
}

// Hold writes down the identity a host is adopted under. The row is found by
// it when the host joins again, so it outlives what the machine can read: an
// upgrade that reads a better one, or a boot at which one is not there.
func Hold(dir string, v Identity) error {
	if held, ok, err := Held(dir); err == nil && ok && held == v {
		return nil
	}
	tmp := heldPath(dir) + ".new"
	if err := os.WriteFile(tmp, []byte(v.Kind.String()+" "+v.Id+"\n"), 0o600); err != nil {
		return err
	}

	return os.Rename(tmp, heldPath(dir))
}

func placeholder(v string) bool {
	t := strings.Trim(strings.ToLower(v), "0-f")
	if t == "" {
		u := strings.ReplaceAll(strings.ToLower(v), "-", "")
		return strings.Trim(u, "0") == "" || strings.Trim(u, "f") == ""
	}

	return false
}
