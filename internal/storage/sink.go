package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
)

// DomSink is the domain byte of a Sink (§35.3), which the node mints sink
// identifiers with.
const DomSink pdid.Domain = 14

// LabelFile is the sink label at a sink's root (§23.1).
const LabelFile = ".shale-sink"

// Label is what the file holds.
type Label struct {
	SinkId   string    `json:"sink_id"`
	DeviceId string    `json:"device_id"`
	Created  time.Time `json:"created"`
	Version  int       `json:"version"`
}

// SinkConfig is one sink as configured (§22.2).
type SinkConfig struct {
	Path     string
	Capacity int64
	// Device declares the device identity instead of reading it from the
	// block device: for tests, and for volumes with no disk behind them.
	Device string
	// ReadAhead is how many read chunks past the one being sent a read
	// fetches in advance (§17.3); zero fetches each when it is needed.
	ReadAhead int
	// DeviceWorkers is how many jobs the sink's device runs at once (§24);
	// zero or one is one at a time. Sinks on one device must agree.
	DeviceWorkers int
}

// Bounds of the per-sink read settings.
const (
	MaxReadAhead     = 8
	MaxDeviceWorkers = 16
)

// Watermarks are the free-space thresholds as fractions of capacity (§21.1).
type Watermarks struct {
	Critical float64
	Low      float64
	Target   float64
}

// DefaultWatermarks are 3% / 5% / 8%.
var DefaultWatermarks = Watermarks{Critical: 0.03, Low: 0.05, Target: 0.08}

// Sink is one sink this node serves.
type Sink struct {
	Id       pdid.Id
	Path     string
	Label    Label
	DeviceId string
	// Capacity is the declared capacity, or zero for a whole filesystem.
	Capacity int64
	// ReadAhead and DeviceWorkers are as configured (SinkConfig).
	ReadAhead     int
	DeviceWorkers int
	Caps          *api.SinkCapabilities
	Index         *Index
	Marks         Watermarks

	// accept is what the CP told the node, or what the node decided under
	// pressure; serve is whether the CP lets this node serve the sink at all
	// (§28.3).
	accept  atomic.Bool
	serve   atomic.Bool
	uploads atomic.Int64
	// critical is that the sink went under its critical watermark and has not
	// been back over the low one since (§21.1); only Pressure sets it. dry is
	// that GC said it has nothing to reclaim there.
	critical atomic.Bool
	dry      atomic.Bool

	// ioErrors and failedWrites count the device's failures under this sink
	// since the node started (§27). excluded is when one last happened on the
	// sink's device, in Unix nanoseconds, while the CP has not answered a
	// heartbeat that said so.
	ioErrors     atomic.Int64
	failedWrites atomic.Int64
	excluded     atomic.Int64

	// root is the sink's directory as it was opened, for as long as it is what
	// is at Path; gone is why it no longer is, and then there is no root. The
	// open directory keeps the filesystem from being unmounted, and its device
	// number from being given to another.
	rootMu   sync.RWMutex
	root     *os.File
	gone     string
	declared string
	log      *slog.Logger

	// linked are the directories whose own names are durable (syncName).
	linkedMu sync.Mutex
	linked   map[string]bool

	// reserved is what open uploads may still write, counted against a
	// declared capacity.
	mu       sync.Mutex
	reserved int64
	warnings []string
}

// OpenSink prepares a sink: the directory, its label, its device, and the
// capability probe. A sink whose filesystem has no user xattrs is refused.
func OpenSink(c SinkConfig, marks Watermarks) (*Sink, error) {
	path, err := filepath.Abs(c.Path)
	if err != nil {
		return nil, err
	}
	if c.ReadAhead < 0 || c.ReadAhead > MaxReadAhead {
		return nil, fmt.Errorf("sink %s: read_ahead must be 0 to %d", path, MaxReadAhead)
	}
	if c.DeviceWorkers < 0 || c.DeviceWorkers > MaxDeviceWorkers {
		return nil, fmt.Errorf("sink %s: device_workers must be 1 to %d", path, MaxDeviceWorkers)
	}
	if err := os.MkdirAll(filepath.Join(path, "laminae"), 0o755); err != nil {
		return nil, err
	}

	s := &Sink{
		Path: path, Capacity: c.Capacity, ReadAhead: c.ReadAhead, DeviceWorkers: max(1, c.DeviceWorkers), Marks: marks, Index: NewIndex(),
		declared: c.Device, log: slog.Default(),
	}
	s.accept.Store(true)
	s.serve.Store(true)
	if s.root, err = os.Open(path); err != nil {
		return nil, err
	}
	if err := s.open(c); err != nil {
		s.Close()
		return nil, err
	}

	return s, nil
}

// identify is the device under the path, and its ZFS dataset if it is one.
func identify(path, declared string) (string, []string, *zfsDataset) {
	dev, warn := deviceIdentity(path)
	// A ZFS dataset: the pool is the device (§22.2).
	z := zfsOf(path)
	if z != nil && z.Guid != "" {
		dev, warn = "zfs:"+z.Guid, nil
	}
	if declared != "" {
		dev, warn = declared, nil
	}

	return dev, warn, z
}

func (s *Sink) open(c SinkConfig) error {
	path := s.Path
	dev, warn, z := identify(path, c.Device)
	s.DeviceId = dev
	s.warnings = append(s.warnings, warn...)

	if err := s.label(); err != nil {
		return err
	}

	caps, err := probe(path)
	if err != nil {
		return err
	}
	if z != nil {
		z.adjust(caps)
	}
	s.Caps = caps
	if !caps.GetXattr() {
		return fmt.Errorf("sink %s: the filesystem has no user xattrs, which the record needs (§22.2)", path)
	}
	if c.Capacity == 0 {
		switch {
		case z != nil && z.Quota > 0:
			// The dataset's quota is the capacity (§22.2).
			s.Capacity = z.Quota
		default:
			if shared, why := looksShared(path); shared {
				s.warnings = append(s.warnings, "no capacity declared on "+why+"; the whole filesystem counts")
			}
		}
	}

	return nil
}

// errSinkGone is an operation on a sink that is not at its path.
var errSinkGone = errors.New("the sink is not there")

// Present is nil while what is at the sink's path is the sink. A disk that was
// unmounted, or another one mounted over it, leaves a directory there that
// takes files as well as any: from then on the sink is out of service, and
// nothing found or not found under its path says anything of its files. Only
// Recheck takes it back.
func (s *Sink) Present() error {
	s.rootMu.RLock()
	gone := s.gone
	if gone == "" && s.root != nil {
		gone = s.moved()
	}
	s.rootMu.RUnlock()
	if gone == "" {
		return nil
	}

	s.rootMu.Lock()
	defer s.rootMu.Unlock()
	if s.gone == "" {
		s.gone = gone
		s.root.Close()
		s.root = nil
		s.log.Error("the sink is out of service: its disk is not at its path", "sink", s.Id.String(), "path", s.Path, "why", gone)
	}

	return fmt.Errorf("%w: %s: %s", errSinkGone, s.Path, s.gone)
}

// moved is why the path no longer is the directory that was opened, or "".
func (s *Sink) moved() string {
	var was, is unix.Stat_t
	if err := unix.Fstat(int(s.root.Fd()), &was); err != nil {
		return err.Error()
	}
	if err := unix.Stat(s.Path, &is); err != nil {
		return err.Error()
	}
	if was.Dev != is.Dev || was.Ino != is.Ino {
		return "another directory is at the path: unmounted, or mounted over"
	}

	return ""
}

// verify is nil when a file not found under the sink's path is not there: the
// sink is at its path, and so is the directory of its laminae.
func (s *Sink) verify() error {
	if err := s.Present(); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(s.Path, "laminae")); err != nil {
		return fmt.Errorf("%w: %w", errSinkGone, err)
	}

	return nil
}

// Recheck is Present, and takes a sink that was gone back in service once its
// own label, on its own device, is at the path again.
func (s *Sink) Recheck() error {
	err := s.Present()
	if err == nil {
		return nil
	}
	root, oerr := os.Open(s.Path)
	if oerr != nil {
		return err
	}
	l, lerr := readLabel(s.Path)
	if lerr != nil || l == nil || l.SinkId != s.Id.String() {
		root.Close()
		return err
	}
	if dev, _, _ := identify(s.Path, s.declared); dev != s.DeviceId {
		root.Close()
		return err
	}
	s.rootMu.Lock()
	s.root, s.gone = root, ""
	s.rootMu.Unlock()
	s.linkedMu.Lock()
	s.linked = nil
	s.linkedMu.Unlock()
	if err := s.Present(); err != nil {
		return err
	}
	s.log.Info("the sink is back in service", "sink", s.Id.String(), "path", s.Path)

	return nil
}

// Close lets go of the sink's directory.
func (s *Sink) Close() {
	s.rootMu.Lock()
	defer s.rootMu.Unlock()
	if s.root != nil {
		s.root.Close()
		s.root = nil
	}
}

// Sync makes everything written to the sink's filesystem so far durable.
func (s *Sink) Sync() error {
	// On a descriptor of its own: it may take long, and Present may not wait.
	s.rootMu.RLock()
	fd := -1
	var err error
	if s.root != nil {
		fd, err = unix.FcntlInt(s.root.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	}
	s.rootMu.RUnlock()
	if fd < 0 || err != nil {
		return err
	}
	defer unix.Close(fd)

	return unix.Syncfs(fd)
}

// exclude keeps new uploads off the sink until the CP has answered for it.
func (s *Sink) exclude() { s.excluded.Store(time.Now().UnixNano()) }

// Excluded is whether the node itself keeps new uploads off the sink, since
// its device failed and the CP has not said yet what it makes of that (§27).
func (s *Sink) Excluded() bool {
	at := s.excluded.Load()

	return at != 0 && time.Since(time.Unix(0, at)) < localExclusion
}

// label reads the label or writes a fresh one.
func (s *Sink) label() error {
	l, err := readLabel(s.Path)
	if err != nil {
		return err
	}
	if l == nil {
		s.Id = pdid.New(DomSink)
		s.Label = Label{SinkId: s.Id.String(), DeviceId: s.DeviceId, Created: time.Now().UTC(), Version: 1}
		b, err := json.MarshalIndent(s.Label, "", "  ")
		if err != nil {
			return err
		}

		return writeDurable(filepath.Join(s.Path, LabelFile), b, 0o644)
	}
	s.Label = *l
	id, err := pdid.Parse(l.SinkId)
	if err != nil || id.Domain() != DomSink {
		return fmt.Errorf("sink %s: label names %q, which is not a sink id", s.Path, l.SinkId)
	}
	s.Id = id
	if l.DeviceId != "" && l.DeviceId != s.DeviceId {
		// A directory copied onto another device: flagged, not trusted (§9).
		s.warnings = append(s.warnings, fmt.Sprintf("label says device %s, this is %s", l.DeviceId, s.DeviceId))
	}

	return nil
}

// Statfs is the filesystem's capacity and free space.
func (s *Sink) Statfs() (capacity, free int64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(s.Path, &st); err != nil {
		return 0, 0, err
	}

	return int64(st.Blocks) * int64(st.Bsize), int64(st.Bavail) * int64(st.Bsize), nil
}

// Free is the sink's free space by its own measure (§22.2): the worse of
// headroom within a declared capacity and the filesystem's real free space.
func (s *Sink) Free() (capacity, free int64) {
	fsCap, fsFree, err := s.Statfs()
	if err != nil {
		return s.Capacity, 0
	}
	if s.Capacity <= 0 {
		return fsCap, fsFree
	}
	s.mu.Lock()
	reserved := s.reserved
	s.mu.Unlock()
	used := s.Index.Bytes() + reserved
	head := s.Capacity - used
	if head < 0 {
		head = 0
	}
	if fsFree < head {
		head = fsFree
	}

	return s.Capacity, head
}

// Pressure is where the sink stands against its watermarks (§21.1): of its free
// space alone, but that a sink once CRITICAL is so until it is over the low
// watermark, so that one at the edge does not go back and forth.
func (s *Sink) Pressure() api.Pressure {
	capacity, free := s.Free()
	if capacity <= 0 {
		return api.Pressure_PRESSURE_NORMAL
	}
	ratio := float64(free) / float64(capacity)
	switch {
	case ratio < s.Marks.Critical:
		s.critical.Store(true)
		return api.Pressure_PRESSURE_CRITICAL
	case ratio >= s.Marks.Low:
		s.critical.Store(false)
		return api.Pressure_PRESSURE_NORMAL
	case s.critical.Load():
		return api.Pressure_PRESSURE_CRITICAL
	}

	return api.Pressure_PRESSURE_RECLAIM
}

// AcceptsWrites is whether a new upload may open here.
func (s *Sink) AcceptsWrites() bool {
	return s.serve.Load() && s.accept.Load() && !s.Excluded() && s.Pressure() != api.Pressure_PRESSURE_CRITICAL
}

// SetAccept is the CP's directive (§34.9).
func (s *Sink) SetAccept(v bool) { s.accept.Store(v) }

// SetServe is the CP's answer about attachment (§28.3).
func (s *Sink) SetServe(v bool) { s.serve.Store(v) }

// Serves is whether this node serves the sink.
func (s *Sink) Serves() bool { return s.serve.Load() }

// Reserve accounts for what an upload may write; negative releases.
func (s *Sink) Reserve(n int64) {
	s.mu.Lock()
	s.reserved += n
	if s.reserved < 0 {
		s.reserved = 0
	}
	s.mu.Unlock()
}

// Report is what a heartbeat says about the sink (§27).
func (s *Sink) Report() *api.SinkReport {
	capacity, free := s.Free()
	var newest *timestamppb.Timestamp
	if t := s.Index.Newest(); !t.IsZero() {
		newest = timestamppb.New(t)
	}
	s.mu.Lock()
	warnings := append([]string(nil), s.warnings...)
	s.mu.Unlock()

	return api.SinkReport_builder{
		SinkId:           s.Id.Bytes(),
		DeviceHardwareId: s.DeviceId,
		Path:             s.Path,
		Capacity:         capacity,
		Free:             free,
		Pressure:         s.Pressure(),
		UploadsInFlight:  s.uploads.Load(),
		Capabilities:     s.Caps,
		Warnings:         warnings,
		AcceptWrites:     s.AcceptsWrites(),
		Laminae:          int64(s.Index.Len()),
		DateNewest:       newest,
	}.Build()
}

// Warn adds a warning the heartbeat carries.
func (s *Sink) Warn(v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.warnings {
		if w == v {
			return
		}
	}
	s.warnings = append(s.warnings, v)
}

// Unwarn takes a warning back.
func (s *Sink) Unwarn(v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.warnings = slices.DeleteFunc(s.warnings, func(w string) bool { return w == v })
}

// FilePath is the file of a key, refusing keys that leave the sink.
func (s *Sink) FilePath(key string) (string, error) {
	if !strings.HasPrefix(key, "laminae/") || strings.Contains(key, "..") || strings.Contains(key, "\x00") {
		return "", fmt.Errorf("bad lamina key %q", key)
	}
	p := filepath.Join(s.Path, filepath.FromSlash(key))
	if !strings.HasPrefix(p, s.Path+string(filepath.Separator)) {
		return "", fmt.Errorf("bad lamina key %q", key)
	}

	return p, nil
}

// ParseCapacity reads "500GiB", "16TB", "1073741824".
func ParseCapacity(v string) (int64, error) {
	v = strings.TrimSpace(strings.ToUpper(v))
	if v == "" {
		return 0, nil
	}
	units := []struct {
		suffix string
		mult   float64
	}{
		{"TIB", 1 << 40}, {"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3},
		{"T", 1e12}, {"G", 1e9}, {"M", 1e6}, {"K", 1e3}, {"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(v, u.suffix) {
			n, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(v, u.suffix)), 64)
			if err != nil {
				return 0, err
			}

			return int64(n * u.mult), nil
		}
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("capacity %q: %w", v, err)
	}

	return n, nil
}

// probe tests what the sink's filesystem supports (§22.2).
func probe(path string) (*api.SinkCapabilities, error) {
	caps := api.SinkCapabilities_builder{}
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return nil, err
	}
	caps.Filesystem = fsName(st.Type)

	f, err := os.CreateTemp(path, ".shale-probe-*")
	if err != nil {
		return nil, err
	}
	name := f.Name()
	defer os.Remove(name)
	defer f.Close()

	// user xattrs, with a record-sized value.
	v := make([]byte, 200)
	if err := unix.Fsetxattr(int(f.Fd()), XattrName, v, 0); err == nil {
		caps.Xattr = true
		// Whether it stays inline is a property of the inode size, which
		// no portable call answers; assume yes on XFS and ZFS with
		// xattr=sa, and warn on ext4 whose default inode is too small.
		switch caps.Filesystem {
		case "xfs", "zfs":
			caps.InlineRecord = true
		case "ext4":
			caps.InlineRecord = true
			caps.Warnings = append(caps.Warnings, "ext4: the record stays inline only with `mkfs.ext4 -I 512` or larger")
		case "tmpfs", "overlay", "btrfs":
			caps.InlineRecord = true
		}
	}

	// fallocate(KEEP_SIZE).
	if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, 1<<20); err == nil {
		caps.Fallocate = true
	}

	// O_DIRECT.
	if d, err := os.OpenFile(name, os.O_WRONLY|unix.O_DIRECT, 0); err == nil {
		caps.Odirect = true
		d.Close()
	}

	return caps.Build(), nil
}

func fsName(t int64) string {
	switch uint32(t) {
	case 0x58465342:
		return "xfs"
	case 0xEF53:
		return "ext4"
	case 0x2FC12FC1:
		return "zfs"
	case 0x01021994:
		return "tmpfs"
	case 0x794C7630:
		return "overlay"
	case 0x9123683E:
		return "btrfs"
	case 0x6969:
		return "nfs"
	}

	return fmt.Sprintf("0x%x", uint32(t))
}

// looksShared guesses whether a directory sink sits on a filesystem it
// shares with other things: the root filesystem, or one with a lot else on
// it.
func looksShared(path string) (bool, string) {
	var a, b unix.Stat_t
	if err := unix.Stat(path, &a); err != nil {
		return false, ""
	}
	if err := unix.Stat("/", &b); err == nil && a.Dev == b.Dev {
		return true, "the root filesystem"
	}

	return false, ""
}

// deviceIdentity is the hardware identity of the device under a path (§9):
// the WWN or serial from sysfs, else the filesystem id.
func deviceIdentity(path string) (string, []string) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return "", []string{"cannot stat the sink: " + err.Error()}
	}
	major, minor := unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev))

	sys := fmt.Sprintf("/sys/dev/block/%d:%d", major, minor)
	if target, err := filepath.EvalSymlinks(sys); err == nil {
		dir := target
		// A partition: its parent is the disk.
		if _, err := os.Stat(filepath.Join(dir, "partition")); err == nil {
			dir = filepath.Dir(dir)
		}
		for _, name := range []string{"device/wwid", "wwid", "device/serial", "serial"} {
			if b, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
				if v := strings.TrimSpace(string(b)); v != "" {
					return "hw:" + strings.ToLower(strings.Join(strings.Fields(v), "_")), nil
				}
			}
		}
		if b, err := os.ReadFile(filepath.Join(dir, "dm/uuid")); err == nil {
			if v := strings.TrimSpace(string(b)); v != "" {
				return "dm:" + strings.ToLower(v), nil
			}
		}
	}

	// A volume Shale cannot see through: the filesystem's own id.
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err == nil {
		id := fmt.Sprintf("fs:%08x%08x", uint32(fs.Fsid.Val[0]), uint32(fs.Fsid.Val[1]))

		return id, []string{"device identity is the filesystem id; no block device is visible under " + path}
	}

	return fmt.Sprintf("dev:%d:%d", major, minor), []string{"device identity is the device number, which does not survive a reboot"}
}
