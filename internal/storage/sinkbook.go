package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/lesomnus/payday/pdid"
)

// A mount point is a directory whether or not its disk is mounted, so nothing
// at the path tells a disk that is not there from a new, empty one. What does
// is that the path had a sink before: the node keeps, in its state directory,
// which sink it found at each path (§22.2, §28.4).

const bookFile = "sinks.json"

// AcceptFile, made by an operator at a sink's path, has the node take what is
// there as the path's sink, once: a new disk where another one was. It is on
// the disk it is about, so it cannot be there when that disk is not.
const AcceptFile = ".shale-sink-accept"

// sinkBook is which sink was at each configured path.
type sinkBook struct {
	path string
	// fresh says there was no book: a node that never ran, or one that last
	// ran before there were books.
	fresh bool
	Sinks map[string]bookEntry `json:"sinks"`
}

type bookEntry struct {
	SinkId   string    `json:"sink_id"`
	DeviceId string    `json:"device_id"`
	Seen     time.Time `json:"seen"`
}

func openBook(dir string) (*sinkBook, error) {
	b := &sinkBook{path: filepath.Join(dir, bookFile), Sinks: map[string]bookEntry{}}
	v, err := os.ReadFile(b.path)
	if errors.Is(err, os.ErrNotExist) {
		b.fresh = true
		return b, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(v, b); err != nil {
		return nil, fmt.Errorf("%s: %w", b.path, err)
	}
	if b.Sinks == nil {
		b.Sinks = map[string]bookEntry{}
	}

	return b, nil
}

// put writes down which sink is at the path.
func (b *sinkBook) put(s *Sink) error {
	b.Sinks[s.Path] = bookEntry{SinkId: s.Id.String(), DeviceId: s.DeviceId, Seen: time.Now().UTC()}
	v, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}

	return writeDurable(b.path, v, 0o600)
}

// readLabel is the sink's label at a path; nil, nil when there is none.
func readLabel(path string) (*Label, error) {
	b, err := os.ReadFile(filepath.Join(path, LabelFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var l Label
	if err := json.Unmarshal(b, &l); err != nil {
		return nil, fmt.Errorf("sink %s: label: %w", path, err)
	}

	return &l, nil
}

// admitSink says whether what is at the configured path may be opened as its
// sink, before OpenSink makes one where there is none. ran says the node has
// run before, whether or not it kept a book then; at is the sink found now at
// each configured path.
func (b *sinkBook) admitSink(path string, ran bool, at map[string]string) error {
	if _, err := os.Lstat(filepath.Join(path, AcceptFile)); err == nil {
		return nil
	}
	had, known := b.Sinks[path]
	found := at[path]
	remedy := fmt.Sprintf("mount the disk; or, for this one to be the path's sink from now on, `touch %s` and start the node again (§28.4)", filepath.Join(path, AcceptFile))
	switch {
	case found == "" && known:
		return fmt.Errorf("sink %s: it had sink %s and has none now, so its disk is not there: %s", path, had.SinkId, remedy)
	case found == "" && b.fresh && ran:
		return fmt.Errorf("sink %s: there is no sink here, and this node ran before it kept a record of its sinks, so the disk may not be mounted: %s", path, remedy)
	case found != "" && known && found != had.SinkId:
		for _, id := range at {
			if id == had.SinkId {
				// The disks changed places.
				return nil
			}
		}

		return fmt.Errorf("sink %s: it had sink %s and has %s now: %s", path, had.SinkId, found, remedy)
	}

	return nil
}

// openSinks opens the configured sinks, each only if what is at its path is
// what was there before (§28.4). Development mode makes a sink wherever there
// is none.
func (n *Node) openSinks() error {
	book, err := openBook(n.cfg.StateDir)
	if err != nil {
		return err
	}
	at := map[string]string{}
	paths := make([]string, len(n.cfg.Sinks))
	for i, c := range n.cfg.Sinks {
		if paths[i], err = filepath.Abs(c.Path); err != nil {
			return err
		}
		l, err := readLabel(paths[i])
		if err != nil {
			return err
		}
		if l != nil {
			at[paths[i]] = l.SinkId
		}
	}
	// All of them first: a node that does not start makes no sink either.
	for _, p := range paths {
		if err := book.admitSink(p, n.agent.Id() != pdid.Nil, at); err != nil {
			if !n.cfg.Dev {
				return err
			}
			n.log.Warn("development mode: going on", "err", err.Error())
		}
	}
	for i, c := range n.cfg.Sinks {
		if at[paths[i]] == "" {
			n.log.Info("a new sink", "path", paths[i])
		}
		s, err := OpenSink(c, n.cfg.Marks)
		if err != nil {
			return err
		}
		s.log = n.log
		if _, dup := n.byId[s.Id]; dup {
			s.Close()
			return fmt.Errorf("sink %s is listed twice", s.Path)
		}
		n.sinks = append(n.sinks, s)
		n.byId[s.Id] = s
		if err := book.put(s); err != nil {
			return err
		}
		if err := os.Remove(filepath.Join(s.Path, AcceptFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		n.log.Info("sink", "id", s.Id.String(), "path", s.Path, "device", s.DeviceId, "fs", s.Caps.GetFilesystem(),
			"odirect", s.Caps.GetOdirect(), "fallocate", s.Caps.GetFallocate())
	}

	return nil
}
