package storage

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// syncDir makes the names in a directory durable. A filesystem that has no
// fsync for directories has nothing to ask.
func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOTSUP) {
		return err
	}

	return nil
}

// writeDurable replaces a small file: after it, and after a crash at any point
// of it, the file is whole, the old one or the new.
func writeDurable(path string, b []byte, mode os.FileMode) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}

	return syncDir(filepath.Dir(path))
}

// mkdirs makes the directory of a file about to be made.
func (s *Sink) mkdirs(dir string) error {
	if _, err := os.Stat(dir); err == nil {
		return nil
	}
	s.linkedMu.Lock()
	for p := dir; len(p) > len(s.Path); p = filepath.Dir(p) {
		delete(s.linked, p)
	}
	s.linkedMu.Unlock()

	return os.MkdirAll(dir, 0o755)
}

// syncName makes the name of a file in dir durable: dir itself, every time,
// and the directories down to it from the sink's root, once each, since they
// stay.
func (s *Sink) syncName(dir string) error {
	if err := syncDir(dir); err != nil {
		return err
	}
	var made []string
	s.linkedMu.Lock()
	for p := dir; len(p) > len(s.Path) && !s.linked[p]; p = filepath.Dir(p) {
		made = append(made, p)
	}
	s.linkedMu.Unlock()
	for _, p := range made {
		if err := syncDir(filepath.Dir(p)); err != nil {
			return err
		}
	}
	s.linkedMu.Lock()
	defer s.linkedMu.Unlock()
	if s.linked == nil || len(s.linked) > 4096 {
		s.linked = map[string]bool{}
	}
	for _, p := range made {
		s.linked[p] = true
	}

	return nil
}
