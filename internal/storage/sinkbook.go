package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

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
