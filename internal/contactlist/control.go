package contactlist

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

type Lease struct {
	Epoch      string    `json:"epoch"`
	MountID    string    `json:"mount_id"`
	PGSystemID string    `json:"postgres_system_id"`
	ObservedAt time.Time `json:"observed_at"`
	Allow      *bool     `json:"allow"`
}

type GraphPressure struct {
	Lease
	Generation    uint64 `json:"generation"`
	Digest        string `json:"digest"`
	Tier          *int   `json:"max_tier"`
	Recovery      bool   `json:"recovery,omitempty"`
	RetireUnspent bool   `json:"retire_unspent,omitempty"`
	Mutate        bool   `json:"mutate"`
	Maintenance   *bool  `json:"maintenance"`
}

func ReadControl(path string, value any) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return nil, errors.New("invalid bootstrap file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return nil, err
	}
	if len(raw) > 4096 {
		return nil, errors.New("invalid bootstrap file")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("unexpected bootstrap file contents")
	}
	return raw, nil
}
