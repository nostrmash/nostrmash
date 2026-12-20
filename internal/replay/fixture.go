package replay

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// FixtureEntry is one deterministic replay input payload.
type FixtureEntry struct {
	RelayURL string          `json:"relay_url"`
	Payload  json.RawMessage `json:"payload"`
}

// Fixture is an ordered collection of relay payload entries.
type Fixture struct {
	Entries []FixtureEntry `json:"entries"`
}

const (
	maximumReplayBytes   = 16 * 1024 * 1024
	maximumReplayEntries = 4096
	maximumReplayFiles   = 128
)

// LoadFixture loads a replay fixture from a .ndjson file or a directory of .ndjson files.
// Directory mode is deterministic: files are loaded in lexicographic path order.
func LoadFixture(path string) (Fixture, error) {
	trimmedPath := strings.TrimSpace(path)
	if trimmedPath == "" {
		return Fixture{}, fmt.Errorf("fixture path is required")
	}

	info, err := os.Stat(trimmedPath)
	if err != nil {
		return Fixture{}, fmt.Errorf("stat fixture path: %w", err)
	}

	if info.IsDir() {
		return loadFixtureDir(trimmedPath)
	}
	return loadFixtureFile(trimmedPath)
}

func loadFixtureDir(dir string) (Fixture, error) {
	entries := make([]FixtureEntry, 0)
	paths, err := collectNDJSONFiles(dir)
	if err != nil {
		return Fixture{}, err
	}
	if len(paths) == 0 {
		return Fixture{}, fmt.Errorf("no .ndjson files found in %s", dir)
	}
	remaining := maximumReplayBytes
	for _, path := range paths {
		fixture, consumed, err := readFixtureFile(path, remaining, maximumReplayEntries-len(entries))
		if err != nil {
			return Fixture{}, err
		}
		entries = append(entries, fixture.Entries...)
		remaining -= consumed
	}
	return Fixture{Entries: entries}, nil
}

func collectNDJSONFiles(root string) ([]string, error) {
	out := make([]string, 0)
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if strings.EqualFold(filepath.Ext(path), ".ndjson") {
			if len(out) >= maximumReplayFiles {
				return fmt.Errorf("fixture contains too many input files")
			}
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk fixture directory: %w", err)
	}
	sort.Strings(out)
	return out, nil
}

func loadFixtureFile(path string) (Fixture, error) {
	fixture, _, err := readFixtureFile(path, maximumReplayBytes, maximumReplayEntries)
	return fixture, err
}

func readFixtureFile(path string, remaining, maximumEntries int) (Fixture, int, error) {
	file, err := os.Open(path)
	if err != nil {
		return Fixture{}, 0, fmt.Errorf("open fixture file %s: %w", path, err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return Fixture{}, 0, err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(remaining) {
		return Fixture{}, 0, fmt.Errorf("fixture input must be a regular file within the aggregate byte limit")
	}
	reader := &io.LimitedReader{R: file, N: int64(remaining) + 1}
	scanner := bufio.NewScanner(reader)
	// Allow sizable payloads while keeping bounded memory per line.
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	entries := make([]FixtureEntry, 0)
	line := 0
	for scanner.Scan() {
		line++
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" {
			continue
		}
		var entry FixtureEntry
		if err := json.Unmarshal([]byte(raw), &entry); err != nil {
			return Fixture{}, 0, fmt.Errorf("decode fixture %s line %d: %w", path, line, err)
		}
		entry.RelayURL = strings.TrimSpace(entry.RelayURL)
		if entry.RelayURL == "" {
			return Fixture{}, 0, fmt.Errorf("fixture %s line %d: relay_url is required", path, line)
		}
		entry.Payload = normalizePayload(entry.Payload)
		if len(entry.Payload) == 0 {
			return Fixture{}, 0, fmt.Errorf("fixture %s line %d: payload is required", path, line)
		}
		if len(entries) >= maximumEntries {
			return Fixture{}, 0, fmt.Errorf("fixture exceeds the aggregate entry limit")
		}
		entries = append(entries, entry)
	}
	if reader.N == 0 {
		return Fixture{}, 0, fmt.Errorf("fixture exceeds the aggregate byte limit")
	}
	if err := scanner.Err(); err != nil {
		return Fixture{}, 0, fmt.Errorf("scan fixture file %s: %w", path, err)
	}
	if len(entries) == 0 {
		return Fixture{}, 0, fmt.Errorf("fixture file %s has no replay entries", path)
	}
	return Fixture{Entries: entries}, remaining + 1 - int(reader.N), nil
}

func normalizePayload(payload json.RawMessage) json.RawMessage {
	trimmed := strings.TrimSpace(string(payload))
	if trimmed == "" {
		return nil
	}
	return json.RawMessage(trimmed)
}
