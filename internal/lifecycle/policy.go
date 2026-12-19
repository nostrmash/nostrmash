package lifecycle

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

const ConfigVersion = 1
const StateConfigVersion = 2

type Preset string

const (
	Legacy   Preset = "legacy"
	Compact  Preset = "compact"
	Balanced Preset = "balanced"
	Archive  Preset = "archive"
)

type DurationMode string

const (
	Finite        DurationMode = "finite"
	Unlimited     DurationMode = "unlimited"
	Inherited     DurationMode = "inherit"
	NotApplicable DurationMode = "inapplicable"
)

// Horizon separates a finite age from a storage obligation with no age, and
// from delegating to the existing owner. Days means whole 24-hour periods.
type Horizon struct {
	Mode DurationMode `json:"mode"`
	Days *int         `json:"days,omitempty"`
}

type Family string

const (
	Canonical   Family = "canonical_background"
	Winners     Family = "authoritative_state"
	Superseded  Family = "superseded_versions"
	Interaction Family = "interaction_detail"
	Provenance  Family = "secondary_provenance"
	Search      Family = "search"
	Discovery   Family = "discovery"
	History     Family = "historical_analytics"
	Creator     Family = "creator_evidence"
	Protected   Family = "protected_records"
	Operations  Family = "operations"
)

var families = []Family{Canonical, Winners, Superseded, Interaction, Provenance, Search,
	Discovery, History, Creator, Protected, Operations}

type AcquisitionMode string

const (
	Full         AcquisitionMode = "full"
	CurrentState AcquisitionMode = "current_state"
	Census       AcquisitionMode = "census"
	OnDemand     AcquisitionMode = "on_demand"
	Disabled     AcquisitionMode = "disabled"
)

type Feature string

type Capacity struct {
	PostgresBytes int64 `json:"postgres_bytes"`
	SearchBytes   int64 `json:"search_bytes"`
	FreeReserve   int64 `json:"free_reserve_bytes"`
}

// Manifest is operator intent. The current runtime evaluates explicit
// manifests in preview. An absent manifest keeps deployment behavior intact.
type Manifest struct {
	Version     int                     `json:"version"`
	Generation  uint64                  `json:"generation"`
	Preset      Preset                  `json:"preset"`
	Retention   map[Family]Horizon      `json:"retention,omitempty"`
	Features    map[Feature]bool        `json:"features,omitempty"`
	Acquisition map[int]AcquisitionMode `json:"acquisition,omitempty"`
	Capacity    Capacity                `json:"capacity"`
	State       *StateManifest          `json:"state,omitempty"`
}

type Catalog struct {
	CanonicalKinds []int
	CensusKinds    []int
}

type Effective struct {
	Version     int                     `json:"version"`
	Generation  uint64                  `json:"generation"`
	Preset      Preset                  `json:"preset"`
	Application string                  `json:"application"`
	Digest      string                  `json:"digest"`
	Retention   map[Family]Horizon      `json:"retention"`
	Features    map[Feature]bool        `json:"features"`
	Acquisition map[int]AcquisitionMode `json:"acquisition"`
	Capacity    Capacity                `json:"capacity"`
	State       *StatePolicy            `json:"state,omitempty"`
}

func Load(raw []byte, catalog Catalog) (Effective, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return resolve(Manifest{Version: ConfigVersion, Preset: Legacy}, catalog, true)
	}
	if len(raw) > 32768 {
		return Effective{}, errors.New("lifecycle manifest exceeds 32768 bytes")
	}
	if err := checkJSON(raw); err != nil {
		return Effective{}, err
	}
	var manifest Manifest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return Effective{}, fmt.Errorf("invalid lifecycle manifest: %w", err)
	}
	return resolve(manifest, catalog, false)
}

// checkJSON rejects duplicate members and nulls. The ordinary decoder accepts
// both, which would let ambiguous manifests resolve to the same generation.
func checkJSON(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var read func(depth int) error
	read = func(depth int) error {
		if depth > 12 {
			return errors.New("lifecycle manifest nested too deeply")
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if token == nil {
			return errors.New("lifecycle manifest requires explicit values instead of null")
		}
		switch token {
		case json.Delim('{'):
			keys := make(map[string]bool)
			for decoder.More() {
				key, err := decoder.Token()
				if err != nil {
					return err
				}
				name, ok := key.(string)
				if !ok || keys[name] || strings.ToLower(name) != name {
					return errors.New("duplicate or invalid lifecycle manifest field")
				}
				if n, err := strconv.Atoi(name); err == nil && name != strconv.Itoa(n) {
					return errors.New("duplicate or invalid lifecycle manifest field")
				}
				keys[name] = true
				if err := read(depth + 1); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
		case json.Delim('['):
			for decoder.More() {
				if err := read(depth + 1); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
		}
		return err
	}
	if err := read(0); err != nil {
		return fmt.Errorf("invalid lifecycle manifest: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("lifecycle manifest must contain exactly one JSON object")
	}
	return nil
}

func resolve(m Manifest, catalog Catalog, legacy bool) (Effective, error) {
	if m.Version != ConfigVersion && m.Version != StateConfigVersion {
		return Effective{}, errors.New("lifecycle manifest requires version 1 or 2")
	}
	if m.Version == ConfigVersion && m.State != nil {
		return Effective{}, errors.New("current-state policy requires lifecycle manifest version 2")
	}
	if !legacy {
		if m.Generation == 0 || !slices.Contains([]Preset{Balanced, Compact, Archive}, m.Preset) {
			return Effective{}, errors.New("lifecycle manifest requires a positive generation and a supported preset")
		}
		if m.Capacity.PostgresBytes <= 0 || m.Capacity.SearchBytes <= 0 || m.Capacity.FreeReserve <= 0 {
			return Effective{}, errors.New("lifecycle preview requires positive Postgres, search and free reserve budgets")
		}
	}
	p := Effective{Version: m.Version, Generation: m.Generation, Preset: m.Preset,
		Application: "preview", Capacity: m.Capacity}
	if legacy {
		p.Application = "legacy"
	}

	var err error
	p.Retention, err = retentionPolicy(m)
	if err != nil {
		return Effective{}, err
	}
	p.Features, p.Acquisition, err = resolveFeatures(m, catalog)
	if err != nil {
		return Effective{}, err
	}
	if m.Version == StateConfigVersion {
		p.State, err = resolveState(m.State, p)
		if err != nil {
			return Effective{}, err
		}
	}
	sum, err := p.digest()
	if err != nil {
		return Effective{}, err
	}
	p.Digest = sum
	return p, nil
}

func (p Effective) digest() (string, error) {
	p.Digest = ""
	payload, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(payload)
	return hex.EncodeToString(hash[:]), nil
}

// VerifiedCopy checks the resolved digest and takes ownership of an independent
// configuration snapshot. Subsequent caller edits cannot change the contents
// governed by a persistent generation.
func (p Effective) VerifiedCopy() (Effective, error) {
	if p.Version == ConfigVersion && p.State != nil || p.Version == StateConfigVersion && (p.State == nil || p.Application != "preview") ||
		p.Version != ConfigVersion && p.Version != StateConfigVersion {
		return Effective{}, errors.New("effective lifecycle policy has an unsupported state version or authority")
	}
	sum, err := p.digest()
	if err != nil || sum != p.Digest {
		return Effective{}, errors.New("effective lifecycle policy digest differs from its contents")
	}
	payload, err := json.Marshal(p)
	if err != nil {
		return Effective{}, err
	}
	var copy Effective
	err = json.Unmarshal(payload, &copy)
	return copy, err
}

func (p Effective) PrimaryKinds() []int {
	return p.kinds(Full, CurrentState)
}

func (p Effective) CensusKinds() []int {
	return p.kinds(Census)
}

func (p Effective) kinds(modes ...AcquisitionMode) []int {
	kinds := make([]int, 0)
	for kind, mode := range p.Acquisition {
		if slices.Contains(modes, mode) {
			kinds = append(kinds, kind)
		}
	}
	slices.Sort(kinds)
	return kinds
}
