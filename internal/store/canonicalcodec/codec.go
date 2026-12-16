// Package canonicalcodec models a lossless canonical event layout. It is an
// offline candidate. Serving stores continue to use their existing columns.
package canonicalcodec

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/nostrmash/nostrmash/internal/model"
)

const (
	idBinary uint16 = 1 << (iota + 6)
	pubkeyBinary
	signatureBinary
	residualMask = (1 << 6) - 1
	knownMask    = residualMask | idBinary | pubkeyBinary | signatureBinary
)

// Make the legacy key namespace disjoint from all validated 32-byte IDs,
// including valid IDs whose decoded bytes happen to be legacy text.
var legacyIDPrefix [33]byte

// Packed retains all fields needed to reconstruct the stored logical JSONB.
// A bit in Mask records each omitted, equivalent JSON value. The other bits
// distinguish exact lowercase hex encodings from legacy text.
type Packed struct {
	ID, Pubkey, Signature []byte
	CreatedAt             int64
	Kind                  int
	Content               string
	Residual              json.RawMessage
	Mask                  uint16
}

type eventFields struct {
	id, pubkey, signature string
	createdAt             int64
	kind                  int
	content               string
}

type field struct {
	name   string
	text   *string
	number int64
}

func fieldsOf(e eventFields) [6]field {
	return [6]field{
		{name: "id", text: &e.id},
		{name: "pubkey", text: &e.pubkey},
		{name: "sig", text: &e.signature},
		{name: "created_at", number: e.createdAt},
		{name: "kind", number: int64(e.kind)},
		{name: "content", text: &e.content},
	}
}

func (f field) appendJSON(dst []byte) []byte {
	if f.text == nil {
		return strconv.AppendInt(dst, f.number, 10)
	}
	raw, _ := json.Marshal(*f.text) // A string always has a JSON encoding.
	return append(dst, raw...)
}

func (f field) matchesJSON(raw json.RawMessage) bool {
	if f.text == nil {
		var scratch [20]byte
		return bytes.Equal(raw, f.appendJSON(scratch[:0]))
	}
	if len(raw) < 2 || raw[0] != '"' {
		return false
	}
	plain := raw[1 : len(raw)-1]
	if bytes.IndexByte(plain, '\\') < 0 && utf8.Valid(plain) {
		return bytes.Equal(plain, []byte(*f.text))
	}
	var decoded string
	return json.Unmarshal(raw, &decoded) == nil && decoded == *f.text
}

func encodeHex(value string, length int, bit uint16) ([]byte, uint16) {
	if len(value) == length*2 && !strings.ContainsAny(value, "ABCDEF") {
		raw, err := hex.DecodeString(value)
		if err == nil {
			return raw, bit
		}
	}
	return []byte(value), 0
}

func decodeHex(value []byte, length int, binary bool) (string, error) {
	if !binary {
		return string(value), nil
	}
	if len(value) != length {
		return "", errors.New("invalid binary identifier width in canonical codec")
	}
	return hex.EncodeToString(value), nil
}

// LookupID returns the physical lookup key for an exact external event ID.
func LookupID(id string) []byte {
	key, _ := packID(id)
	return key
}

func packID(id string) ([]byte, uint16) {
	key, bit := encodeHex(id, 32, idBinary)
	if bit != 0 {
		return key, bit
	}
	return append(bytes.Clone(legacyIDPrefix[:]), key...), 0
}

func unpackID(key []byte, binary bool) (string, error) {
	if binary {
		return decodeHex(key, 32, true)
	}
	legacy, ok := bytes.CutPrefix(key, legacyIDPrefix[:])
	if !ok {
		return "", errors.New("invalid legacy identifier key in canonical codec")
	}
	return string(legacy), nil
}

// Pack removes only equivalent top-level structured fields. Missing, null,
// malformed or conflicting fields remain in the residual, as do all tags and
// extensions. JSON formatting is outside the stored JSONB contract.
func Pack(e model.Event) (Packed, error) {
	id, idBit := packID(e.ID)
	pubkey, pubkeyBit := encodeHex(e.Pubkey, 32, pubkeyBinary)
	sig, sigBit := encodeHex(e.Sig, 64, signatureBinary)
	out := Packed{
		ID: id, Pubkey: pubkey, Signature: sig, CreatedAt: e.CreatedAt, Kind: e.Kind,
		Content: e.Content, Mask: idBit | pubkeyBit | sigBit,
	}
	residual, mask, err := PackResidual(e)
	if err != nil {
		return Packed{}, err
	}
	out.Residual, out.Mask = residual, out.Mask|mask
	return out, nil
}

// PackResidual removes only duplicate fields without converting identifier keys.
// It returns the lossless JSONB residue and a mask of the omitted fields.
func PackResidual(e model.Event) (json.RawMessage, uint16, error) {
	raw := bytes.TrimSpace(e.RawJSON)
	if len(raw) == 0 || raw[0] != '{' {
		if !json.Valid(raw) {
			return nil, 0, errors.New("invalid canonical JSON")
		}
		return bytes.Clone(raw), 0, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil, 0, err
	}
	var mask uint16
	for i, f := range fieldsOf(eventFields{e.ID, e.Pubkey, e.Sig, e.CreatedAt, e.Kind, e.Content}) {
		if f.matchesJSON(object[f.name]) {
			delete(object, f.name)
			mask |= 1 << i
		}
	}
	residual, err := json.Marshal(object)
	return residual, mask, err
}

// Reconstruct returns the structured event and its complete raw logical JSON.
func (p Packed) Reconstruct() (model.Event, error) {
	if p.Mask&^knownMask != 0 || !json.Valid(p.Residual) {
		return model.Event{}, errors.New("invalid canonical codec state")
	}
	e, err := p.unpack()
	if err != nil {
		return model.Event{}, err
	}
	if p.Mask&residualMask == 0 {
		e.RawJSON = bytes.Clone(p.Residual)
		return e, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(p.Residual, &object); err != nil || object == nil {
		return model.Event{}, errors.New("invalid residual object in canonical codec")
	}
	for i, f := range fieldsOf(eventFields{e.ID, e.Pubkey, e.Sig, p.CreatedAt, p.Kind, p.Content}) {
		if p.Mask&(1<<i) == 0 {
			continue
		}
		if _, exists := object[f.name]; exists {
			return model.Event{}, errors.New("canonical codec stores a field in two places")
		}
		object[f.name] = f.appendJSON(nil)
	}
	e.RawJSON, err = json.Marshal(object)
	return e, err
}

func (p Packed) unpack() (model.Event, error) {
	id, err := unpackID(p.ID, p.Mask&idBinary != 0)
	if err != nil {
		return model.Event{}, err
	}
	pubkey, err := decodeHex(p.Pubkey, 32, p.Mask&pubkeyBinary != 0)
	if err != nil {
		return model.Event{}, err
	}
	sig, err := decodeHex(p.Signature, 64, p.Mask&signatureBinary != 0)
	if err != nil {
		return model.Event{}, err
	}
	return model.Event{ID: id, Pubkey: pubkey, Sig: sig, CreatedAt: p.CreatedAt, Kind: p.Kind, Content: p.Content}, nil
}

// ReconstructCheckedRow uses a PostgreSQL JSONB row from a layout that enforces
// the absence of every omitted key in its residual. Use Reconstruct for inputs
// without that storage constraint. JSONB has no object member order contract.
func (p Packed) ReconstructCheckedRow() (model.Event, error) {
	if p.Mask&^knownMask != 0 {
		return model.Event{}, errors.New("invalid canonical codec flags")
	}
	e, err := p.unpack()
	if err != nil {
		return model.Event{}, err
	}
	e.RawJSON = p.Residual
	return ReconstructTextCheckedRow(e, p.Mask&residualMask)
}

// ReconstructTextCheckedRow restores a constraint-checked JSONB residue
// using the supplied structured fields, with identifiers already in text.
func ReconstructTextCheckedRow(e model.Event, mask uint16) (model.Event, error) {
	if mask&^residualMask != 0 {
		return model.Event{}, errors.New("invalid canonical residual flags")
	}
	if mask == 0 {
		e.RawJSON = bytes.Clone(e.RawJSON)
		return e, nil
	}
	object := bytes.TrimSpace(e.RawJSON)
	if len(object) < 2 || object[0] != '{' || object[len(object)-1] != '}' {
		return model.Event{}, errors.New("invalid residual object in canonical codec")
	}
	raw := make([]byte, 0, len(object)+len(e.Content)+len(e.ID)+len(e.Pubkey)+len(e.Sig)+96)
	raw = append(raw, '{')
	raw = append(raw, bytes.TrimSpace(object[1:len(object)-1])...)
	for i, f := range fieldsOf(eventFields{e.ID, e.Pubkey, e.Sig, e.CreatedAt, e.Kind, e.Content}) {
		if mask&(1<<i) == 0 {
			continue
		}
		if len(raw) > 1 {
			raw = append(raw, ',')
		}
		raw = append(raw, '"')
		raw = append(raw, f.name...)
		raw = append(raw, '"', ':')
		raw = f.appendJSON(raw)
	}
	e.RawJSON = append(raw, '}')
	return e, nil
}
