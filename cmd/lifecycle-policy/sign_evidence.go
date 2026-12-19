package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/store"
)

type producerInventory struct {
	Owner        string   `json:"owner"`
	Generation   uint64   `json:"generation"`
	PolicyDigest string   `json:"policy_digest"`
	Revision     int64    `json:"revision"`
	KeyEpoch     int64    `json:"key_epoch"`
	Cutoff       int64    `json:"cutoff"`
	ValidUntil   int64    `json:"valid_until"`
	Coverage     string   `json:"coverage"`
	EventIDs     []string `json:"event_ids"`
}

func readPrivateBytes(path string, limit int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Mode().Perm()&0o077 != 0 || stat.Size() > limit {
		return nil, errors.New("producer input requires a bounded, owner-only regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err == nil && int64(len(raw)) > limit {
		return nil, errors.New("producer input exceeded its byte limit")
	}
	return raw, err
}

func signEvidence(inventoryPath, keyPath, outputPath string) error {
	raw, err := readPrivateBytes(inventoryPath, 10*1024*1024)
	if err != nil {
		return err
	}
	var inventory producerInventory
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&inventory); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("signing requires exactly one producer inventory")
	}
	keyBytes, err := readPrivateBytes(keyPath, 4096)
	if err != nil {
		return err
	}
	defer clear(keyBytes)
	block, trailing := pem.Decode(keyBytes)
	if block == nil || block.Type != "PRIVATE KEY" || len(bytes.TrimSpace(trailing)) != 0 {
		return errors.New("the producer key must be one Ed25519 PKCS#8 PEM block")
	}
	defer clear(block.Bytes)
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return errors.New("the producer key could not be decoded")
	}
	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return errors.New("the producer key must be Ed25519")
	}
	defer clear(key)
	result, err := sealInventory(inventory, key, time.Now())
	if err != nil {
		return err
	}
	file, err := os.OpenFile(outputPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	writeErr := json.NewEncoder(file).Encode(result)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return errors.Join(err, os.Remove(outputPath))
	}
	return nil
}

func sealInventory(i producerInventory, key ed25519.PrivateKey, now time.Time) (store.LifecycleEvidenceImport, error) {
	if i.Coverage != "owner_verified_complete" || i.EventIDs == nil || len(i.EventIDs) > 120000 ||
		!slices.Contains([]string{"creator", "enforcement", "financial", "user_references"}, i.Owner) ||
		i.Generation == 0 || i.Revision < 1 || i.KeyEpoch < 1 || !exactEvidenceHex(i.PolicyDigest) ||
		i.Cutoff <= 0 || i.Cutoff > now.Unix() || i.ValidUntil <= now.Unix() || i.ValidUntil > now.Add(24*time.Hour).Unix() {
		return store.LifecycleEvidenceImport{}, errors.New("signing requires complete explicit coverage, an exact policy, revision and fresh producer clock")
	}
	digest := sha256.New()
	var previous string
	for _, id := range i.EventIDs {
		if id <= previous || !exactEvidenceHex(id) {
			return store.LifecycleEvidenceImport{}, errors.New("inventory IDs must be sorted, unique lowercase event IDs")
		}
		raw, _ := hex.DecodeString(id)
		_, _ = digest.Write(raw)
		previous = id
	}
	attestation := store.LifecycleEvidenceAttestation{Owner: i.Owner, Generation: i.Generation, PolicyDigest: i.PolicyDigest,
		Revision: i.Revision, KeyEpoch: i.KeyEpoch, Cutoff: i.Cutoff, ValidUntil: i.ValidUntil,
		PinCount: len(i.EventIDs), PinDigest: hex.EncodeToString(digest.Sum(nil))}
	message, err := attestation.SigningPayload()
	if err != nil {
		return store.LifecycleEvidenceImport{}, err
	}
	return store.LifecycleEvidenceImport{Attestation: attestation, EventIDs: i.EventIDs,
		Signature: ed25519.Sign(key, message)}, nil
}

func exactEvidenceHex(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32 && hex.EncodeToString(decoded) == value
}
