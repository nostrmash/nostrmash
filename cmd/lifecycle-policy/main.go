// Command lifecycle-policy validates operator intent or records a proposal in the durable authority.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store"
)

func readPolicy(path string) (lifecycle.Effective, error) {
	file, err := os.Open(path)
	if err != nil {
		return lifecycle.Effective{}, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, 32769))
	if err != nil {
		return lifecycle.Effective{}, err
	}
	if len(raw) > 32768 {
		return lifecycle.Effective{}, fmt.Errorf("policy file exceeds 32768 bytes")
	}
	return config.ResolveLifecyclePolicy(raw)
}

func run() error {
	previous := flag.String("previous", "", "optional previous manifest to compare")
	inspect := flag.Bool("inspect-store", false, "read the durable deployment authority using DATABASE_URL")
	propose := flag.Bool("propose-store", false, "record a proposal using the operator DATABASE_URL")
	evidence := flag.String("import-evidence", "", "record a bounded signed evidence inventory using the operator DATABASE_URL")
	sign := flag.String("sign-evidence", "", "sign one complete producer inventory offline into a private file")
	key := flag.String("producer-key", "", "private Ed25519 PKCS#8 PEM file for -sign-evidence")
	outputPath := flag.String("signed-output", "", "new private output file for -sign-evidence")
	rotate := flag.String("rotate-evidence-key", "", "compare and change an authenticated producer key using the operator DATABASE_URL")
	generation := flag.Uint64("expected-generation", 0, "last reviewed proposal generation, zero for an empty authority")
	digest := flag.String("expected-digest", "", "exact digest of the last reviewed proposal")
	flag.Parse()
	if *sign != "" || *key != "" || *outputPath != "" {
		if *sign == "" || *key == "" || *outputPath == "" || *evidence != "" || *rotate != "" || *inspect || *propose ||
			*previous != "" || *generation != 0 || *digest != "" || flag.NArg() != 0 {
			return fmt.Errorf("signing requires one complete inventory, one private producer key and one new private output")
		}
		return signEvidence(*sign, *key, *outputPath)
	}
	if *evidence != "" || *rotate != "" {
		if (*evidence != "") == (*rotate != "") || *inspect || *propose || *previous != "" || *generation != 0 || *digest != "" || flag.NArg() != 0 {
			return fmt.Errorf("use one custody action and one approved document")
		}
		if *rotate != "" {
			return rotateEvidenceKey(*rotate)
		}
		return importEvidence(*evidence)
	}
	if *inspect || *propose {
		if *inspect == *propose || *previous != "" || *inspect && (flag.NArg() != 0 || *generation != 0 || *digest != "") ||
			*propose && (flag.NArg() != 1 || (*generation == 0) != (*digest == "")) {
			return fmt.Errorf("use -inspect-store or -propose-store with a manifest and the reviewed generation/digest pair")
		}
		return runAuthority(*inspect, flag.Args(), store.LifecycleProposalRef{Generation: *generation, Digest: *digest})
	}
	if flag.NArg() != 1 || *generation != 0 || *digest != "" {
		return fmt.Errorf("usage: lifecycle-policy [-previous manifest.json] manifest.json")
	}
	policy, err := readPolicy(flag.Arg(0))
	if err != nil {
		return err
	}
	output := struct {
		Policy     lifecycle.Effective   `json:"policy"`
		Primary    []int                 `json:"primary_kinds"`
		Census     []int                 `json:"census_kinds"`
		Transition *lifecycle.Transition `json:"transition,omitempty"`
	}{Policy: policy, Primary: policy.PrimaryKinds(), Census: policy.CensusKinds()}
	if *previous != "" {
		prior, err := readPolicy(*previous)
		if err != nil {
			return err
		}
		comparison, err := lifecycle.Compare(prior, policy)
		if err != nil {
			return err
		}
		output.Transition = &comparison
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(output)
}

func runAuthority(inspect bool, args []string, previous store.LifecycleProposalRef) error {
	dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required for the durable lifecycle authority")
	}
	var policy lifecycle.Effective
	if !inspect {
		var err error
		policy, err = readPolicy(args[0])
		if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	pool, err := store.OpenPool(ctx, dsn, 1, "nostrmash-lifecycle-policy")
	if err != nil {
		return err
	}
	defer pool.Close()
	var state store.LifecycleAuthority
	if inspect {
		state, err = store.ReadLifecycleAuthority(ctx, pool)
	} else {
		state, err = store.ProposeLifecyclePolicy(ctx, pool, policy, previous)
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(state)
}

func importEvidence(path string) error {
	const maxEvidenceBytes = 10 * 1024 * 1024
	dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required for importing lifecycle evidence")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxEvidenceBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxEvidenceBytes {
		return fmt.Errorf("signed evidence exceeds its input byte limit")
	}
	var input store.LifecycleEvidenceImport
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("import requires exactly one signed inventory")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	pool, err := store.OpenPool(ctx, dsn, 1, "nostrmash-lifecycle-custody")
	if err != nil {
		return err
	}
	defer pool.Close()
	id, err := store.ImportLifecycleEvidence(ctx, pool, input)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Receipt int64 `json:"receipt_id"`
	}{id})
}

func rotateEvidenceKey(path string) error {
	dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required for rotating an evidence key")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	const limit = 1024
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return err
	}
	if len(raw) > limit {
		return fmt.Errorf("key rotation document exceeds its input byte limit")
	}
	var input struct {
		Owner    string `json:"owner"`
		Previous []byte `json:"previous_public_key"`
		Next     []byte `json:"next_public_key"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("rotation requires exactly one producer document")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	pool, err := store.OpenPool(ctx, dsn, 1, "nostrmash-lifecycle-custody-rotation")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.RotateLifecycleEvidenceKey(ctx, pool, input.Owner, input.Previous, input.Next); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]string{"rotated_owner": input.Owner})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
