// Command lifecycle-policy validates and resolves operator policy without connecting to a database.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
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
	flag.Parse()
	if flag.NArg() != 1 {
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

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
