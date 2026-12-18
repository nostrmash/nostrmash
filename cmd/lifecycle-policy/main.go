// Command lifecycle-policy validates operator intent or records a proposal in the durable authority.
package main

import (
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
	generation := flag.Uint64("expected-generation", 0, "last reviewed proposal generation, zero for an empty authority")
	digest := flag.String("expected-digest", "", "exact digest of the last reviewed proposal")
	flag.Parse()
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

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
