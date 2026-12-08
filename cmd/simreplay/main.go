// Command simreplay plays the simulator scenarios natively, through the same call
// dispatch the browser build exposes (internal/simapi), and writes every input with
// the result it got. scripts/wasm.sh then has Node replay the same inputs through
// the WebAssembly build and compare the results byte for byte.
//
//	simreplay web/test/scenarios.json > played.json
//
// It exits 1 if a scenario misses an expectation (a pinned hash, an invariant that
// must be reported, a run that must pass) or if two slice sizes of one scenario
// end in different hashes.
package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/fahranalam04-cmd/heartwood/internal/simapi"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: simreplay scenarios.json > played.json")
		os.Exit(2)
	}
	scenarios, err := simapi.LoadScenarios(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "simreplay:", err)
		os.Exit(2)
	}
	played, problems, err := simapi.PlayAll(scenarios)
	if err != nil {
		fmt.Fprintln(os.Stderr, "simreplay:", err)
		os.Exit(1)
	}
	for _, p := range played {
		fmt.Fprintf(os.Stderr, "simreplay: %-50s slices %4d ms: %3d inputs, %6d events, hash %s, passed %v, invariants broken %v\n",
			p.Name, p.SliceMs, len(p.Inputs), p.Events, p.Hash, p.Passed, p.Broken)
	}
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(played); err != nil {
		fmt.Fprintln(os.Stderr, "simreplay:", err)
		os.Exit(1)
	}
	for _, pr := range problems {
		fmt.Fprintln(os.Stderr, "simreplay: PROBLEM:", pr)
	}
	if len(problems) > 0 {
		os.Exit(1)
	}
}
