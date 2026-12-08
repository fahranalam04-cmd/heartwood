//go:build js && wasm

// Command simwasm is the simulator built for the browser (GOOS=js GOARCH=wasm;
// scripts/wasm.sh builds it). It installs one global object, heartwoodSim, whose
// functions take and return strings: seeds and hashes are 64-bit, more than a
// JavaScript number holds exactly, so they travel as decimal or hex strings, and
// every result is one JSON document. The calls themselves are internal/simapi's;
// web/API.md lists them.
//
//	heartwoodSim.create(seed, profile, plant)   -> {"id": 1, ...info} or {"error": "..."}
//	heartwoodSim.call(id, op, argsJSON)         -> the call's result, or {"error": "..."}
//	heartwoodSim.close(id)
//	heartwoodSim.profiles(), heartwoodSim.plants()
//	heartwoodSim.exit()                         lets the Go program end
//
// If globalThis.onHeartwoodSimReady is a function, it is called once the object
// is installed.
package main

import (
	"encoding/json"
	"fmt"
	"syscall/js"

	"github.com/fahranalam04-cmd/heartwood/internal/simapi"
)

var (
	sessions = map[int]*simapi.Session{}
	nextID   = 1
)

func errorJSON(err error) string {
	b, _ := json.Marshal(map[string]string{"error": err.Error()})
	return string(b)
}

// guard turns a panic inside a call into an error result: the Go program must
// outlive any one bad call.
func guard(fn func(args []js.Value) string) js.Func {
	return js.FuncOf(func(this js.Value, args []js.Value) (out any) {
		defer func() {
			if r := recover(); r != nil {
				out = errorJSON(fmt.Errorf("internal error: %v", r))
			}
		}()
		return fn(args)
	})
}

func str(args []js.Value, i int) string {
	if i >= len(args) || args[i].Type() != js.TypeString {
		return ""
	}
	return args[i].String()
}

func main() {
	done := make(chan struct{})
	api := js.Global().Get("Object").New()
	api.Set("profiles", guard(func([]js.Value) string { return string(simapi.ProfilesJSON()) }))
	api.Set("plants", guard(func([]js.Value) string { return string(simapi.PlantsJSON()) }))
	api.Set("create", guard(func(args []js.Value) string {
		s, err := simapi.New(str(args, 0), str(args, 1), str(args, 2))
		if err != nil {
			return errorJSON(err)
		}
		id := nextID
		nextID++
		sessions[id] = s
		info, _ := s.Call("info", nil)
		return fmt.Sprintf(`{"id":%d,"info":%s}`, id, info)
	}))
	api.Set("call", guard(func(args []js.Value) string {
		if len(args) < 2 || args[0].Type() != js.TypeNumber {
			return errorJSON(fmt.Errorf("call(id, op, argsJSON)"))
		}
		s := sessions[args[0].Int()]
		if s == nil {
			return errorJSON(fmt.Errorf("no session %d", args[0].Int()))
		}
		out, err := s.Call(str(args, 1), json.RawMessage(str(args, 2)))
		if err != nil {
			return errorJSON(err)
		}
		return string(out)
	}))
	api.Set("close", guard(func(args []js.Value) string {
		if len(args) > 0 && args[0].Type() == js.TypeNumber {
			delete(sessions, args[0].Int())
		}
		return "{}"
	}))
	api.Set("exit", guard(func([]js.Value) string {
		close(done)
		return "{}"
	}))
	js.Global().Set("heartwoodSim", api)
	if cb := js.Global().Get("onHeartwoodSimReady"); cb.Type() == js.TypeFunction {
		cb.Invoke()
	}
	<-done
}
