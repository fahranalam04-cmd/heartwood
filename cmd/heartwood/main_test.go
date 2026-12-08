package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
)

func TestSettingsPrecedence(t *testing.T) {
	file := filepath.Join(t.TempDir(), "heartwood.conf")
	os.WriteFile(file, []byte("# comment\nlisten = 0.0.0.0:7000\ndata=/from/file\nfsync=never\nnode-id=3\n"), 0o644)
	env := map[string]string{"HEARTWOOD_DATA": "/from/env", "HEARTWOOD_FSYNC": "interval=250"}
	getenv := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	v, err := settings([]string{"--config", file, "--fsync", "always", "--advertise", "broker.example:7001"}, getenv)
	if err != nil {
		t.Fatal(err)
	}
	// default < file < environment < flag
	for name, want := range map[string]string{
		"retention-ms": "604800000", "listen": "0.0.0.0:7000", "node-id": "3", "data": "/from/env", "fsync": "always",
	} {
		if v[name] != want {
			t.Errorf("%s = %q, want %q", name, v[name], want)
		}
	}
	cc, err := coreConfig(v)
	if err != nil || cc.NodeID != 3 || cc.Fsync != core.FsyncAlways || cc.AdvertisedHost != "broker.example" || cc.AdvertisedPort != 7001 {
		t.Fatalf("core config: %+v, %v", cc, err)
	}
	delete(env, "HEARTWOOD_FSYNC")
	v, _ = settings([]string{"--fsync", "interval=40"}, getenv)
	if cc, err = coreConfig(v); err != nil || cc.Fsync != core.FsyncInterval || cc.FsyncIntervalMs != 40 || cc.AdvertisedPort != 9092 {
		t.Fatalf("interval policy: %+v, %v", cc, err)
	}
}

func TestSettingsRejectNonsense(t *testing.T) {
	none := func(string) (string, bool) { return "", false }
	bad := filepath.Join(t.TempDir(), "bad.conf")
	os.WriteFile(bad, []byte("no-such-setting=1\n"), 0o644)
	if _, err := settings([]string{"--config", bad}, none); err == nil {
		t.Error("an unknown setting in the config file was accepted")
	}
	for _, args := range [][]string{
		{"--fsync", "sometimes"}, {"--fsync", "interval=0"}, {"--node-id", "one"},
		{"--listen", "0.0.0.0:0"}, // port 0 cannot be advertised to clients
		{"--advertise", "nohostport"},
		{"--listen", "0.0.0.0:9092"}, // listening everywhere needs an explicit address to advertise
	} {
		v, err := settings(args, none)
		if err == nil {
			_, err = coreConfig(v)
		}
		if err == nil {
			t.Errorf("%v was accepted", args)
		}
	}
}

// A StatefulSet's pods are named <set>-<ordinal>, and a cluster member listens on
// every interface, telling clients the address the shared list gives it.
func TestContainerSettings(t *testing.T) {
	for host, want := range map[string]int64{"heartwood-0": 1, "heartwood-2.heartwood.default.svc.cluster.local": 3, "my-set-10": 11} {
		if got, err := nodeIDFromHost(host); err != nil || got != want {
			t.Errorf("%s: node %d, %v; want %d", host, got, err, want)
		}
	}
	for _, host := range []string{"heartwood", "laptop-", "x-1a", ""} {
		if _, err := nodeIDFromHost(host); err == nil {
			t.Errorf("%q was given a node id", host)
		}
	}
	none := func(string) (string, bool) { return "", false }
	cluster := "1=heartwood-0.heartwood:9092/heartwood-0.heartwood:9192,2=heartwood-1.heartwood:9092/heartwood-1.heartwood:9192"
	v, err := settings([]string{"--listen", "0.0.0.0:9092", "--node-id", "auto", "--cluster", cluster}, none)
	if err != nil {
		t.Fatal(err)
	}
	v["hostname"] = "heartwood-1"
	cc, err := coreConfig(v)
	if err != nil || cc.NodeID != 2 || cc.AdvertisedHost != "heartwood-1.heartwood" || cc.AdvertisedPort != 9092 {
		t.Fatalf("core config: %+v, %v", cc, err)
	}
	v["hostname"] = "heartwood-7" // not in the list
	if _, err := coreConfig(v); err == nil {
		t.Error("a node missing from --cluster was accepted")
	}
}
