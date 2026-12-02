package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// TestMatrixDefinition guards the denominator of gate G1: 6 clients by 18
// operations, every exception names a real cell and carries a reason, and every
// milestone-1 operation has a test.
func TestMatrixDefinition(t *testing.T) {
	raw, err := os.ReadFile("../matrix.json")
	if err != nil {
		t.Fatal(err)
	}
	var def matrixDef
	if err := json.Unmarshal(raw, &def); err != nil {
		t.Fatal(err)
	}
	if len(def.Clients) != 6 || len(def.Operations) != 18 || len(def.Clients)*len(def.Operations) != 108 {
		t.Fatalf("the matrix must be 6 clients x 18 operations = 108 cells; it is %d x %d", len(def.Clients), len(def.Operations))
	}
	clients, ops := map[string]bool{}, map[string]bool{}
	for _, c := range def.Clients {
		if clients[c.ID] || c.Version == "" {
			t.Errorf("client %q is duplicated or has no pinned version", c.ID)
		}
		clients[c.ID] = true
	}
	for _, o := range def.Operations {
		if ops[o.ID] || len(o.Check) < 20 || (o.KafkaLeg != "local" && o.KafkaLeg != "ci-linux") || o.Milestone < 1 || o.Milestone > 3 {
			t.Errorf("operation %q is duplicated or incompletely defined", o.ID)
		}
		ops[o.ID] = true
		if o.Milestone <= currentMilestone {
			c := &cell{op: o.ID}
			if err := runCellDefined(c); err != nil {
				t.Errorf("operation %q of milestone %d has no test", o.ID, o.Milestone)
			}
		}
	}
	seen := map[string]bool{}
	for _, n := range def.NotApplicable {
		key := n.Client + "/" + n.Operation
		if !clients[n.Client] || !ops[n.Operation] || len(n.Reason) < 20 || seen[key] {
			t.Errorf("not-applicable entry %s is invalid, duplicated or has no real reason", key)
		}
		seen[key] = true
	}
	for _, o := range def.Overrides {
		key := o.Client + "/" + o.Operation
		if !clients[o.Client] || !ops[o.Operation] || len(o.Reason) < 10 || seen[key] {
			t.Errorf("override %s is invalid or collides with a not-applicable entry", key)
		}
	}
	if len(def.NotApplicable) > 10 {
		t.Errorf("%d cells are marked not applicable; that needs a second look", len(def.NotApplicable))
	}
}

// runCellDefined reports whether runCell knows the operation, without running it.
func runCellDefined(c *cell) error {
	known := []string{"topic-create", "topic-describe", "topic-delete", "fetch-earliest", "fetch-latest", "fetch-offset", "offset-for-timestamp",
		"group-rebalance", "commit-resume", "idempotent-produce", clusterOperation}
	for _, k := range known {
		if c.op == k {
			return nil
		}
	}
	if strings.HasPrefix(c.op, "produce-") && c.op != "produce-" {
		return nil
	}
	return os.ErrNotExist
}

func TestSummaryCountsEveryCell(t *testing.T) {
	raw, _ := os.ReadFile("../matrix.json")
	var def matrixDef
	json.Unmarshal(raw, &def)
	rep := &report{Legs: map[string]*legReport{
		"kafka":     {Cells: map[string]cellResult{"franz-go/topic-create": {Status: "pass"}, "sarama/topic-create": {Status: "fail"}, "kafkajs/topic-create": {Status: "pass"}}},
		"heartwood": {Cells: map[string]cellResult{"franz-go/topic-create": {Status: "pass"}, "franz-go/topic-delete": {Status: "pass"}, "kafkajs/topic-create": {Status: "fail"}}},
	}}
	summarize(&def, rep)
	if len(rep.Cells) != 108 {
		t.Fatalf("summary covers %d cells, want 108", len(rep.Cells))
	}
	want := map[string]string{
		"franz-go/topic-create": "passed", "sarama/topic-create": "invalid_fails_on_kafka", "kafkajs/topic-create": "failed",
		"franz-go/topic-delete": "passed_heartwood_kafka_leg_pending_ci", "kafkajs/produce-zstd": "not_applicable", "sarama/group-rebalance": "not_run",
	}
	for id, st := range want {
		if rep.Cells[id] != st {
			t.Errorf("%s: %q, want %q", id, rep.Cells[id], st)
		}
	}
	total := 0
	for k, v := range rep.Summary {
		if k != "total" && k != "applicable" {
			total += v.(int)
		}
	}
	if total != 108 || rep.Summary["total"] != 108 || rep.Summary["applicable"] != 105 {
		t.Errorf("summary does not add up to 108: %v", rep.Summary)
	}
}
