package main

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
)

const targetDatabase = "projects/project-a/instances/instance-a/databases/data-a"

func TestUpdateDDLToolRegistration(t *testing.T) {
	for _, tc := range []struct {
		target string
		want   []string
	}{
		{"", []string{"get_ddl", "plan"}},
		{targetDatabase, []string{"get_ddl", "plan", "update_ddl"}},
	} {
		s := newServer(tc.target)
		reply := s.HandleMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		encoded, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		var message struct {
			Result struct{ Tools []struct{ Name string } }
		}
		if err := json.Unmarshal(encoded, &message); err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, tool := range message.Result.Tools {
			names = append(names, tool.Name)
		}
		slices.Sort(names)
		if !slices.Equal(names, tc.want) {
			t.Errorf("tools/list with target %q = %v, want %v (reply %s)", tc.target, names, tc.want, encoded)
		}
	}
}

func TestUpdateDDLRejectsOtherDatabase(t *testing.T) {
	s := newServer(targetDatabase)
	reply := s.HandleMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"update_ddl","arguments":{"project":"project-a","instance":"instance-a","database":"other","statements":[]}}}`))
	encoded, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	var message struct{ Result struct{ IsError bool } }
	if err := json.Unmarshal(encoded, &message); err != nil || !message.Result.IsError {
		t.Fatalf("tools/call = %s, %v, want tool error", encoded, err)
	}
}
