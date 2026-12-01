package main

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

const targetDatabase = "projects/project-a/instances/instance-a/databases/data-a"

func TestGetDDLDescriptorOption(t *testing.T) {
	descriptors, err := proto.Marshal(&descriptorpb.FileDescriptorSet{
		File: []*descriptorpb.FileDescriptorProto{{Name: proto.String("example.proto")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	statement := "CREATE TABLE Example (ID INT64) PRIMARY KEY (ID)"
	for _, tc := range []struct {
		name          string
		arguments     map[string]any
		descriptors   []byte
		wantContents  int
		wantDecodeErr bool
	}{
		{"omitted option", nil, []byte{0xff}, 1, false},
		{"option false", map[string]any{"include_proto_descriptors": false}, []byte{0xff}, 1, false},
		{"option true", map[string]any{"include_proto_descriptors": true}, descriptors, 2, false},
		{"legacy option", map[string]any{"includeProtoDescriptors": true}, descriptors, 2, false},
		{"canonical option takes precedence", map[string]any{"include_proto_descriptors": false, "includeProtoDescriptors": true}, []byte{0xff}, 1, false},
		{"invalid descriptors", map[string]any{"include_proto_descriptors": true}, []byte{0xff}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args, err := mapToStruct[getDDLArguments](tc.arguments)
			if err != nil {
				t.Fatal(err)
			}
			includeDescriptors := args.includeProtoDescriptors()
			result, err := formatDDLResult(&databasepb.GetDatabaseDdlResponse{
				Statements:       []string{statement},
				ProtoDescriptors: tc.descriptors,
			}, includeDescriptors)
			if tc.wantDecodeErr {
				if err == nil || !strings.Contains(err.Error(), "decode proto descriptors") {
					t.Fatalf("got %v, want descriptor decoding error", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Content) != tc.wantContents {
				t.Fatalf("got %d content items, want %d", len(result.Content), tc.wantContents)
			}
			response := result.Content[0].(mcp.TextContent).Text
			if !strings.Contains(response, statement) || strings.Contains(response, "proto_descriptors") != includeDescriptors {
				t.Errorf("unexpected DDL response %q", response)
			}
			if includeDescriptors {
				descriptorText := result.Content[1].(mcp.TextContent).Text
				if !strings.Contains(descriptorText, "example.proto") {
					t.Errorf("decoded descriptor missing from %q", descriptorText)
				}
			}
		})
	}
}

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
