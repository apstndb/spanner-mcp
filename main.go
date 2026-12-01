package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"github.com/apstndb/spannerplan/plantree/reference"
	"github.com/go-viper/mapstructure/v2"
	"github.com/golang/protobuf/proto"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/types/descriptorpb"
)

func mapToStruct[T any](m map[string]any) (T, error) {
	var zero T
	var result T
	if err := mapstructure.Decode(m, &result); err != nil {
		return zero, err
	}
	return result, nil
}

func main() {
	target := flag.String("update-ddl-database", "", "enable update_ddl for one projects/PROJECT/instances/INSTANCE/databases/DATABASE resource")
	flag.Parse()
	if *target != "" && !validDatabasePath(*target) {
		fmt.Fprintln(os.Stderr, "invalid --update-ddl-database: expected projects/PROJECT/instances/INSTANCE/databases/DATABASE")
		os.Exit(2)
	}
	if err := server.ServeStdio(newServer(*target)); err != nil {
		fmt.Fprintf(os.Stderr, "Server error: %v\n", err)
		os.Exit(1)
	}
}

func validDatabasePath(path string) bool {
	parts := strings.Split(path, "/")
	if len(parts) != 6 || parts[0] != "projects" || parts[2] != "instances" || parts[4] != "databases" {
		return false
	}
	for _, part := range []string{parts[1], parts[3], parts[5]} {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "\\?#% \t\r\n") {
			return false
		}
	}
	return true
}

func newServer(updateTarget string) *server.MCPServer {
	s := server.NewMCPServer(
		"Spanner MCP",
		"0.1.0",
	)

	// Add tool
	plan := mcp.NewTool("plan",
		mcp.WithDescription("Get execution plan for the query. The first content is machine-readable prototext format of QueryPlan message. The second content is human-readable rendered query plan."),
		mcp.WithString("query",
			mcp.Required(),
			mcp.Description("query text of SQL or GQL"),
		),
		mcp.WithString("project",
			mcp.Required(),
			mcp.Description("Google Cloud project"),
		),
		mcp.WithString("instance",
			mcp.Required(),
			mcp.Description("Spanner instance id"),
		),
		mcp.WithString("database",
			mcp.Required(),
			mcp.Description("Spanner database id"),
		),
	)

	getDDL := mcp.NewTool("get_ddl",
		mcp.WithDescription("Get DDL of the database. The first content is the whole response, and the second content is unmarshalled proto_descriptors (optional)."),
		mcp.WithString("project",
			mcp.Required(),
			mcp.Description("Google Cloud project"),
		),
		mcp.WithString("instance",
			mcp.Required(),
			mcp.Description("Spanner instance id"),
		),
		mcp.WithString("database",
			mcp.Required(),
			mcp.Description("Spanner database id"),
		),
		mcp.WithBoolean("include_proto_descriptors",
			mcp.DefaultBool(false),
			mcp.Description("Enable only if proto_descriptors is needed."),
		),
	)

	s.AddTool(plan, planHandler)
	s.AddTool(getDDL, getDDLHandler)
	if updateTarget != "" {
		registerUpdateDDL(s, updateTarget)
	}
	return s
}

func registerUpdateDDL(s *server.MCPServer, target string) {
	updateDDL := mcp.NewTool("update_ddl",
		mcp.WithDescription("Update DDL of the database"),
		mcp.WithString("project",
			mcp.Required(),
			mcp.Description("Google Cloud project"),
		),
		mcp.WithString("instance",
			mcp.Required(),
			mcp.Description("Spanner instance id"),
		),
		mcp.WithString("database",
			mcp.Required(),
			mcp.Description("Spanner database id"),
		),
		mcp.WithArray("statements",
			mcp.Required(),
			mcp.Description("DDL statements"),
		),
	)

	s.AddTool(updateDDL, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return updateDDLHandler(ctx, req, target)
	})
}

func planHandler(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	req, err := mapToStruct[struct {
		Query    string
		Project  string
		Instance string
		Database string
	}](request.Params.Arguments)
	if err != nil {
		return nil, err
	}

	client, err := spanner.NewClient(ctx, databasePath(req.Project, req.Instance, req.Database))
	if err != nil {
		return nil, err
	}
	defer client.Close()

	qp, err := client.Single().AnalyzeQuery(ctx, spanner.NewStatement(req.Query))
	if err != nil {
		return nil, err
	}

	rendered, err := reference.RenderTreeTable(
		qp.GetPlanNodes(),
		reference.RenderModeAuto,
		reference.FormatCurrent,
		0,
	)
	if err != nil {
		return nil, err
	}

	return &mcp.CallToolResult{
		Content: []mcp.Content{
			mcp.NewTextContent(prototext.Format(qp)),
			mcp.NewTextContent(rendered),
		},
	}, nil
}

type getDDLArguments struct {
	Project                 string
	Instance                string
	Database                string
	IncludeProtoDescriptors *bool `mapstructure:"include_proto_descriptors"`
	LegacyProtoDescriptors  bool  `mapstructure:"IncludeProtoDescriptors"`
}

func (args getDDLArguments) includeProtoDescriptors() bool {
	if args.IncludeProtoDescriptors != nil {
		return *args.IncludeProtoDescriptors
	}
	return args.LegacyProtoDescriptors
}

func getDDLHandler(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	req, err := mapToStruct[getDDLArguments](request.Params.Arguments)
	if err != nil {
		return nil, err
	}

	client, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	resp, err := client.GetDatabaseDdl(ctx, &databasepb.GetDatabaseDdlRequest{
		Database: databasePath(req.Project, req.Instance, req.Database),
	})
	if err != nil {
		return nil, err
	}

	return formatDDLResult(resp, req.includeProtoDescriptors())
}

func formatDDLResult(resp *databasepb.GetDatabaseDdlResponse, includeDescriptors bool) (*mcp.CallToolResult, error) {
	if !includeDescriptors {
		resp.ProtoDescriptors = nil
		return mcp.NewToolResultText(prototext.Format(resp)), nil
	}

	var fds descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(resp.GetProtoDescriptors(), &fds); err != nil {
		return nil, fmt.Errorf("decode proto descriptors: %w", err)
	}

	return &mcp.CallToolResult{
		Content: []mcp.Content{
			mcp.NewTextContent(prototext.Format(resp)),
			mcp.NewTextContent(prototext.Format(&fds)),
		},
	}, nil
}

func updateDDLHandler(ctx context.Context, request mcp.CallToolRequest, target string) (*mcp.CallToolResult, error) {
	req, err := mapToStruct[struct {
		Project    string
		Instance   string
		Database   string
		Statements []string
	}](request.Params.Arguments)
	if err != nil {
		return nil, err
	}
	if databasePath(req.Project, req.Instance, req.Database) != target {
		return mcp.NewToolResultError("update_ddl is disabled for the requested database"), nil
	}

	client, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	resp, err := client.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database:   target,
		Statements: req.Statements,
	})
	if err != nil {
		return nil, err
	}
	err = resp.Wait(ctx)
	if err != nil {
		return nil, err
	}

	metadata, err := resp.Metadata()
	if err != nil {
		return nil, err
	}

	return mcp.NewToolResultText(prototext.Format(metadata)), nil
}

func databasePath(project string, instance string, database string) string {
	return fmt.Sprintf("projects/%s/instances/%s/databases/%s", project, instance, database)
}
