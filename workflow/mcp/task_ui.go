package mcp

import (
	"context"

	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/schema"
	protocol "github.com/viant/mcp-protocol/server"
)

// TaskUIResource describes presentation only. Clients bind the renderer and
// permitted tools locally, never from executable content in a resource.
const TaskUIResource = "ui://fluxor/assignments/v1"

const taskPresentation = `{
  "version": 1,
  "label": "Workflow tasks",
  "renderer": "fluxor.assignment",
  "itemsField": "tasks",
  "titleField": "step",
  "subtitleField": "runId"
}`

func registerTaskUI(registry *protocol.Registry, resolve ResolvePrincipal) error {
	mime := "application/json"
	resource := schema.Resource{Uri: TaskUIResource, Name: "Workflow tasks", MimeType: &mime}
	return registry.RegisterResource(resource, func(ctx context.Context, _ *schema.ReadResourceRequest) (*schema.ReadResourceResult, *jsonrpc.Error) {
		if _, err := resolve(ctx); err != nil {
			return nil, jsonrpc.NewError(-32001, "authentication required", nil)
		}
		return &schema.ReadResourceResult{
			CacheScope: "private",
			Contents:   []schema.ReadResourceResultContentsElem{{Uri: TaskUIResource, MimeType: &mime, Text: taskPresentation}},
		}, nil
	})
}
