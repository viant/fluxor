// Package mcp exposes authorized workflow commands using the viant/mcp server.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/viant/fluxor/workflow"
	"github.com/viant/jsonrpc"
	"github.com/viant/mcp-protocol/schema"
	protocol "github.com/viant/mcp-protocol/server"
	"github.com/viant/mcp/server"
)

type GetRequest struct {
	ID string `json:"id"`
}

type AssignmentCountRequest struct {
	Status string `json:"status,omitempty"`
}

// ResolvePrincipal obtains the verified identity from the request's host context.
type ResolvePrincipal func(context.Context) (workflow.Principal, error)

func New(ctx context.Context, svc *workflow.Service, resolve ResolvePrincipal) (*server.Server, error) {
	if svc == nil || resolve == nil {
		return nil, fmt.Errorf("workflow service and principal resolver required")
	}
	factory := protocol.WithDefaultHandler(ctx, func(h *protocol.DefaultHandler) error {
		if err := registerTaskUI(h.Registry, resolve); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*workflow.StartRequest, *workflow.Summary](h.Registry, "workflow_start", "Start a published workflow or read back its original admission.", func(ctx context.Context, in *workflow.StartRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				return nil, jsonrpc.NewError(jsonrpc.InvalidParams, "workflow request required", nil)
			}
			return result(svc.Start(ctx, p, *in))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*workflow.RunListRequest, *workflow.RunPage](h.Registry, "workflow_list_runs", "List visible workflow runs in the current workspace, optionally filtered by workflow URI or execution status.", func(ctx context.Context, in *workflow.RunListRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				in = &workflow.RunListRequest{}
			}
			return result(svc.ListRuns(ctx, p, *in))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*workflow.AssignmentRequest, *workflow.AssignmentPage](h.Registry, "workflow_list_assignments", "List your human workflow tasks. Status defaults to active and also accepts completed, cancelled or expired. Use the returned cursor for the next page.", func(ctx context.Context, in *workflow.AssignmentRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				in = &workflow.AssignmentRequest{}
			}
			return result(svc.ListAssignments(ctx, p, *in))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*AssignmentCountRequest, *workflow.AssignmentCount](h.Registry, "workflow_count_assignments", "Count your visible human workflow tasks in the current workspace. Status defaults to active and also accepts completed, cancelled or expired.", func(ctx context.Context, in *AssignmentCountRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				in = &AssignmentCountRequest{}
			}
			return result(svc.CountAssignments(ctx, p, in.Status))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*GetRequest, *workflow.AssignmentDetail](h.Registry, "workflow_get_assignment", "Read your assignment, its available outcomes and the selected review materials you can access. A task with reviewIncomplete requires access to additional material before you can respond.", func(ctx context.Context, in *GetRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				return nil, jsonrpc.NewError(jsonrpc.InvalidParams, "workflow assignment ID required", nil)
			}
			return result(svc.GetAssignment(ctx, p, in.ID))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*workflow.DecisionRequest, *workflow.DecisionReceipt](h.Registry, "workflow_respond", "Record a directly authorized human decision for a pending assignment using its reviewed hash, version, outcome and idempotency key.", func(ctx context.Context, in *workflow.DecisionRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				return nil, jsonrpc.NewError(jsonrpc.InvalidParams, "workflow decision required", nil)
			}
			return result(svc.Respond(ctx, p, *in))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*workflow.StepRunRequest, *workflow.StepRun](h.Registry, "workflow_get_step_run", "Read one workflow visit and the decision, note and bound artifact references visible to you.", func(ctx context.Context, in *workflow.StepRunRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				return nil, jsonrpc.NewError(jsonrpc.InvalidParams, workflow.ErrInvalidStepQuery.Error(), nil)
			}
			return result(svc.GetStepRun(ctx, p, *in))
		}); err != nil {
			return err
		}
		if err := protocol.RegisterTool[*workflow.CancelRequest, *workflow.CancelReceipt](h.Registry, "workflow_cancel", "Cancel a workflow at its expected run version. Returns the committed version and external dispatches that may have already reached their provider.", func(ctx context.Context, in *workflow.CancelRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				return nil, jsonrpc.NewError(jsonrpc.InvalidParams, workflow.ErrCancelInput.Error(), nil)
			}
			return result(svc.Cancel(ctx, p, *in))
		}); err != nil {
			return err
		}
		return protocol.RegisterTool[*GetRequest, *workflow.Summary](h.Registry, "workflow_get_run", "Read a workflow run and its currently authorized active visit. Use the visit ID with workflow_get_step_run.", func(ctx context.Context, in *GetRequest) (*schema.CallToolResult, *jsonrpc.Error) {
			p, err := resolve(ctx)
			if err != nil {
				return nil, jsonrpc.NewError(-32001, "authentication required", nil)
			}
			if in == nil {
				return nil, jsonrpc.NewError(jsonrpc.InvalidParams, "workflow run ID required", nil)
			}
			return result(svc.Get(ctx, p, in.ID))
		})
	})
	s, err := server.New(server.WithToolProtocolErrors(), server.WithNewHandler(factory), server.WithImplementation(schema.Implementation{Name: "fluxor-workflow", Version: "1"}))
	if err != nil {
		return nil, err
	}
	s.UseStreamableHTTP(true)
	return s, nil
}

func result[T any](summary *T, err error) (*schema.CallToolResult, *jsonrpc.Error) {
	if err != nil {
		switch {
		case errors.Is(err, workflow.ErrCancelInput), errors.Is(err, workflow.ErrAttachment), errors.Is(err, workflow.ErrInvalidTaskQuery), errors.Is(err, workflow.ErrInvalidRunQuery), errors.Is(err, workflow.ErrInvalidStepQuery), errors.Is(err, workflow.ErrDecisionInput):
			return nil, jsonrpc.NewError(jsonrpc.InvalidParams, err.Error(), nil)
		case errors.Is(err, workflow.ErrRunNotFound), errors.Is(err, workflow.ErrRunDenied):
			return nil, jsonrpc.NewError(-32004, "workflow run not found", nil)
		case errors.Is(err, workflow.ErrDecisionDenied), errors.Is(err, workflow.ErrCancelDenied):
			return nil, jsonrpc.NewError(-32003, err.Error(), nil)
		case errors.Is(err, workflow.ErrCancelConflict), errors.Is(err, workflow.ErrDecisionConflict), errors.Is(err, workflow.ErrRevisionConflict):
			return nil, jsonrpc.NewError(-32009, err.Error(), nil)
		case errors.Is(err, workflow.ErrStartConflict):
			return nil, jsonrpc.NewError(-32009, "workflow start key conflict", nil)
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, jsonrpc.NewError(-32008, "workflow request interrupted", nil)
		default:
			return nil, jsonrpc.NewError(-32000, "workflow request failed", nil)
		}
	}
	data, err := json.Marshal(summary)
	if err != nil {
		return nil, jsonrpc.NewInternalError("workflow response encoding failed", nil)
	}
	return &schema.CallToolResult{StructuredContent: json.RawMessage(data), Content: []schema.CallToolResultContentElem{schema.TextContent{Type: "text", Text: string(data)}}}, nil
}
