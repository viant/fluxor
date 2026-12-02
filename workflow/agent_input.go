package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/viant/fluxor/internal/workflow/agentinput"
	"github.com/viant/fluxor/internal/workflow/entry"
)

// AgentInputAccess identifies a private output and the consuming executor. The
// host checks the current permission to pass this value to that executor.
type AgentInputAccess struct {
	Principal                                                  Principal
	Executor                                                   ExecutorPin
	RunID, ConsumerVisit, Input, RunPolicy, ConsumerPolicy     string
	ProducerVisit, ValueID, Owner, ValuePolicy, ProducerPolicy string
}

type AgentInputAuthority interface {
	AuthorizeAgentInput(context.Context, AgentInputAccess) (bool, error)
}

// AgentAttachmentPrincipal resolves the account-scoped reader identity of this
// pinned executor. The host verifies the execution before identifying a subject.
type AgentAttachmentPrincipal interface {
	AgentAttachmentSubject(context.Context, AgentExecution) (string, error)
}

type pinnedOutput struct {
	Visit string `json:"visit"`
	Value string `json:"value"`
	Hash  string `json:"hash"`
}

type agentIntent struct {
	*AgentRequest
	Files   []pinnedFile            `json:"files,omitempty"`
	Sources map[string]pinnedOutput `json:"sources,omitempty"`
}

func (d *Database) agentValue(ctx context.Context, lease *DispatchLease, source OutputPort, visit string) (*agentinput.Value, error) {
	in := &agentinput.AgentinputInput{}
	in.SetScopeID(lease.ScopeID)
	in.SetRunID([]byte(lease.RunID))
	in.SetNodeID([]byte(source.Step))
	in.SetPort([]byte(source.Port))
	in.SetVisitHex(hexText(visit))
	out, err := d.invoke(ctx, "GET", "agentinput", in)
	if err != nil {
		return nil, err
	}
	values := out.(*agentinput.AgentinputOutput).Values
	if len(values) == 0 && visit == "" {
		return nil, fmt.Errorf("%w: output %q from step %q", errMissingInput, source.Port, source.Step)
	}
	if len(values) != 1 || !json.Valid(values[0].PayloadBytes) {
		return nil, fmt.Errorf("workflow output %q from step %q unavailable", source.Port, source.Step)
	}
	return values[0], nil
}

func pinOutput(v *agentinput.Value) pinnedOutput {
	hash := sha256.Sum256(v.PayloadBytes)
	return pinnedOutput{Visit: string(v.VisitId), Value: string(v.ValueId), Hash: hex.EncodeToString(hash[:])}
}

func (d *Database) agentIntent(ctx context.Context, lease *DispatchLease, row *entry.Entry, graph *Definition, step Step) ([]byte, error) {
	req, err := agentRequest(row, graph, step)
	if err != nil {
		return nil, err
	}
	intent := agentIntent{AgentRequest: req, Sources: map[string]pinnedOutput{}}
	for port, source := range step.InputsFromSteps {
		v, err := d.agentValue(ctx, lease, source, "")
		if err != nil {
			return nil, err
		}
		intent.Sources[port] = pinOutput(v)
	}
	intent.Files, err = d.pinFiles(ctx, lease, step.InputAttachments)
	if err != nil {
		return nil, err
	}
	return json.Marshal(intent)
}

func (s *Service) agentExecution(ctx context.Context, v *effectVisit) (AgentExecution, error) {
	var request AgentExecution
	var intent agentIntent
	if err := json.Unmarshal(v.row.RequestBytes, &intent); err != nil {
		return request, err
	}
	base, err := agentRequest(v.row, v.graph, v.step)
	if err != nil {
		return request, err
	}
	// Compare the original canonical request, including run input bytes and executor pins.
	intent.AgentRequest = base
	canonical, err := json.Marshal(intent)
	if err != nil {
		return request, err
	}
	if !bytes.Equal(canonical, v.row.RequestBytes) || len(intent.Sources) != len(v.step.InputsFromSteps) || (len(intent.Files) == 0) != (len(v.step.InputAttachments) == 0) || v.row.AttemptStatus == nil {
		return request, errors.New("workflow agent attempt differs from its admitted request")
	}
	l := v.lease
	request = AgentExecution{Principal: v.principal(), RunID: l.RunID, VisitID: l.VisitID, DispatchID: l.DispatchID, RunPolicy: v.row.RunPolicy, StepPolicy: *v.row.PolicyRef, AgentRequest: *base}
	for port, source := range v.step.InputsFromSteps {
		pinned := intent.Sources[port]
		if pinned.Visit == "" {
			return request, errors.New("missing pinned agent input visit")
		}
		value, err := s.db.agentValue(ctx, l, source, pinned.Visit)
		if err != nil {
			return request, err
		}
		if pinOutput(value) != pinned {
			return request, errors.New("pinned workflow agent input changed")
		}
		authority, ok := s.host.(AgentInputAuthority)
		if !ok {
			return request, errors.New("workflow agent input authority unavailable")
		}
		allowed, err := authority.AuthorizeAgentInput(ctx, AgentInputAccess{
			Principal: request.Principal, Executor: request.Executor, RunID: l.RunID, ConsumerVisit: l.VisitID, Input: port,
			RunPolicy: request.RunPolicy, ConsumerPolicy: request.StepPolicy, ProducerVisit: pinned.Visit,
			ValueID: pinned.Value, Owner: string(value.OwnerSubject), ValuePolicy: value.PolicyRef, ProducerPolicy: value.ProducerPolicy,
		})
		if err != nil {
			return request, err
		}
		if !allowed {
			return request, errors.New("workflow agent input access denied")
		}
		request.Inputs[port] = value.PayloadBytes
	}
	if len(intent.Files) > 0 {
		request.Attachments, err = s.agentAttachments(ctx, request, l.ScopeID, intent.Files)
		if err != nil {
			return AgentExecution{}, err
		}
	}
	return request, nil
}

func (s *Service) agentAttachments(ctx context.Context, req AgentExecution, scope []byte, files []pinnedFile) ([]BoundReference, error) {
	authority, ok := s.host.(AgentAttachmentPrincipal)
	if !ok {
		return nil, errors.New("workflow agent attachment principal unavailable")
	}
	subject, err := authority.AgentAttachmentSubject(ctx, req)
	if err != nil {
		return nil, err
	}
	if !identifier(subject, 255) {
		return nil, ErrRunDenied
	}
	initiator, complete, err := s.visiblePinnedFiles(ctx, req.Principal, scope, []byte(req.RunID), req.RunPolicy, files)
	if err != nil {
		return nil, err
	}
	if !complete {
		return nil, ErrAttachment
	}
	reader := Principal{Scope: req.Principal.Scope, Subject: subject}
	visible, complete, err := s.visiblePinnedFiles(ctx, reader, scope, []byte(req.RunID), req.RunPolicy, files)
	if err != nil {
		return nil, err
	}
	if !complete || !slices.Equal(initiator, visible) {
		return nil, ErrAttachment
	}
	return visible, nil
}
