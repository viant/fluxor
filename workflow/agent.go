package workflow

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/beginattempt"
	"github.com/viant/fluxor/internal/workflow/entry"
	"github.com/viant/fluxor/internal/workflow/outputjson"
	"github.com/viant/fluxor/internal/workflow/outputslot"
	"github.com/viant/fluxor/internal/workflow/pollagent"
	"github.com/viant/fluxor/internal/workflow/recordattempt"
	"github.com/viant/fluxor/workflow/definition"
)

// AgentRequest is the immutable, admission-pinned contract for one logical agent turn.
type AgentRequest struct {
	Executor ExecutorPin                `json:"executor"`
	Inputs   map[string]json.RawMessage `json:"inputs,omitempty"`
	Outcomes []string                   `json:"outcomes"`
	Outputs  map[string]string          `json:"outputs,omitempty"`
}
type AgentExecution struct {
	Attachments                                       []BoundReference
	Principal                                         Principal
	RunID, VisitID, DispatchID, RunPolicy, StepPolicy string
	AgentRequest
}
type AgentResult struct {
	Status    string                     `json:"status"` // running, completed or failed
	RunID     string                     `json:"runId"`
	TurnID    string                     `json:"turnId"`
	Outcome   string                     `json:"outcome,omitempty"`
	Outputs   map[string]json.RawMessage `json:"outputs,omitempty"`
	ErrorCode string                     `json:"errorCode,omitempty"`
}

// AgentAttachmentAuthority authorizes a returned reference for this exact execution.
// Return ErrAttachment on denial and a different error for a retryable authority failure.
type AgentAttachmentAuthority interface {
	AdmitAgentAttachment(context.Context, AgentExecution, AttachmentInput) (*AdmittedAttachment, error)
}

type agentCompletion struct {
	AgentResult
	files []admittedFile
}

// AgentExecutor uses the host's current execution authorization and the exact
// pinned agent and playbook. Lookup returns nil only on authoritative absence.
// Ensure deduplicates concurrent submissions by scoped dispatch ID.
type AgentExecutor interface {
	LookupAgent(context.Context, AgentExecution) (*AgentResult, error)
	EnsureAgent(context.Context, AgentExecution) (*AgentResult, error)
}

func agentRequest(row *entry.Entry, graph *Definition, step Step) (*AgentRequest, error) {
	var cp struct {
		Inputs    map[string]json.RawMessage
		Executors map[string]ExecutorPin
	}
	if err := json.Unmarshal(row.CheckpointBytes, &cp); err != nil {
		return nil, err
	}
	pin := cp.Executors[string(row.NodeId)]
	if err := pin.validate(step.Performer); err != nil {
		return nil, err
	}
	task := graph.Tasks[step.Task]
	req := AgentRequest{Executor: pin, Outcomes: task.Outcomes, Outputs: task.Outputs, Inputs: map[string]json.RawMessage{}}
	for port, name := range step.Inputs {
		val, ok := cp.Inputs[name]
		if !ok {
			return nil, fmt.Errorf("%w: workflow input %q required for AI port %q", errMissingInput, name, port)
		}
		req.Inputs[port] = val
	}
	return &req, nil
}
func queueAgent(data *dml.Data, l *DispatchLease, payload []byte) error {
	attempt := &beginattempt.BeginattemptInput{ScopeHex: hex.EncodeToString(l.ScopeID), RunHex: hexText(l.RunID), VisitHex: hexText(l.VisitID)}
	if err := beginattempt.NewBeginattemptHandlerQueueStatement(data, attempt, &beginattempt.BeginattemptOutput{}); err != nil {
		return err
	}
	return queueEffect(data, l, "agent", payload)
}

func (s *Service) runAgent(ctx context.Context, l *DispatchLease) error {
	executor, ok := s.host.(AgentExecutor)
	if !ok {
		return errors.New("workflow agent executor unavailable")
	}
	v, err := s.loadEffect(ctx, l, "ai")
	if err != nil {
		return err
	}
	request, err := s.agentExecution(ctx, v)
	if err != nil {
		return err
	}
	result, err := executor.LookupAgent(ctx, request)
	if err != nil {
		return fmt.Errorf("reconcile workflow agent: %w", err)
	}
	if result == nil {
		if *v.row.AttemptStatus != "queued" {
			return errors.New("acknowledged agent run unavailable for reconciliation")
		}
		// The lookup can outlive the grant on a private input or the worker's
		// lease. Rebuild the authorized request before the first submission.
		request, err = s.agentExecution(ctx, v)
		if err != nil {
			return err
		}
		if _, err := s.db.leasedEffectEntry(ctx, l); err != nil {
			return err
		}
		result, err = executor.EnsureAgent(ctx, request)
		if err != nil {
			return fmt.Errorf("submit workflow agent: %w", err)
		}
	}
	if result == nil || !identifier(result.RunID, 255) || !identifier(result.TurnID, 255) {
		return errors.New("agent response missing run or turn ID")
	}
	if (len(v.row.AgentRunId) > 0 && string(v.row.AgentRunId) != result.RunID) || (len(v.row.TurnId) > 0 && string(v.row.TurnId) != result.TurnID) {
		return errors.New("agent execution identity changed during reconciliation")
	}
	if result.Status == "running" {
		return s.pollAgent(ctx, v, result)
	}
	var outcome string
	confirmed := agentCompletion{AgentResult: *result}
	switch result.Status {
	case "completed":
		_, ok := v.step.Transitions[result.Outcome]
		if ok && result.ErrorCode == "" {
			confirmed.Outputs, confirmed.files, err = s.agentOutputs(ctx, request, l, result.Outputs)
			if err != nil && !errors.Is(err, ErrAttachment) {
				return err
			}
		}
		if !ok || err != nil || result.ErrorCode != "" {
			confirmed.Status, confirmed.ErrorCode, confirmed.Outputs = "failed", "invalid_agent_result", nil
		} else {
			outcome = result.Outcome
		}
	case "failed":
		if !identifier(result.ErrorCode, 128) {
			return errors.New("missing agent failure code")
		}
		confirmed.Outputs = nil
		outcome = v.step.FailureOutcome
	default:
		return errors.New("unknown workflow agent status")
	}
	var transition *effectTransition
	if outcome != "" {
		transition, err = s.effectTransition(ctx, v, outcome)
		if err != nil {
			if !errors.Is(err, ErrDecisionInput) {
				return err
			}
			// A bounded edge cannot open its next visit. Preserve any prior agent failure.
			if confirmed.Status != "failed" {
				confirmed.Status, confirmed.ErrorCode, confirmed.Outputs, confirmed.files = "failed", "visit_limit", nil, nil
			}
		}
	}
	return s.finishEffect(ctx, v, result.RunID, transition, &confirmed)
}

// Reference outputs share the named output contract with JSON values. The
// provider supplies identity and ownership before the attempt can commit.
func (s *Service) agentOutputs(ctx context.Context, request AgentExecution, lease *DispatchLease, outputs map[string]json.RawMessage) (map[string]json.RawMessage, []admittedFile, error) {
	if len(request.Outputs) != len(outputs) {
		return nil, nil, ErrAttachment
	}
	inline := make(map[string]json.RawMessage)
	var refs []AttachmentInput
	for port, kind := range request.Outputs {
		value := bytes.TrimSpace(outputs[port])
		if !json.Valid(value) {
			return nil, nil, ErrAttachment
		}
		if !definition.IsReferenceKind(kind) {
			if !matchesJSONKind(value, kind) {
				return nil, nil, ErrAttachment
			}
			inline[port] = outputs[port]
			continue
		}
		var ref struct {
			Target     string
			Revision   string
			Visibility string
		}
		decoder := json.NewDecoder(bytes.NewReader(value))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&ref) != nil || (kind != "link" && ref.Revision == "") {
			return nil, nil, ErrAttachment
		}
		refs = append(refs, AttachmentInput{Port: port, Kind: kind, Target: ref.Target, Revision: ref.Revision, Visibility: ref.Visibility})
	}
	if len(refs) == 0 {
		return inline, nil, nil
	}
	normalized, err := normalizeAttachments(refs)
	if err != nil {
		return nil, nil, err
	}
	authority, ok := s.host.(AgentAttachmentAuthority)
	if !ok {
		return nil, nil, errors.New("workflow agent attachment authority unavailable")
	}
	files, err := resolveFiles(string(lease.ScopeID), lease.RunID, lease.VisitID, "output", normalized, func(input AttachmentInput) (*AdmittedAttachment, error) {
		return authority.AdmitAgentAttachment(ctx, request, input)
	})
	if err != nil {
		return nil, nil, err
	}
	return inline, files, nil
}

func matchesJSONKind(value []byte, kind string) bool {
	if kind == "json" {
		return true
	}
	switch value[0] {
	case '"':
		return kind == "string"
	case '[':
		return kind == "array"
	case '{':
		return kind == "object"
	case 't', 'f':
		return kind == "boolean"
	case 'n':
		return false
	default:
		return kind == "number"
	}
}

func (s *Service) pollAgent(ctx context.Context, v *effectVisit, result *AgentResult) error {
	r, l := v.row, v.lease
	return s.db.write(ctx, func(data *dml.Data) error {
		poll := &pollagent.PollagentInput{ScopeHex: hex.EncodeToString(l.ScopeID), DispatchHex: hexText(l.DispatchID), Kind: l.Kind, Receipt: result.RunID, Token: l.Token, ClaimVersion: l.Version, RunVersion: r.StateVersion, StepVersion: r.StepVersion}
		if err := pollagent.NewPollagentHandlerQueueStatement(data, poll, &pollagent.PollagentOutput{}); err != nil {
			return err
		}
		if err := s.confirmEffect(ctx, data, v, "ready", result.RunID); err != nil {
			return err
		}
		return s.recordAgent(ctx, data, v, &agentCompletion{AgentResult: AgentResult{RunID: result.RunID, TurnID: result.TurnID, Status: "running"}})
	})
}

func (s *Service) recordAgent(ctx context.Context, data *dml.Data, v *effectVisit, result *agentCompletion) error {
	l := v.lease
	scope, run, visit := hex.EncodeToString(l.ScopeID), hexText(l.RunID), hexText(l.VisitID)
	attempt := &recordattempt.RecordattemptInput{ScopeHex: scope, RunHex: run, VisitHex: visit, ResultStatus: result.Status, AgentRunHex: hexText(result.RunID), TurnHex: hexText(result.TurnID), ErrorHex: hexText(result.ErrorCode)}
	if err := recordattempt.NewRecordattemptHandlerQueueStatement(data, attempt, &recordattempt.RecordattemptOutput{}); err != nil {
		return err
	}
	if err := data.Flush(ctx, ""); err != nil {
		return err
	}
	got, err := s.db.entry(transactionContext(ctx, data), l)
	if err != nil {
		return err
	}
	if got.AttemptStatus == nil || *got.AttemptStatus != result.Status || string(got.AgentRunId) != result.RunID || string(got.TurnId) != result.TurnID || string(got.ErrorCode) != result.ErrorCode {
		return errors.New("agent attempt changed during reconciliation")
	}
	for port, payload := range result.Outputs {
		value := digest(string(l.ScopeID), l.RunID, l.VisitID, "output", port, "0", "value")
		slot := digest(string(l.ScopeID), l.RunID, l.VisitID, "output", port, "0", "binding")
		valueHex := hexText(hex.EncodeToString(value[:]))
		insert := &outputjson.OutputjsonInput{ScopeHex: scope, RunHex: run, VisitHex: visit, ValueHex: valueHex, OwnerHex: hex.EncodeToString(v.row.OwnerSubject), Policy: *v.row.PolicyRef, PayloadHex: hex.EncodeToString(payload)}
		if err := outputjson.NewOutputjsonHandlerQueueStatement(data, insert, &outputjson.OutputjsonOutput{}); err != nil {
			return err
		}
		bind := &outputslot.OutputslotInput{ScopeHex: scope, RunHex: run, VisitHex: visit, PortHex: hexText(port), ValueHex: valueHex, SlotHex: hexText(hex.EncodeToString(slot[:]))}
		if err := outputslot.NewOutputslotHandlerQueueStatement(data, bind, &outputslot.OutputslotOutput{}); err != nil {
			return err
		}
	}
	return queueOutputFiles(data, scope, run, visit, result.files)
}
