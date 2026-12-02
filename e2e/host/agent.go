package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"

	"github.com/viant/fluxor/workflow"
)

// The external executor fixture keeps its own journal across worker processes.
type workerHost struct {
	mailboxHost
	dir              string
	loseAgentReceipt bool
}

func fixtureExecutor(performer *workflow.Performer) (workflow.ExecutorPin, error) {
	if performer.Ref != "agent://fixture/reviewer" {
		return workflow.ExecutorPin{}, errors.New("agent unavailable")
	}
	pin := workflow.ExecutorPin{AgentURI: performer.Ref, AgentRevision: "agent-7"}
	if performer.Playbook != "" {
		if performer.Playbook != "playbook://fixture/review" {
			return workflow.ExecutorPin{}, errors.New("playbook unavailable")
		}
		hash := sha256.Sum256([]byte("Review the submitted subject."))
		pin.PlaybookURI, pin.PlaybookRevision, pin.PlaybookHash = performer.Playbook, "playbook-3", hex.EncodeToString(hash[:])
	}
	return pin, nil
}

func (workerHost) AgentAttachmentSubject(_ context.Context, req workflow.AgentExecution) (string, error) {
	if req.Principal.Scope != (workflow.Scope{Issuer: "fixture", Tenant: "tenant", Account: "account-b", Workspace: "workspace"}) || req.Principal.Subject != "reviewer" || req.RunPolicy != "review-team" || req.StepPolicy != "review-team" {
		return "", errors.New("agent unavailable")
	}
	pin, err := fixtureExecutor(&workflow.Performer{Ref: req.Executor.AgentURI, Playbook: req.Executor.PlaybookURI})
	if err != nil || pin != req.Executor {
		return "", errors.New("executor revision unavailable")
	}
	return pin.AgentURI, nil
}

func (h workerHost) journal(ctx context.Context, req workflow.AgentExecution) (*sql.DB, error) {
	if _, err := h.AgentAttachmentSubject(ctx, req); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite3", filepath.Join(h.dir, "agent.db")+"?_busy_timeout=5000")
	if err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS execution(dispatch TEXT PRIMARY KEY,request TEXT NOT NULL,sends INTEGER NOT NULL,finished INTEGER NOT NULL DEFAULT 0)")
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
func (h workerHost) LookupAgent(ctx context.Context, req workflow.AgentExecution) (*workflow.AgentResult, error) {
	db, err := h.journal(ctx, req)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var pinned string
	var finished int
	err = db.QueryRowContext(ctx, "SELECT request,finished FROM execution WHERE dispatch=?", req.DispatchID).Scan(&pinned, &finished)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	raw, err := marshalAgentExecution(req)
	if err != nil {
		return nil, err
	}
	if pinned != string(raw) {
		return nil, errors.New("agent request conflict")
	}
	result := &workflow.AgentResult{Status: "running", RunID: "run-" + req.DispatchID, TurnID: "turn-" + req.DispatchID}
	if finished < 0 {
		result.Status, result.ErrorCode = "failed", "executor_failed"
		return result, nil
	}
	if finished > 0 {
		result.Status, result.Outcome = "completed", "ready"
		if req.Outputs["draftDoc"] == "document" {
			raw, err := json.Marshal(map[string]string{"target": "doc://fixture/" + req.DispatchID, "revision": "3"})
			if err != nil {
				return nil, err
			}
			result.Outputs = map[string]json.RawMessage{"draftDoc": raw}
		}
		if _, declared := req.Outputs["summary"]; declared {
			result.Outputs = map[string]json.RawMessage{"summary": req.Inputs["subject"]}
		}
	}
	return result, nil
}
func (h workerHost) EnsureAgent(ctx context.Context, req workflow.AgentExecution) (*workflow.AgentResult, error) {
	db, err := h.journal(ctx, req)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	raw, err := marshalAgentExecution(req)
	if err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, "INSERT INTO execution(dispatch,request,sends) VALUES(?,?,1) ON CONFLICT(dispatch) DO UPDATE SET sends=sends+1 WHERE request=excluded.request", req.DispatchID, string(raw))
	if err != nil {
		return nil, err
	}
	if h.loseAgentReceipt {
		return nil, errors.New("simulated lost agent receipt")
	}
	return h.LookupAgent(ctx, req)
}

func (h workerHost) AuthorizeAgentInput(_ context.Context, a workflow.AgentInputAccess) (bool, error) {
	return a.Principal.Scope == (workflow.Scope{Issuer: "fixture", Tenant: "tenant", Account: "account-b", Workspace: "workspace"}) &&
		a.Owner == "reviewer" && a.Principal.Subject == a.Owner && a.RunPolicy == "review-team" && a.ValuePolicy == a.RunPolicy &&
		a.ProducerPolicy == a.RunPolicy && a.ConsumerPolicy == a.RunPolicy && a.Executor.AgentURI == "agent://fixture/reviewer", nil
}

func (h workerHost) AdmitAgentAttachment(ctx context.Context, req workflow.AgentExecution, input workflow.AttachmentInput) (*workflow.AdmittedAttachment, error) {
	if input.Port != "draftDoc" || input.Target != "doc://fixture/"+req.DispatchID || input.Kind != "document" || input.Revision != "3" || input.Visibility != "private" {
		return nil, workflow.ErrAttachment
	}
	db, err := h.journal(ctx, req)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var finished int
	if err = db.QueryRowContext(ctx, "SELECT finished FROM execution WHERE dispatch=?", req.DispatchID).Scan(&finished); err != nil {
		return nil, err
	}
	if finished != 1 {
		return nil, workflow.ErrAttachment
	}
	return &workflow.AdmittedAttachment{Kind: input.Kind, Target: input.Target, Revision: input.Revision, Owner: req.Executor.AgentURI, PolicyRef: req.StepPolicy, Fingerprint: sha256.Sum256([]byte("reviewed draft revision 3"))}, nil
}

func marshalAgentExecution(req workflow.AgentExecution) ([]byte, error) {
	return json.Marshal(struct {
		workflow.AgentRequest
		Attachments []workflow.BoundReference `json:"attachments,omitempty"`
	}{req.AgentRequest, req.Attachments})
}
