package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/closestep"
	"github.com/viant/fluxor/internal/workflow/closetask"
	"github.com/viant/fluxor/internal/workflow/decide"
	"github.com/viant/fluxor/internal/workflow/resumerun"
	"github.com/viant/fluxor/internal/workflow/review"
)

var (
	ErrDecisionConflict = errors.New("workflow task changed or a different decision was recorded")
	ErrDecisionDenied   = errors.New("workflow decision unavailable to this caller")
	ErrDecisionInput    = errors.New("invalid workflow decision")
)

// HumanDecisionAuthority verifies direct human interaction for the authenticated
// request, scoped to the task. A delegated agent identity alone is insufficient.
type HumanDecisionAuthority interface {
	AuthorizeHumanDecision(context.Context, Principal, TaskAccess) (bool, error)
}

type DecisionRequest struct {
	Attachments         []AttachmentInput `json:"attachments,omitempty"`
	TaskID              string            `json:"taskId"`
	Key                 string            `json:"key"`
	Outcome             string            `json:"outcome"`
	ExpectedStepVersion int               `json:"expectedStepVersion"`
	ReviewHash          string            `json:"reviewHash"`
	Note                string            `json:"note,omitempty"`
}

type DecisionReceipt struct {
	TaskID          string `json:"taskId"`
	RunID           string `json:"runId"`
	VisitID         string `json:"visitId"`
	Outcome         string `json:"outcome"`
	ReviewedVersion int    `json:"reviewedVersion"`
}

func (d *Database) review(ctx context.Context, scope []byte, task string) (*review.Review, error) {
	in := &review.ReviewInput{}
	in.SetScopeID(scope)
	in.SetTaskID([]byte(task))
	out, err := d.reviewReader.Read(ctx, in, nil, func(name string) (any, bool, error) {
		switch name {
		case "ScopeID":
			return in.ScopeID, true, nil
		case "TaskID":
			return in.TaskID, true, nil
		}
		return nil, false, nil
	})
	if err != nil {
		return nil, err
	}
	rows := out.(*review.ReviewOutput).Reviews
	if len(rows) != 1 {
		return nil, ErrDecisionDenied
	}
	return rows[0], nil
}

func (s *Service) readableReview(ctx context.Context, p Principal, scope []byte, task string) (*review.Review, error) {
	row, err := s.db.review(ctx, scope, task)
	if err != nil {
		return nil, err
	}
	access := reviewAccess(row)
	members, err := s.recipients(ctx, p)
	if err != nil {
		return nil, err
	}
	if !members[access.Assignee] {
		return nil, ErrDecisionDenied
	}
	if _, err = s.host.AuthorizeRead(ctx, p, access.RunID, access.RunPolicy); err != nil {
		return nil, err
	}
	visible, err := s.host.AuthorizeTask(ctx, p, access)
	if err != nil {
		return nil, err
	}
	if !visible {
		return nil, ErrDecisionDenied
	}
	return row, nil
}

func reviewAccess(row *review.Review) TaskAccess {
	return TaskAccess{RunID: string(row.RunId), VisitID: string(row.VisitId), RunPolicy: row.RunPolicy, StepPolicy: row.StepPolicy, Assignee: Assignee{row.AssigneeKind, string(row.AssigneeKey)}}
}

func (s *Service) authorizedReview(ctx context.Context, p Principal, scope []byte, task string) (*review.Review, error) {
	authority, ok := s.host.(HumanDecisionAuthority)
	if !ok {
		return nil, ErrDecisionDenied
	}
	row, err := s.readableReview(ctx, p, scope, task)
	if err != nil {
		return nil, err
	}
	allowed, err := authority.AuthorizeHumanDecision(ctx, p, reviewAccess(row))
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, ErrDecisionDenied
	}
	return row, nil
}

// AssignmentDetail describes the exact visit a reviewer can act on.
type AssignmentDetail struct {
	ExpiresAt        string           `json:"expiresAt,omitempty"`
	Outcome          string           `json:"outcome,omitempty"`
	References       []BoundReference `json:"references,omitempty"`
	ReviewIncomplete bool             `json:"reviewIncomplete,omitempty"`
	ID               string           `json:"id"`
	RunID            string           `json:"runId"`
	VisitID          string           `json:"visitId"`
	Step             string           `json:"step"`
	Status           string           `json:"status"`
	StepVersion      int              `json:"stepVersion"`
	ReviewHash       string           `json:"reviewHash"`
	Outcomes         []string         `json:"outcomes,omitempty"`
}

func (s *Service) GetAssignment(ctx context.Context, p Principal, id string) (*AssignmentDetail, error) {
	scope, err := p.Scope.id()
	if err != nil {
		return nil, err
	}
	if !identifier(p.Subject, 255) || !identifier(id, 64) {
		return nil, ErrInvalidTaskQuery
	}
	row, err := s.readableReview(ctx, p, scope[:], id)
	if err != nil {
		return nil, err
	}
	result := &AssignmentDetail{
		ID: id, RunID: string(row.RunId), VisitID: string(row.VisitId), Step: string(row.NodeId),
		Status: row.TaskStatus, StepVersion: row.ExpectedStepVersion, ReviewHash: hex.EncodeToString(row.ReviewHash),
	}
	if row.Expires != "" {
		expires, err := time.Parse(time.DateTime, row.Expires)
		if err != nil {
			return nil, fmt.Errorf("invalid review deadline: %w", err)
		}
		result.ExpiresAt = expires.UTC().Format(time.RFC3339)
	}
	if row.TaskStatus == "completed" && row.DecisionPolicy != "" {
		visible := row.DecisionPolicy == row.StepPolicy
		if authority, ok := s.host.(StepHistoryAuthority); ok {
			grant, err := authority.AuthorizeStepHistory(ctx, p, StepHistoryAccess{
				RunID: result.RunID, VisitID: result.VisitID, RunPolicy: row.RunPolicy, StepPolicy: row.StepPolicy,
				Owner: string(row.VisitOwner), DecisionPolicy: row.DecisionPolicy, DecisionActor: string(row.DecisionActor),
			})
			if err != nil {
				return nil, err
			}
			visible = grant.Visible && grant.ReadOutcome
		}
		if visible {
			result.Outcome = string(row.DecidedOutcome)
		}
	}
	if row.TaskStatus == "pending" {
		result.Status = "active"
		document, err := pinnedDocument(row.CheckpointBytes, row.DefinitionHash)
		if err != nil {
			return nil, err
		}
		graph, err := DecodeDefinition(document)
		if err != nil {
			return nil, err
		}
		step, ok := graph.Steps[result.Step]
		if !ok || graph.Tasks[step.Task].Kind != "human" {
			return nil, errors.New("invalid persisted human assignment")
		}
		if len(step.ReviewAttachments) > 0 && len(row.ReviewBytes) == 0 {
			return nil, ErrDecisionConflict
		}
		result.Outcomes = graph.Tasks[step.Task].Outcomes
	}
	if len(row.ReviewBytes) > 0 {
		var complete bool
		result.References, complete, err = s.reviewMaterial(ctx, p, scope[:], row)
		if err != nil {
			return nil, err
		}
		result.ReviewIncomplete = !complete
	}
	return result, nil
}

func decisionReceipt(row *review.Review, req DecisionRequest, actor, hash string) (*DecisionReceipt, error) {
	if !strings.EqualFold(row.ReceiptHash, hash) || !strings.EqualFold(row.ReceiptActor, hexText(actor)) || row.TaskStatus != "completed" {
		return nil, ErrDecisionConflict
	}
	return &DecisionReceipt{TaskID: req.TaskID, RunID: string(row.RunId), VisitID: string(row.VisitId), Outcome: req.Outcome, ReviewedVersion: req.ExpectedStepVersion}, nil
}

func hexText(text string) string { return hex.EncodeToString([]byte(text)) }

// Respond records the decision and schedules its successor in one transaction.
// The same authorized human may recover the receipt after a lost response.
func (s *Service) Respond(ctx context.Context, p Principal, req DecisionRequest) (*DecisionReceipt, error) {
	scope, err := p.Scope.id()
	if err != nil {
		return nil, err
	}
	hashBytes, err := hex.DecodeString(req.ReviewHash)
	if err != nil || len(hashBytes) != sha256.Size || !identifier(p.Subject, 255) || !identifier(req.TaskID, 64) || !identifier(req.Key, 512) || !identifier(req.Outcome, 128) || req.ExpectedStepVersion < 1 || len(req.Note) > 65536 {
		return nil, ErrDecisionInput
	}
	req.ReviewHash = hex.EncodeToString(hashBytes)
	req.Attachments, err = normalizeAttachments(req.Attachments)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	fingerprint := sha256.Sum256(raw)
	requestHex := hex.EncodeToString(fingerprint[:])
	row, err := s.authorizedReview(ctx, p, scope[:], req.TaskID)
	if err != nil {
		return nil, err
	}
	if row.ReceiptHash != "" {
		return decisionReceipt(row, req, p.Subject, requestHex)
	}
	if row.TaskStatus != "pending" || row.StepStatus != "waiting" || row.RunStatus != "waiting" || row.StepVersion != req.ExpectedStepVersion || row.ExpectedStepVersion != row.StepVersion || hex.EncodeToString(row.ReviewHash) != req.ReviewHash {
		return nil, ErrDecisionConflict
	}
	document, err := pinnedDocument(row.CheckpointBytes, row.DefinitionHash)
	if err != nil {
		return nil, err
	}
	graph, err := DecodeDefinition(document)
	if err != nil {
		return nil, err
	}
	step := graph.Steps[string(row.NodeId)]
	edge, ok := step.Transitions[req.Outcome]
	if !ok || graph.Tasks[step.Task].Kind != "human" {
		return nil, ErrDecisionInput
	}
	if len(step.ReviewAttachments) > 0 {
		_, complete, err := s.reviewMaterial(ctx, p, scope[:], row)
		if err != nil {
			return nil, err
		}
		if !complete {
			return nil, ErrDecisionDenied
		}
	}
	resolveReceipt := func(cause error) (*DecisionReceipt, error) {
		fresh, readErr := s.authorizedReview(ctx, p, scope[:], req.TaskID)
		if readErr != nil {
			return nil, readErr
		}
		if fresh.ReceiptHash != "" {
			return decisionReceipt(fresh, req, p.Subject, requestHex)
		}
		if cause != nil {
			return nil, cause
		}
		return nil, ErrDecisionConflict
	}
	next, err := s.db.nextVisitNumber(ctx, scope[:], row.RunId, graph, edge)
	if errors.Is(err, ErrDecisionInput) {
		// An identical submission can consume the last visit after this
		// caller has already read the pending assignment.
		return resolveReceipt(err)
	}
	if err != nil {
		return nil, err
	}
	pin, err := successorExecutor(row.CheckpointBytes, graph, edge.To)
	if err != nil {
		return nil, err
	}
	revision := &Revision{Provider: string(row.DefinitionProvider), URI: row.DefinitionUri, Revision: string(row.DefinitionRevision), SnapshotRef: row.DefinitionSnapshotRef, Document: document, PolicyRef: row.RunPolicy, Fingerprint: sha256.Sum256(document)}
	files, err := s.admitFiles(ctx, p, revision, string(scope[:]), string(row.RunId), string(row.VisitId), "output", req.Attachments)
	if err != nil {
		return nil, err
	}
	err = s.db.write(ctx, func(data *dml.Data) error {
		return s.commitDecision(ctx, data, scope[:], p, row, req, raw, requestHex, edge, next, files, pin)
	})
	return resolveReceipt(err)
}

func (s *Service) commitDecision(ctx context.Context, data *dml.Data, scope []byte, p Principal, row *review.Review, req DecisionRequest, raw []byte, requestHex string, edge Transition, next int, files []admittedFile, pin ExecutorPin) error {
	scopeHex, runHex, visitHex := hex.EncodeToString(scope), hex.EncodeToString(row.RunId), hex.EncodeToString(row.VisitId)
	taskHex, actorHex := hexText(req.TaskID), hexText(p.Subject)
	// Lock the task with its conditional update before inserting its child
	// receipt. Concurrent reviewers otherwise both hold an InnoDB foreign-key
	// read lock on the task when they try to upgrade it to a write lock.
	task := &closetask.ClosetaskInput{ScopeHex: scopeHex, TaskHex: taskHex, AssigneeKind: row.AssigneeKind, AssigneeHex: hex.EncodeToString(row.AssigneeKey), StepVersion: row.StepVersion, ReviewHex: req.ReviewHash}
	if err := closetask.NewClosetaskHandlerQueueStatement(data, task, &closetask.ClosetaskOutput{}); err != nil {
		return err
	}
	receipt := &decide.DecideInput{
		ScopeHex: scopeHex, TaskHex: taskHex, KeyHex: hexText(req.Key), RequestHex: requestHex, ActorHex: actorHex,
		OutcomeHex: hexText(req.Outcome), ReviewHex: req.ReviewHash, StepVersion: row.StepVersion, Policy: row.StepPolicy, ResponseHex: hex.EncodeToString(raw),
	}
	if err := decide.NewDecideHandlerQueueStatement(data, receipt, &decide.DecideOutput{}); err != nil {
		return err
	}
	visit := &closestep.ClosestepInput{NewStatus: "completed", ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, StepVersion: row.StepVersion}
	if err := closestep.NewClosestepHandlerQueueStatement(data, visit, &closestep.ClosestepOutput{}); err != nil {
		return err
	}
	run := &resumerun.ResumerunInput{NewStatus: "running", ScopeHex: scopeHex, RunHex: runHex, RunVersion: row.StateVersion, BusinessHex: hexText(edge.BusinessState)}
	if err := resumerun.NewResumerunHandlerQueueStatement(data, run, &resumerun.ResumerunOutput{}); err != nil {
		return err
	}
	if err := data.Flush(ctx, ""); err != nil {
		return err
	}
	// A stale version, an expired assignment or a concurrent reassignment must
	// roll back the receipt and all tentative updates.
	committed, err := s.db.review(transactionContext(ctx, data), scope, req.TaskID)
	if err != nil {
		return err
	}
	if committed.TaskStatus != "completed" || committed.RunStatus != "running" || committed.StateVersion != row.StateVersion+1 || committed.StepStatus != "completed" || committed.StepVersion != row.StepVersion+1 || !strings.EqualFold(committed.ReceiptHash, requestHex) || committed.StepPolicy != row.StepPolicy || committed.RunPolicy != row.RunPolicy {
		return ErrDecisionConflict
	}
	if err = queueOutputFiles(data, scopeHex, runHex, visitHex, files); err != nil {
		return err
	}
	source := transitionSource{
		scopeHex: scopeHex, runHex: runHex, visitHex: visitHex, actorHex: actorHex,
		owner: row.StartedBy, runPolicy: row.RunPolicy, stepPolicy: row.StepPolicy,
		version: row.StateVersion, node: string(row.NodeId), previousState: string(row.BusinessState),
	}
	return source.queueSuccessor(data, req.Outcome, edge, next, pin)
}
