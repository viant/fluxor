package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/viant/datly/exec"
	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/deliver"
	"github.com/viant/fluxor/internal/workflow/enterevent"
	"github.com/viant/fluxor/internal/workflow/enterrun"
	"github.com/viant/fluxor/internal/workflow/enterstep"
	"github.com/viant/fluxor/internal/workflow/entry"
	"github.com/viant/fluxor/internal/workflow/opentask"
)

var ErrLeaseLost = errors.New("workflow dispatch lease no longer owns this visit")

// WorkDispatch handles one serverless notification. A duplicate notification for
// a delivered or currently leased dispatch has no further work to perform.
func (s *Service) WorkDispatch(ctx context.Context, scopeID, dispatchID []byte, ttl time.Duration) (bool, error) {
	lease, err := s.db.ClaimDispatch(ctx, scopeID, dispatchID, ttl)
	if err != nil || lease == nil {
		return false, err
	}
	err = s.work(ctx, lease)
	return err == nil, err
}

// WorkNext settles one overdue human review or executes one due dispatch.
func (s *Service) WorkNext(ctx context.Context, ttl time.Duration) (bool, error) {
	expired, err := s.db.expireNext(ctx)
	if expired || err != nil {
		return expired, err
	}
	lease, err := s.db.ClaimNext(ctx, ttl)
	if err != nil || lease == nil {
		return false, err
	}
	err = s.work(ctx, lease)
	return err == nil, err
}

func (s *Service) work(ctx context.Context, lease *DispatchLease) error {
	switch lease.Kind {
	case "agent":
		return s.runAgent(ctx, lease)
	case "message":
		return s.deliverMessage(ctx, lease)
	}
	return s.db.Enter(ctx, lease)
}

func (d *Database) entry(ctx context.Context, lease *DispatchLease) (*entry.Entry, error) {
	in := &entry.EntryInput{}
	in.SetScopeID(lease.ScopeID)
	in.SetDispatchID([]byte(lease.DispatchID))
	out, err := d.entryReader.Read(ctx, in, nil, func(name string) (any, bool, error) {
		switch name {
		case "ScopeID":
			return in.ScopeID, true, nil
		case "DispatchID":
			return in.DispatchID, true, nil
		}
		return nil, false, nil
	})
	if err != nil {
		return nil, err
	}
	rows := out.(*entry.EntryOutput).Entries
	if len(rows) != 1 || string(rows[0].RunId) != lease.RunID || string(rows[0].VisitId) != lease.VisitID {
		return nil, ErrLeaseLost
	}
	return rows[0], nil
}

func pinnedDocument(checkpoint, hash []byte) ([]byte, error) {
	var cp runCheckpoint
	if err := json.Unmarshal(checkpoint, &cp); err != nil {
		return nil, fmt.Errorf("decode workflow checkpoint: %w", err)
	}
	fingerprint := sha256.Sum256(cp.Definition)
	if !bytes.Equal(fingerprint[:], hash) {
		return nil, errors.New("workflow checkpoint fingerprint mismatch")
	}
	return cp.Definition, nil
}

// Enter executes a claimed first or successor visit from its pinned definition.
// Human visits create an assignment. Terminal visits close the run. A superseded
// worker cannot acknowledge work or change run state.
func (d *Database) Enter(ctx context.Context, lease *DispatchLease) error {
	if lease == nil || lease.Kind != "resume" || lease.Token == "" {
		return ErrLeaseLost
	}
	row, err := d.entry(ctx, lease)
	if err != nil {
		return err
	}
	if row.Status == nil || *row.Status != "leased" {
		return ErrLeaseLost
	}
	document, err := pinnedDocument(row.CheckpointBytes, row.DefinitionHash)
	if err != nil {
		return err
	}
	graph, err := DecodeDefinition(document)
	if err != nil {
		return err
	}
	step, ok := graph.Steps[string(row.NodeId)]
	if !ok || row.PolicyRef == nil {
		return errors.New("incomplete persisted workflow visit")
	}
	kind := graph.Tasks[step.Task].Kind
	runStatus, stepStatus, eventKind := "completed", "completed", "completed"
	switch kind {
	case "human":
		runStatus, stepStatus, eventKind = "waiting", "waiting", "task_opened"
	case "ai":
		runStatus, stepStatus, eventKind = "waiting", "waiting", "agent_queued"
	case "message":
		runStatus, stepStatus, eventKind = "waiting", "waiting", "message_queued"
	case "terminal":
	default:
		return fmt.Errorf("workflow %s visit requires a host executor", kind)
	}
	var request []byte
	if kind == "message" {
		request, err = d.messageRequest(ctx, lease, *step.Message, graph.Tasks[step.Task].Outcomes)
		if err != nil {
			return err
		}
	}
	if kind == "ai" {
		request, err = d.agentIntent(ctx, lease, row, graph, step)
		if err != nil {
			return err
		}
	}
	var reviewBytes []byte
	if len(step.ReviewAttachments) > 0 {
		files, err := d.pinFiles(ctx, lease, step.ReviewAttachments)
		if err != nil {
			return err
		}
		reviewBytes, err = json.Marshal(files)
		if err != nil {
			return err
		}
	}
	return d.write(ctx, func(data *dml.Data) error {
		if err := d.commitEntry(ctx, data, lease, row, step, runStatus, stepStatus, eventKind, reviewBytes); err != nil {
			return err
		}
		if kind == "message" {
			return queueEffect(data, lease, "message", request)
		}
		if kind == "ai" {
			return queueAgent(data, lease, request)
		}
		return nil
	})
}

// write gives the generated statement handlers one Datly transaction.
func (d *Database) write(ctx context.Context, apply func(*dml.Data) error) error {
	data := dml.NewData(d.pool)
	if err := data.BeginInvocation(); err != nil {
		return err
	}
	finished := false
	defer func() {
		if !finished {
			_ = data.Complete(ctx, errors.New("workflow command interrupted"))
		}
	}()
	cause := apply(data)
	err := data.Complete(ctx, cause)
	finished = true
	if cause != nil && !errors.Is(err, cause) {
		return errors.Join(cause, err)
	}
	return err
}

func (d *Database) commitEntry(ctx context.Context, data *dml.Data, lease *DispatchLease, row *entry.Entry, step Step, runStatus, stepStatus, eventKind string, reviewBytes []byte) error {
	scopeHex, runHex, visitHex := hex.EncodeToString(lease.ScopeID), hex.EncodeToString(row.RunId), hex.EncodeToString(row.VisitId)
	receipt := uuid.NewString()
	claim := &deliver.DeliverInput{
		Receipt: receipt, ScopeHex: scopeHex, DispatchHex: hex.EncodeToString([]byte(lease.DispatchID)),
		Token: lease.Token, ClaimVersion: lease.Version, RunVersion: row.StateVersion, StepVersion: row.StepVersion,
	}
	if err := deliver.NewDeliverHandlerQueueStatement(data, claim, &deliver.DeliverOutput{}); err != nil {
		return err
	}
	// Read our conditional acknowledgement inside the same Datly transaction
	// before queuing any task, event or state change.
	if err := data.Flush(ctx, ""); err != nil {
		return err
	}
	txContext := transactionContext(ctx, data)
	owned, err := d.entry(txContext, lease)
	if err != nil {
		return err
	}
	if owned.ReceiptRef == nil || *owned.ReceiptRef != receipt {
		return ErrLeaseLost
	}
	run := &enterrun.EnterrunInput{ScopeHex: scopeHex, RunHex: runHex, RunVersion: row.StateVersion, RunStatus: runStatus}
	if err = enterrun.NewEnterrunHandlerQueueStatement(data, run, &enterrun.EnterrunOutput{}); err != nil {
		return err
	}
	visit := &enterstep.EnterstepInput{ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, StepVersion: row.StepVersion, StepStatus: stepStatus}
	if err = enterstep.NewEnterstepHandlerQueueStatement(data, visit, &enterstep.EnterstepOutput{}); err != nil {
		return err
	}
	if eventKind == "task_opened" {
		reviewed := reviewFingerprint(row.DefinitionHash, row.CheckpointBytes, lease.RunID, lease.VisitID, row.StepVersion+1, reviewBytes)
		task := &opentask.OpentaskInput{
			ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, TaskHex: hex.EncodeToString([]byte(uuid.NewString())),
			OpenedAt: owned.DatabaseTime, AssigneeKind: step.Performer.Kind, AssigneeHex: hex.EncodeToString([]byte(step.Performer.Ref)),
			ReviewHex: hex.EncodeToString(reviewed[:]), StepVersion: row.StepVersion + 1,
		}
		if step.TimeoutSeconds > 0 {
			opened, err := time.Parse(time.DateTime, owned.DatabaseTime)
			if err != nil {
				return fmt.Errorf("invalid task opening time: %w", err)
			}
			task.ExpiresAt = opened.Add(time.Duration(step.TimeoutSeconds) * time.Second).Format(time.DateTime)
		}
		if err = opentask.NewOpentaskHandlerQueueStatement(data, task, &opentask.OpentaskOutput{}); err != nil {
			return err
		}
	}
	event := &enterevent.EntereventInput{
		ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, Sequence: row.StateVersion + 1,
		EventHex: hex.EncodeToString(reviewBytes), EventKind: eventKind, ActorHex: hex.EncodeToString(row.OwnerSubject), Policy: *row.PolicyRef,
	}
	return enterevent.NewEntereventHandlerQueueStatement(data, event, &enterevent.EntereventOutput{})
}

func transactionContext(ctx context.Context, data *dml.Data) context.Context {
	return exec.WithInvocationTransactionLookup(ctx, func(_ context.Context, pool *sql.DB) (*sql.Tx, error) {
		owner, tx := data.InvocationTransaction()
		if owner != pool || tx == nil {
			return nil, errors.New("workflow transaction unavailable")
		}
		return tx, nil
	})
}
