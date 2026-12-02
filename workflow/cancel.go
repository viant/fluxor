package workflow

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/cancelattempts"
	"github.com/viant/fluxor/internal/workflow/cancelrun"
	"github.com/viant/fluxor/internal/workflow/cancelstate"
	"github.com/viant/fluxor/internal/workflow/canceltasks"
	"github.com/viant/fluxor/internal/workflow/cancelvisits"
	"github.com/viant/fluxor/internal/workflow/cancelwork"
	"github.com/viant/fluxor/internal/workflow/enterevent"
)

var (
	ErrCancelInput    = errors.New("run ID and positive expected version required")
	ErrCancelDenied   = errors.New("workflow cancellation unavailable to this caller")
	ErrCancelConflict = errors.New("run version or status no longer permits cancellation")
)

// CancellationAuthority grants the command and its operational receipt for this run.
type CancellationAuthority interface {
	AuthorizeCancellation(ctx context.Context, actor Principal, runID, runPolicy, startedBy string) (bool, error)
}

type CancelRequest struct {
	RunID           string `json:"runId"`
	ExpectedVersion int    `json:"expectedVersion"`
}

type UnresolvedDispatch struct {
	DispatchID string `json:"dispatchId"`
	Kind       string `json:"kind"`
}

type CancelReceipt struct {
	RunID     string               `json:"runId"`
	Status    string               `json:"status"`
	Version   int                  `json:"version"`
	Reconcile []UnresolvedDispatch `json:"reconcile"`
}

func (s *Service) Cancel(ctx context.Context, p Principal, req CancelRequest) (*CancelReceipt, error) {
	if !identifier(req.RunID, 64) || req.ExpectedVersion < 1 {
		return nil, ErrCancelInput
	}
	row, _, err := s.read(ctx, p, req.RunID)
	if err != nil {
		return nil, err
	}
	authority, ok := s.host.(CancellationAuthority)
	if !ok {
		return nil, ErrCancelDenied
	}
	allowed, err := authority.AuthorizeCancellation(ctx, p, req.RunID, *row.PolicyRef, string(row.StartedBy))
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, ErrCancelDenied
	}
	if row.Status == nil || row.StateVersion == nil {
		return nil, fmt.Errorf("incomplete workflow run")
	}
	if *row.Status != "cancelled" {
		if (*row.Status != "running" && *row.Status != "waiting") || *row.StateVersion != req.ExpectedVersion {
			return nil, ErrCancelConflict
		}
		err = s.db.write(ctx, func(data *dml.Data) error { return s.db.cancel(ctx, data, row.ScopeId, req, p.Subject, *row.PolicyRef) })
	}
	// A concurrent cancellation or a lost commit response can leave the requested
	// revision committed even when this writer observed an error.
	rows, readErr := s.db.cancellation(ctx, row.ScopeId, req.RunID)
	if readErr != nil {
		return nil, errors.Join(err, readErr)
	}
	state := rows[0]
	if state.Status != "cancelled" || state.StateVersion-1 != req.ExpectedVersion || state.EventKind != "cancelled" {
		if err != nil {
			return nil, err
		}
		return nil, ErrCancelConflict
	}
	receipt := &CancelReceipt{RunID: req.RunID, Status: state.Status, Version: state.StateVersion, Reconcile: []UnresolvedDispatch{}}
	for _, row := range rows {
		if len(row.DispatchId) > 0 {
			receipt.Reconcile = append(receipt.Reconcile, UnresolvedDispatch{DispatchID: string(row.DispatchId), Kind: row.DispatchKind})
		}
	}
	return receipt, nil
}

func (d *Database) cancellation(ctx context.Context, scope []byte, runID string) ([]*cancelstate.Cancellation, error) {
	in := &cancelstate.CancelstateInput{}
	in.SetScopeID(scope)
	in.SetRunID([]byte(runID))
	out, err := d.cancelReader.Read(ctx, in, nil, func(name string) (any, bool, error) {
		switch name {
		case "ScopeID":
			return in.ScopeID, true, nil
		case "RunID":
			return in.RunID, true, nil
		}
		return nil, false, nil
	})
	if err != nil {
		return nil, err
	}
	rows := out.(*cancelstate.CancelstateOutput).Rows
	if len(rows) == 0 {
		return nil, ErrRunNotFound
	}
	return rows, nil
}

func (d *Database) cancel(ctx context.Context, data *dml.Data, scopeID []byte, req CancelRequest, actor, policy string) error {
	scope, run := hex.EncodeToString(scopeID), hexText(req.RunID)
	cas := &cancelrun.CancelrunInput{ScopeHex: scope, RunHex: run, RunVersion: req.ExpectedVersion}
	if err := cancelrun.NewCancelrunHandlerQueueStatement(data, cas, &cancelrun.CancelrunOutput{}); err != nil {
		return err
	}
	if err := data.Flush(ctx, ""); err != nil {
		return err
	}
	rows, err := d.cancellation(transactionContext(ctx, data), scopeID, req.RunID)
	if err != nil {
		return err
	}
	state := rows[0]
	if state.Status != "cancelled" || state.StateVersion-1 != req.ExpectedVersion {
		return ErrCancelConflict
	}
	if state.EventKind == "cancelled" {
		return nil
	}
	if state.EventKind != "" {
		return fmt.Errorf("cancellation revision already has an event")
	}
	if err = cancelwork.NewCancelworkHandlerQueueStatement(data, &cancelwork.CancelworkInput{ScopeHex: scope, RunHex: run}, &cancelwork.CancelworkOutput{}); err != nil {
		return err
	}
	if err = cancelattempts.NewCancelattemptsHandlerQueueStatement(data, &cancelattempts.CancelattemptsInput{ScopeHex: scope, RunHex: run}, &cancelattempts.CancelattemptsOutput{}); err != nil {
		return err
	}
	if err = canceltasks.NewCanceltasksHandlerQueueStatement(data, &canceltasks.CanceltasksInput{ScopeHex: scope, RunHex: run}, &canceltasks.CanceltasksOutput{}); err != nil {
		return err
	}
	if err = cancelvisits.NewCancelvisitsHandlerQueueStatement(data, &cancelvisits.CancelvisitsInput{ScopeHex: scope, RunHex: run}, &cancelvisits.CancelvisitsOutput{}); err != nil {
		return err
	}
	event := &enterevent.EntereventInput{ScopeHex: scope, RunHex: run, Sequence: state.StateVersion, EventKind: "cancelled", ActorHex: hexText(actor), Policy: policy}
	return enterevent.NewEntereventHandlerQueueStatement(data, event, &enterevent.EntereventOutput{})
}
