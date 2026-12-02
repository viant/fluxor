package workflow

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/closestep"
	"github.com/viant/fluxor/internal/workflow/effectack"
	"github.com/viant/fluxor/internal/workflow/enterevent"
	"github.com/viant/fluxor/internal/workflow/entry"
	"github.com/viant/fluxor/internal/workflow/resumerun"
)

type effectVisit struct {
	lease *DispatchLease
	row   *entry.Entry
	graph *Definition
	step  Step
}

func (v *effectVisit) principal() Principal {
	r := v.row
	return Principal{Scope: Scope{Issuer: string(r.IssuerId), Tenant: string(r.TenantId), Account: string(r.AccountId), Workspace: string(r.WorkspaceId)}, Subject: string(r.OwnerSubject)}
}

func (d *Database) leasedEffectEntry(ctx context.Context, lease *DispatchLease) (*entry.Entry, error) {
	r, err := d.entry(ctx, lease)
	if err != nil {
		return nil, err
	}
	if r.Status == nil || *r.Status != "leased" || r.LeaseToken == nil || *r.LeaseToken != lease.Token || r.ClaimVersion != lease.Version || r.Unexpired != 1 || r.StepStatus != "waiting" || r.RunStatus != "waiting" {
		return nil, ErrLeaseLost
	}
	return r, nil
}

func (s *Service) loadEffect(ctx context.Context, lease *DispatchLease, kind string) (*effectVisit, error) {
	r, err := s.db.leasedEffectEntry(ctx, lease)
	if err != nil {
		return nil, err
	}
	document, err := pinnedDocument(r.CheckpointBytes, r.DefinitionHash)
	if err != nil {
		return nil, err
	}
	g, err := DecodeDefinition(document)
	if err != nil {
		return nil, err
	}
	step := g.Steps[string(r.NodeId)]
	if g.Tasks[step.Task].Kind != kind || r.PolicyRef == nil {
		return nil, errors.New("effect differs from its pinned workflow visit")
	}
	return &effectVisit{lease: lease, row: r, graph: g, step: step}, nil
}

type effectTransition struct {
	outcome string
	edge    Transition
	next    int
	pin     ExecutorPin
}

func (s *Service) effectTransition(ctx context.Context, v *effectVisit, outcome string) (*effectTransition, error) {
	edge, ok := v.step.Transitions[outcome]
	if !ok {
		return nil, errors.New("unknown workflow outcome")
	}
	next, err := s.db.nextVisitNumber(ctx, v.lease.ScopeID, v.row.RunId, v.graph, edge)
	if err != nil {
		return nil, err
	}
	pin, err := successorExecutor(v.row.CheckpointBytes, v.graph, edge.To)
	if err != nil {
		return nil, err
	}
	return &effectTransition{outcome: outcome, edge: edge, next: next, pin: pin}, nil
}

func (s *Service) finishEffect(ctx context.Context, v *effectVisit, receipt string, transition *effectTransition, agent *agentCompletion) error {
	return s.db.write(ctx, func(data *dml.Data) error {
		r, l := v.row, v.lease
		scope, run, visit := hex.EncodeToString(l.ScopeID), hexText(l.RunID), hexText(l.VisitID)
		ack := &effectack.EffectackInput{Kind: l.Kind, ScopeHex: scope, DispatchHex: hexText(l.DispatchID), Receipt: receipt, Token: l.Token, ClaimVersion: l.Version, RunVersion: r.StateVersion, StepVersion: r.StepVersion}
		if err := effectack.NewEffectackHandlerQueueStatement(data, ack, &effectack.EffectackOutput{}); err != nil {
			return err
		}
		dispatchStatus := "delivered"
		if receipt == "" {
			dispatchStatus = "cancelled"
		}
		if err := s.confirmEffect(ctx, data, v, dispatchStatus, receipt); err != nil {
			return err
		}
		runStatus, stepStatus, business := "running", "completed", ""
		if transition == nil {
			runStatus, stepStatus = "failed", "failed"
		} else {
			business = transition.edge.BusinessState
			if agent != nil && agent.Status == "failed" {
				stepStatus = "failed"
			}
		}
		closeVisit := &closestep.ClosestepInput{NewStatus: stepStatus, ScopeHex: scope, RunHex: run, VisitHex: visit, StepVersion: r.StepVersion}
		if err := closestep.NewClosestepHandlerQueueStatement(data, closeVisit, &closestep.ClosestepOutput{}); err != nil {
			return err
		}
		resume := &resumerun.ResumerunInput{NewStatus: runStatus, ScopeHex: scope, RunHex: run, RunVersion: r.StateVersion, BusinessHex: hexText(business)}
		if err := resumerun.NewResumerunHandlerQueueStatement(data, resume, &resumerun.ResumerunOutput{}); err != nil {
			return err
		}
		if agent != nil {
			if err := s.recordAgent(ctx, data, v, agent); err != nil {
				return err
			}
		}
		if err := data.Flush(ctx, ""); err != nil {
			return err
		}
		got, err := s.db.entry(transactionContext(ctx, data), l)
		if err != nil {
			return err
		}
		if got.RunStatus != runStatus || got.StepStatus != stepStatus || got.StateVersion != r.StateVersion+1 || got.StepVersion != r.StepVersion+1 {
			return ErrLeaseLost
		}
		source := transitionSource{scopeHex: scope, runHex: run, visitHex: visit, actorHex: hex.EncodeToString(r.OwnerSubject), owner: r.StartedBy, runPolicy: r.RunPolicy, stepPolicy: *r.PolicyRef, version: r.StateVersion, node: string(r.NodeId), previousState: string(r.BusinessState)}
		if transition == nil {
			eventKind := "agent_failed"
			if l.Kind == "message" {
				eventKind = "message_visit_limit"
			}
			event := &enterevent.EntereventInput{ScopeHex: scope, RunHex: run, VisitHex: visit, Sequence: r.StateVersion + 1, EventKind: eventKind, ActorHex: source.actorHex, Policy: source.stepPolicy}
			return enterevent.NewEntereventHandlerQueueStatement(data, event, &enterevent.EntereventOutput{})
		}
		return source.queueSuccessor(data, transition.outcome, transition.edge, transition.next, transition.pin)
	})
}

func (s *Service) confirmEffect(ctx context.Context, data *dml.Data, v *effectVisit, status, receipt string) error {
	if err := data.Flush(ctx, ""); err != nil {
		return err
	}
	got, err := s.db.entry(transactionContext(ctx, data), v.lease)
	if err != nil {
		return err
	}
	receiptMatches := got.ReceiptRef == nil
	if receipt != "" {
		receiptMatches = got.ReceiptRef != nil && *got.ReceiptRef == receipt
	}
	if got.Status == nil || *got.Status != status || !receiptMatches || got.ClaimVersion != v.lease.Version || got.StateVersion != v.row.StateVersion || got.StepVersion != v.row.StepVersion || got.RunStatus != "waiting" || got.StepStatus != "waiting" {
		return ErrLeaseLost
	}
	return nil
}
