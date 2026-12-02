package workflow

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/viant/fluxor/internal/workflow/stephistory"
)

var ErrInvalidStepQuery = errors.New("valid workflow run and visit IDs required")

type StepRunRequest struct {
	RunID   string `json:"runId"`
	VisitID string `json:"visitId"`
}

// StepHistoryAccess identifies the persisted policy and owner for each part of the visit.
type StepHistoryAccess struct {
	RunID, VisitID, RunPolicy, StepPolicy, Owner string
	DecisionPolicy, DecisionActor                string
}

type StepHistoryGrant struct {
	Visible, ReadOutcome, ReadNote bool
}

// StepHistoryAuthority evaluates current access even for previously completed visits.
type StepHistoryAuthority interface {
	AuthorizeStepHistory(context.Context, Principal, StepHistoryAccess) (StepHistoryGrant, error)
}

type StepRun struct {
	RunID       string           `json:"runId"`
	VisitID     string           `json:"visitId"`
	Step        string           `json:"step"`
	Visit       int              `json:"visit"`
	Status      string           `json:"status"`
	StepVersion int              `json:"stepVersion"`
	CreatedAt   string           `json:"createdAt"`
	EndedAt     string           `json:"endedAt,omitempty"`
	Outcome     string           `json:"outcome,omitempty"`
	Note        string           `json:"note,omitempty"`
	References  []BoundReference `json:"references,omitempty"`
}

func (s *Service) GetStepRun(ctx context.Context, p Principal, req StepRunRequest) (*StepRun, error) {
	if !identifier(p.Subject, 255) || !identifier(req.RunID, 64) || !identifier(req.VisitID, 64) {
		return nil, ErrInvalidStepQuery
	}
	scope, err := p.Scope.id()
	if err != nil {
		return nil, err
	}
	authority, ok := s.host.(StepHistoryAuthority)
	if !ok {
		return nil, ErrRunNotFound
	}
	in := &stephistory.StephistoryInput{}
	in.SetScopeID(scope[:])
	in.SetRunID([]byte(req.RunID))
	in.SetVisitID([]byte(req.VisitID))
	out, err := s.db.invoke(ctx, "GET", "stephistory", in)
	if err != nil {
		return nil, err
	}
	rows := out.(*stephistory.StephistoryOutput).Visits
	if len(rows) != 1 {
		return nil, ErrRunNotFound
	}
	row := rows[0]
	runAccess, err := s.host.AuthorizeRead(ctx, p, req.RunID, row.RunPolicy)
	if err != nil {
		return nil, err
	}
	grant, err := authority.AuthorizeStepHistory(ctx, p, StepHistoryAccess{
		RunID: req.RunID, VisitID: req.VisitID, RunPolicy: row.RunPolicy, StepPolicy: row.StepPolicy, Owner: string(row.OwnerSubject),
		DecisionPolicy: row.DecisionPolicy, DecisionActor: string(row.DecisionActor),
	})
	if err != nil {
		return nil, err
	}
	if !grant.Visible {
		return nil, ErrRunNotFound
	}
	result := &StepRun{
		RunID: req.RunID, VisitID: req.VisitID, Visit: row.VisitNo, Step: string(row.NodeId),
		Status: row.Status, StepVersion: row.StepVersion, CreatedAt: row.Created, EndedAt: row.Ended,
	}
	if row.DecisionPolicy != "" && grant.ReadOutcome {
		result.Outcome = string(row.OutcomeKey)
	}
	if row.DecisionPolicy != "" && grant.ReadNote && len(row.ResponseBytes) > 0 {
		// The private receipt also contains request keys and original attachment inputs.
		var response struct {
			Note string `json:"note"`
		}
		if err = json.Unmarshal(row.ResponseBytes, &response); err != nil {
			return nil, err
		}
		result.Note = response.Note
	}
	result.References, err = s.references(ctx, p, scope[:], in.RunID, req.VisitID, runAccess, nil)
	if err != nil {
		return nil, err
	}
	return result, nil
}
