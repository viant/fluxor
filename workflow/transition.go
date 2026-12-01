package workflow

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/enqueue"
	"github.com/viant/fluxor/internal/workflow/nextvisit"
	"github.com/viant/fluxor/internal/workflow/transitionevent"
	"github.com/viant/fluxor/internal/workflow/visitcount"
)

func (d *Database) nextVisitNumber(ctx context.Context, scope, runID []byte, graph *Definition, edge Transition) (int, error) {
	count := &visitcount.VisitcountInput{}
	count.SetScopeID(scope)
	count.SetRunID(runID)
	count.SetNodeID([]byte(edge.To))
	out, err := d.invoke(ctx, "GET", "visitcount", count)
	if err != nil {
		return 0, err
	}
	rows := out.(*visitcount.VisitcountOutput).Counts
	if len(rows) != 1 {
		return 0, errors.New("missing workflow visit count")
	}
	next := rows[0].Previous + 1
	if limit := graph.Steps[edge.To].MaxVisits; limit > 0 && next > limit {
		return 0, fmt.Errorf("%w: visit limit for %s", ErrDecisionInput, edge.To)
	}
	return next, nil
}

type transitionSource struct {
	scopeHex, runHex, visitHex, actorHex       string
	owner                                      []byte
	runPolicy, stepPolicy, node, previousState string
	version                                    int
}

// queueSuccessor adds the new visit, continuation and transition event to its parent's transaction.
func (source transitionSource) queueSuccessor(data *dml.Data, outcome string, edge Transition, next int, pin ExecutorPin) error {
	scopeHex, runHex, visitHex := source.scopeHex, source.runHex, source.visitHex
	successor := uuid.NewString()
	nextVisit := &nextvisit.NextvisitInput{
		Agent: pin.AgentURI, AgentRevisionHex: hexText(pin.AgentRevision),
		Playbook: pin.PlaybookURI, PlaybookRevisionHex: hexText(pin.PlaybookRevision), PlaybookHash: pin.PlaybookHash,
		ScopeHex: scopeHex, RunHex: runHex, VisitHex: hexText(successor), NodeHex: hexText(edge.To), VisitNo: next, OwnerHex: hex.EncodeToString(source.owner), Policy: source.runPolicy,
	}
	if err := nextvisit.NewNextvisitHandlerQueueStatement(data, nextVisit, &nextvisit.NextvisitOutput{}); err != nil {
		return err
	}
	dispatch := &enqueue.EnqueueInput{ScopeHex: scopeHex, RunHex: runHex, DispatchHex: hexText(uuid.NewString()), VisitHex: hexText(successor)}
	if err := enqueue.NewEnqueueHandlerQueueStatement(data, dispatch, &enqueue.EnqueueOutput{}); err != nil {
		return err
	}
	state := source.previousState
	if edge.BusinessState != "" {
		state = edge.BusinessState
	}
	payload, err := json.Marshal(map[string]string{"outcome": outcome, "from": source.node, "to": edge.To, "nextVisitId": successor, "previousBusinessState": source.previousState, "businessState": state})
	if err != nil {
		return err
	}
	event := &transitionevent.TransitioneventInput{ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, Sequence: source.version + 1, ActorHex: source.actorHex, Policy: source.stepPolicy, EventHex: hex.EncodeToString(payload)}
	return transitionevent.NewTransitioneventHandlerQueueStatement(data, event, &transitionevent.TransitioneventOutput{})
}
