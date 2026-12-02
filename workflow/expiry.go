package workflow

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/closestep"
	"github.com/viant/fluxor/internal/workflow/duetask"
	"github.com/viant/fluxor/internal/workflow/enterevent"
	"github.com/viant/fluxor/internal/workflow/expiretask"
	"github.com/viant/fluxor/internal/workflow/resumerun"
)

var errExpirySuperseded = errors.New("review timeout superseded")

func (d *Database) expireNext(ctx context.Context) (bool, error) {
	out, err := d.invoke(ctx, "GET", "duetask", &duetask.DuetaskInput{})
	if err != nil {
		return false, err
	}
	work := out.(*duetask.DuetaskOutput).Work
	if len(work) == 0 {
		return false, nil
	}
	err = d.write(ctx, func(data *dml.Data) error { return d.expireReview(ctx, data, work[0]) })
	if errors.Is(err, errExpirySuperseded) {
		return false, nil
	}
	return err == nil, err
}

func (d *Database) expireReview(ctx context.Context, data *dml.Data, due *duetask.Work) error {
	scope := hex.EncodeToString(due.ScopeId)
	task := &expiretask.ExpiretaskInput{ScopeHex: scope, TaskHex: hex.EncodeToString(due.TaskId), StepVersion: due.ExpectedStepVersion}
	if err := expiretask.NewExpiretaskHandlerQueueStatement(data, task, &expiretask.ExpiretaskOutput{}); err != nil {
		return err
	}
	if err := data.Flush(ctx, ""); err != nil {
		return err
	}
	tx := transactionContext(ctx, data)
	row, err := d.review(tx, due.ScopeId, string(due.TaskId))
	if err != nil {
		return err
	}
	if row.StoredTaskStatus != "expired" || row.StepStatus != "waiting" || row.RunStatus != "waiting" || row.StepVersion != due.ExpectedStepVersion {
		return errExpirySuperseded
	}
	run, visit := hex.EncodeToString(row.RunId), hex.EncodeToString(row.VisitId)
	step := &closestep.ClosestepInput{ScopeHex: scope, RunHex: run, VisitHex: visit, StepVersion: row.StepVersion, NewStatus: "expired"}
	if err = closestep.NewClosestepHandlerQueueStatement(data, step, &closestep.ClosestepOutput{}); err != nil {
		return err
	}
	closeRun := &resumerun.ResumerunInput{ScopeHex: scope, RunHex: run, RunVersion: row.StateVersion, NewStatus: "failed"}
	if err = resumerun.NewResumerunHandlerQueueStatement(data, closeRun, &resumerun.ResumerunOutput{}); err != nil {
		return err
	}
	if err = data.Flush(ctx, ""); err != nil {
		return err
	}
	final, err := d.review(tx, due.ScopeId, string(due.TaskId))
	if err != nil {
		return err
	}
	if final.StepStatus != "expired" || final.RunStatus != "failed" || final.StepVersion != row.StepVersion+1 || final.StateVersion != row.StateVersion+1 {
		return errExpirySuperseded
	}
	event := &enterevent.EntereventInput{ScopeHex: scope, RunHex: run, VisitHex: visit, Sequence: final.StateVersion, EventKind: "task_expired", ActorHex: hexText("fluxor:timer"), Policy: row.StepPolicy}
	return enterevent.NewEntereventHandlerQueueStatement(data, event, &enterevent.EntereventOutput{})
}
