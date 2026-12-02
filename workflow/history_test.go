package workflow

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type historyTestHost struct {
	decisionTestHost
	grant StepHistoryGrant
	seen  StepHistoryAccess
}

func (h *historyTestHost) AuthorizeStepHistory(_ context.Context, _ Principal, access StepHistoryAccess) (StepHistoryGrant, error) {
	h.seen = access
	return h.grant, nil
}

func TestVisitHistoryAppliesCurrentPolicy(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "history.db")+"?_foreign_keys=on")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(ctx, schema.Workflow)
	require.NoError(t, err)
	store, err := NewDatabase(ctx, db)
	require.NoError(t, err)
	defer store.Close(ctx)
	host := &historyTestHost{decisionTestHost: decisionTestHost{document: []byte(decisionTestGraph)}}
	service, err := NewService(store, host)
	require.NoError(t, err)
	p := Principal{Subject: "reviewer", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
	run, err := service.Start(ctx, p, StartRequest{URI: "workflow://history/review", Key: "start"})
	require.NoError(t, err)
	require.Nil(t, run.CurrentVisit)
	host.grant = StepHistoryGrant{Visible: true}
	ready, err := service.Get(ctx, p, run.ID)
	require.NoError(t, err)
	require.NotNil(t, ready.CurrentVisit)
	expected := CurrentVisit{VisitID: ready.CurrentVisit.VisitID, Step: "review", Visit: 1, Status: "ready", StepVersion: 1}
	assert.NotEmpty(t, expected.VisitID)
	assert.EqualValues(t, expected, *ready.CurrentVisit)
	worked, err := service.WorkNext(ctx, time.Minute)
	require.NoError(t, err)
	require.True(t, worked)
	page, err := service.ListAssignments(ctx, p, AssignmentRequest{})
	require.NoError(t, err)
	require.Len(t, page.Tasks, 1)
	task := page.Tasks[0]
	waiting, err := service.Get(ctx, p, run.ID)
	require.NoError(t, err)
	expected.Status, expected.StepVersion = "waiting", task.StepVersion
	assert.EqualValues(t, task.VisitID, expected.VisitID)
	require.EqualValues(t, &expected, waiting.CurrentVisit)
	host.grant = StepHistoryGrant{}
	hidden, err := service.Get(ctx, p, run.ID)
	require.NoError(t, err)
	assert.Nil(t, hidden.CurrentVisit)
	host.grant = StepHistoryGrant{Visible: true}
	_, err = service.Respond(ctx, p, DecisionRequest{TaskID: task.ID, Key: "once", ReviewHash: task.ReviewHash, ExpectedStepVersion: task.StepVersion, Outcome: "accept", Note: "reviewed"})
	require.NoError(t, err)
	req := StepRunRequest{RunID: run.ID, VisitID: task.VisitID}
	for _, tc := range []struct {
		name          string
		grant         StepHistoryGrant
		outcome, note string
	}{
		{"decision and note", StepHistoryGrant{Visible: true, ReadOutcome: true, ReadNote: true}, "accept", "reviewed"},
		{"outcome only", StepHistoryGrant{Visible: true, ReadOutcome: true}, "accept", ""},
		{"note only", StepHistoryGrant{Visible: true, ReadNote: true}, "", "reviewed"},
		{"status only", StepHistoryGrant{Visible: true}, "", ""},
		{"visit access revoked", StepHistoryGrant{ReadOutcome: true, ReadNote: true}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host.grant = tc.grant
			visit, err := service.GetStepRun(ctx, p, req)
			if !tc.grant.Visible {
				require.ErrorIs(t, err, ErrRunNotFound)
				require.Nil(t, visit)
			} else {
				require.NoError(t, err)
				assert.EqualValues(t, []string{"completed", tc.outcome, tc.note}, []string{visit.Status, visit.Outcome, visit.Note})
			}
			assert.EqualValues(t, StepHistoryAccess{RunID: run.ID, VisitID: task.VisitID, RunPolicy: "review", StepPolicy: "review", Owner: "reviewer", DecisionPolicy: "review", DecisionActor: "reviewer"}, host.seen)
			detail, err := service.GetAssignment(ctx, p, task.ID)
			require.NoError(t, err)
			assert.EqualValues(t, tc.outcome, detail.Outcome)
		})
	}
	host.grant = StepHistoryGrant{Visible: true}
	next, err := service.Get(ctx, p, run.ID)
	require.NoError(t, err)
	require.NotNil(t, next.CurrentVisit)
	require.EqualValues(t, "accepted", next.CurrentVisit.Step)
	require.NotEqual(t, task.VisitID, next.CurrentVisit.VisitID)
	_, err = service.WorkNext(ctx, time.Minute)
	require.NoError(t, err)
	terminal, err := service.Get(ctx, p, run.ID)
	require.NoError(t, err)
	assert.EqualValues(t, "completed", terminal.Status)
	assert.Nil(t, terminal.CurrentVisit)
}
