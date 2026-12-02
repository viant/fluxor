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

type cancelTestHost struct{ *executionTestHost }

func (cancelTestHost) AuthorizeCancellation(_ context.Context, p Principal, _, _ string, owner string) (bool, error) {
	return p.Subject == owner, nil
}

func TestCancelAgentRun(t *testing.T) {
	for _, tc := range []struct {
		name              string
		workers           int
		loseResponse      bool
		dispatch, attempt string
		uncertain         int
	}{
		{"before entry", 0, false, "cancelled", "", 0},
		{"before delivery", 1, false, "cancelled", "cancelled", 0},
		{"lost admission reply", 2, true, "reconcile", "reconcile", 1},
		{"poll scheduled", 2, false, "reconcile", "reconcile", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "cancel.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.ExecContext(ctx, schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			host := cancelTestHost{testExecutionHost()}
			host.loseResponse = tc.loseResponse
			service, err := NewService(store, host)
			require.NoError(t, err)
			actor := Principal{Subject: "alice", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			run, err := service.Start(ctx, actor, StartRequest{URI: "workflow://example/review", Key: "start", Inputs: map[string]any{"title": "brief"}})
			require.NoError(t, err)
			for i := 0; i < tc.workers; i++ {
				worked, workErr := service.WorkNext(ctx, time.Minute)
				if tc.loseResponse && i == 1 {
					require.ErrorContains(t, workErr, "response dropped")
				} else {
					require.NoError(t, workErr)
					require.True(t, worked)
				}
			}
			current, err := service.Get(ctx, actor, run.ID)
			require.NoError(t, err)
			req := CancelRequest{RunID: run.ID, ExpectedVersion: current.Version}
			// An interrupted audit write rolls back each preceding state change.
			_, err = db.ExecContext(ctx, "CREATE TRIGGER interrupt_cancel BEFORE INSERT ON workflow_event WHEN NEW.event_kind='cancelled' BEGIN SELECT RAISE(ABORT,'cancel interrupted'); END")
			require.NoError(t, err)
			_, err = service.Cancel(ctx, actor, req)
			require.ErrorContains(t, err, "cancel interrupted")
			after, err := service.Get(ctx, actor, run.ID)
			require.NoError(t, err)
			assert.EqualValues(t, current, after)
			_, err = db.ExecContext(ctx, "DROP TRIGGER interrupt_cancel")
			require.NoError(t, err)
			receipt, err := service.Cancel(ctx, actor, req)
			require.NoError(t, err)
			assert.EqualValues(t, []any{run.ID, "cancelled", current.Version + 1, tc.uncertain}, []any{receipt.RunID, receipt.Status, receipt.Version, len(receipt.Reconcile)})
			if tc.uncertain != 0 {
				assert.EqualValues(t, UnresolvedDispatch{Kind: "agent", DispatchID: host.observed.DispatchID}, receipt.Reconcile[0])
			}
			replay, err := service.Cancel(ctx, actor, req)
			require.NoError(t, err)
			assert.EqualValues(t, receipt, replay)
			worked, err := service.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.False(t, worked)
			var status, attempt string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT status,COALESCE((SELECT status FROM workflow_attempt LIMIT 1),'') FROM workflow_dispatch WHERE status<>'delivered'").Scan(&status, &attempt))
			assert.EqualValues(t, []string{tc.dispatch, tc.attempt}, []string{status, attempt})
		})
	}
}

type cancelMessageHost struct{ *messageTestHost }

func (cancelMessageHost) AuthorizeCancellation(_ context.Context, p Principal, _, _ string, owner string) (bool, error) {
	return p.Subject == owner, nil
}

func TestCancelDuringMessageDelivery(t *testing.T) {
	for _, tc := range []struct {
		name         string
		duringLookup bool
		sends        int
	}{
		{"during receipt lookup", true, 0},
		{"during external send", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "message.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.ExecContext(ctx, schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			host := cancelMessageHost{&messageTestHost{decisionTestHost: decisionTestHost{document: []byte(messageTestGraph)}}}
			svc, err := NewService(store, host)
			require.NoError(t, err)
			actor := Principal{Subject: "alice", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			run, err := svc.Start(ctx, actor, StartRequest{URI: "workflow://example/notice", Key: "once"})
			require.NoError(t, err)
			worked, err := svc.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.True(t, worked)
			cancel := func() {
				receipt, err := svc.Cancel(ctx, actor, CancelRequest{RunID: run.ID, ExpectedVersion: 2})
				require.NoError(t, err)
				require.Len(t, receipt.Reconcile, 1)
				assert.EqualValues(t, "message", receipt.Reconcile[0].Kind)
			}
			if tc.duringLookup {
				host.afterLookup = cancel
			} else {
				host.beforeReturn = cancel
			}
			_, err = svc.WorkNext(ctx, time.Minute)
			require.ErrorIs(t, err, ErrLeaseLost)
			worked, err = svc.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.False(t, worked)
			var status string
			var visits, events int
			err = db.QueryRowContext(ctx, "SELECT status,(SELECT COUNT(*) FROM workflow_step_run),(SELECT COUNT(*) FROM workflow_event) FROM workflow_run").Scan(&status, &visits, &events)
			require.NoError(t, err)
			assert.EqualValues(t, []any{"cancelled", 1, 3, tc.sends}, []any{status, visits, events, host.sends})

		})
	}
}
