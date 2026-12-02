package workflow

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

func TestReviewDeadlineDefinition(t *testing.T) {
	for _, tc := range []struct {
		name, node, seconds string
		valid               bool
	}{
		{"whole seconds on a review", "review", "90", true},
		{"zero permits an indefinite wait", "review", "0", true},
		{"negative deadline", "review", "-1", false},
		{"fractional deadline", "review", "1.5", false},
		{"terminal cannot wait for a reviewer", "accepted", "1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			from := `"` + tc.node + `":{"task":`
			graph := strings.Replace(decisionTestGraph, from, `"`+tc.node+`":{"timeoutSeconds":`+tc.seconds+`,"task":`, 1)
			_, err := DecodeDefinition([]byte(graph))
			assert.EqualValues(t, tc.valid, err == nil)
		})
	}
}

func TestReviewExpiryTransaction(t *testing.T) {
	type state struct {
		Task, Visit, Run           string
		Version, Events, Decisions int
	}
	pending := state{"pending", "waiting", "waiting", 2, 0, 0}
	expired := state{"expired", "expired", "failed", 3, 1, 0}
	for _, tc := range []struct {
		name                  string
		deadline, rejectEvent bool
		workers               int
		want                  state
		advanced              int
	}{
		{"no deadline", false, false, 1, pending, 0},
		{"two workers settle once", true, false, 2, expired, 1},
		{"audit failure rolls back", true, true, 1, pending, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "review.db")+"?_foreign_keys=on&_busy_timeout=10000&_journal_mode=WAL")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.ExecContext(ctx, schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			service, err := NewService(store, decisionTestHost{document: []byte(decisionTestGraph)})
			require.NoError(t, err)
			p := Principal{Subject: "reviewer", Scope: Scope{"authority", "tenant", "account", "workspace"}}
			_, err = service.Start(ctx, p, StartRequest{URI: "workflow://review", Key: "start"})
			require.NoError(t, err)
			worked, err := service.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.True(t, worked)
			if tc.deadline {
				_, err = db.ExecContext(ctx, "UPDATE workflow_task SET expires_at=CURRENT_TIMESTAMP")
				require.NoError(t, err)
			}
			if tc.rejectEvent {
				_, err = db.ExecContext(ctx, "CREATE TRIGGER reject_timeout BEFORE INSERT ON workflow_event WHEN NEW.event_kind='task_expired' BEGIN SELECT RAISE(ABORT,'audit unavailable'); END")
				require.NoError(t, err)
			}
			type result struct {
				advanced bool
				err      error
			}
			results := make([]result, tc.workers)
			start := make(chan struct{})
			var group sync.WaitGroup
			for i := range results {
				group.Add(1)
				go func() {
					defer group.Done()
					<-start
					results[i].advanced, results[i].err = service.WorkNext(ctx, time.Minute)
				}()
			}
			close(start)
			group.Wait()
			count := 0
			for _, r := range results {
				if tc.rejectEvent {
					require.ErrorContains(t, r.err, "audit unavailable")
				} else {
					require.NoError(t, r.err)
				}
				if r.advanced {
					count++
				}
			}
			assert.EqualValues(t, tc.advanced, count)
			check := func(ctx context.Context) state {
				t.Helper()
				var got state
				err := db.QueryRowContext(ctx, `SELECT t.status,s.status,r.status,r.state_version,
                    (SELECT COUNT(*) FROM workflow_event WHERE event_kind='task_expired'),
                    (SELECT COUNT(*) FROM workflow_decision)
                    FROM workflow_task t JOIN workflow_step_run s ON s.scope_id=t.scope_id AND s.run_id=t.run_id AND s.visit_id=t.visit_id
                    JOIN workflow_run r ON r.scope_id=t.scope_id AND r.run_id=t.run_id`).Scan(&got.Task, &got.Visit, &got.Run, &got.Version, &got.Events, &got.Decisions)
				require.NoError(t, err)
				return got
			}
			assert.EqualValues(t, tc.want, check(ctx))
			if tc.rejectEvent {
				_, err = db.ExecContext(ctx, "DROP TRIGGER reject_timeout")
				require.NoError(t, err)
				worked, err = service.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				require.True(t, worked)
				assert.EqualValues(t, expired, check(ctx))
			}
		})
	}
}
