package workflow

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/start"
	"github.com/viant/fluxor/schema"
)

func TestEnterPinnedVisit(t *testing.T) {
	const review = `{"schemaVersion":1,"start":"review","tasks":{"review":{"kind":"human","outcomes":["approve"]},"done":{"kind":"terminal"}},"steps":{"review":{"task":"review","performer":{"kind":"role","ref":"operators"},"transitions":{"approve":{"to":"done"}}},"done":{"task":"done"}}}`
	const terminal = `{"schemaVersion":1,"start":"done","tasks":{"done":{"kind":"terminal"}},"steps":{"done":{"task":"done"}}}`
	for _, test := range []struct {
		name, document, status string
		tasks                  int
	}{{"human", review, "waiting", 1}, {"terminal", terminal, "completed", 0}, {"rollback", review, "waiting", 1}} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "worker.db")+"?_foreign_keys=on&_busy_timeout=5000&_journal_mode=WAL")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.Exec(schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			scopeID, err := store.EnsureScope(ctx, Scope{"issuer", "tenant", "account", "workspace"})
			require.NoError(t, err)
			checkpoint, err := json.Marshal(runCheckpoint{Definition: []byte(test.document)})
			require.NoError(t, err)
			graph, err := DecodeDefinition([]byte(test.document))
			require.NoError(t, err)
			rev := &Revision{Provider: "studio", URI: "workflow://example", Revision: "1", Fingerprint: sha256.Sum256([]byte(test.document)), PolicyRef: "reviewers", SnapshotRef: "example/1"}
			row := admissionRow(key.Binary(scopeID[:]), "run", "alice", "start", digest("start"), rev, graph.Start, checkpoint, time.Now().UTC().Add(-time.Second))
			in := &start.StartInput{}
			in.SetStart([]*start.Run{row})
			_, err = store.invoke(ctx, "POST", "start", in)
			require.NoError(t, err)
			lease, err := store.ClaimNext(ctx, time.Minute)
			require.NoError(t, err)
			require.NotNil(t, lease)
			stale := *lease
			stale.Token = "superseded"
			require.ErrorIs(t, store.Enter(ctx, &stale), ErrLeaseLost)
			if test.name == "rollback" {
				_, err = db.Exec("CREATE TRIGGER fault BEFORE INSERT ON workflow_event BEGIN SELECT RAISE(ABORT,'simulated event failure'); END")
				require.NoError(t, err)
				require.ErrorContains(t, store.Enter(ctx, lease), "simulated event failure")
				var state, dispatch string
				var count int
				require.NoError(t, db.QueryRow("SELECT r.status,d.status,(SELECT COUNT(*) FROM workflow_task) FROM workflow_run r JOIN workflow_dispatch d ON d.run_id=r.run_id").Scan(&state, &dispatch, &count))
				require.Equal(t, "running", state)
				require.Equal(t, "leased", dispatch)
				require.Zero(t, count)
				_, err = db.Exec("DROP TRIGGER fault")
				require.NoError(t, err)
			}
			require.NoError(t, store.Enter(ctx, lease))
			require.ErrorIs(t, store.Enter(ctx, lease), ErrLeaseLost)
			var status, visit, dispatch string
			var tasks, events, version int
			require.NoError(t, db.QueryRow("SELECT r.status,s.status,d.status,r.state_version,(SELECT COUNT(*) FROM workflow_task),(SELECT COUNT(*) FROM workflow_event) FROM workflow_run r JOIN workflow_step_run s ON s.run_id=r.run_id JOIN workflow_dispatch d ON d.visit_id=s.visit_id").Scan(&status, &visit, &dispatch, &version, &tasks, &events))
			require.Equal(t, test.status, status)
			require.Equal(t, test.status, visit)
			require.Equal(t, "delivered", dispatch)
			require.Equal(t, 2, version)
			require.Equal(t, 2, events)
			require.Equal(t, test.tasks, tasks)
		})
	}
}
