package workflow

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/run"
	"github.com/viant/fluxor/internal/workflow/scope"
	"github.com/viant/fluxor/internal/workflow/start"
	"github.com/viant/fluxor/schema"
)

func TestStartTransaction(t *testing.T) {
	for _, tc := range []struct {
		name              string
		duplicateDispatch bool
		want              []int
	}{
		{"runnable after reopen", false, []int{1, 1, 1, 1}},
		{"duplicate dispatch rolls back admission", true, []int{0, 0, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dsn := filepath.Join(t.TempDir(), "workflow.db") + "?_foreign_keys=on"
			db, err := sql.Open("sqlite3", dsn)
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			scopeID := key.Binary(bytes.Repeat([]byte{0, 255}, 16))
			s := &scope.Scope{}
			s.SetScopeId(scopeID)
			s.SetIssuerId([]byte("issuer"))
			s.SetTenantId([]byte("tenant"))
			s.SetAccountId([]byte("account"))
			s.SetWorkspaceId([]byte("workspace"))
			si := &scope.ScopeInput{}
			si.SetScope([]*scope.Scope{s})
			_, err = store.invoke(ctx, "POST", "scope", si)
			require.NoError(t, err)
			revision := &Revision{Provider: "studio", URI: "workflow://example/review", Revision: "1", SnapshotRef: "versions/1", PolicyRef: "owner"}
			record := admissionRow(scopeID, "run", "alice", "request", digest("request"), revision, "prepare", []byte("{}"), time.Now().UTC())
			if tc.duplicateDispatch {
				visit := record.Visits[0]
				replica := *visit.Work[0]
				replica.SetDispatchId("another")
				visit.SetWork(append(visit.Work, &replica))
			}
			input := &start.StartInput{}
			input.SetStart([]*start.Run{record})
			_, err = store.invoke(ctx, "POST", "start", input)
			if tc.duplicateDispatch {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, store.Close(ctx))
			require.NoError(t, db.Close())
			db, err = sql.Open("sqlite3", dsn)
			require.NoError(t, err)
			defer db.Close()
			var counts []int
			for _, table := range []string{"workflow_run", "workflow_step_run", "workflow_event", "workflow_dispatch"} {
				var count int
				require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count))
				counts = append(counts, count)
			}
			assert.EqualValues(t, tc.want, counts)
			store, err = NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			query := &run.RunInput{}
			query.SetScopeID([]byte(scopeID))
			query.SetRunID([]byte("run"))
			value, err := store.invoke(ctx, "GET", "run", query)
			require.NoError(t, err)
			assert.EqualValues(t, tc.want[0], len(value.(*run.RunOutput).Runs))
		})
	}
}
