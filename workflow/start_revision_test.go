package workflow

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

// Another host commits the original request while this host resolves the new release.
type releaseCutoverHost struct {
	decisionTestHost
	commitOriginal func()
	admitError     error
	readError      error
}

func (h releaseCutoverHost) Admit(ctx context.Context, p Principal, req StartRequest) (*Revision, error) {
	h.commitOriginal()
	if h.admitError != nil {
		return nil, h.admitError
	}
	rev, err := h.decisionTestHost.Admit(ctx, p, req)
	if err == nil {
		rev.Revision, rev.SnapshotRef = "2", "review/2"
	}
	return rev, err
}

func (h releaseCutoverHost) AuthorizeRead(context.Context, Principal, string, string) (RunAccess, error) {
	return RunAccess{}, h.readError
}

func TestConcurrentStartAcrossRelease(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		inputs                           map[string]any
		admitError, readError, wantError error
	}{
		{name: "identical retry returns committed revision"},
		{name: "host reports stale revision after another host commits", admitError: ErrRevisionConflict},
		{name: "different input conflicts with committed key", inputs: map[string]any{"draft": "changed"}, wantError: ErrStartConflict},
		{name: "revoked access hides committed run", readError: ErrRunDenied, wantError: ErrRunDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "revision.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer db.Close()
			_, err = db.ExecContext(ctx, schema.Workflow)
			require.NoError(t, err)
			store, err := NewDatabase(ctx, db)
			require.NoError(t, err)
			defer store.Close(ctx)
			firstHost := decisionTestHost{document: []byte(decisionTestGraph)}
			first, err := NewService(store, firstHost)
			require.NoError(t, err)
			actor := Principal{Subject: "author", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			original := StartRequest{URI: "workflow://review", Key: "same-key", ExpectedRevision: "1"}
			var committed *Summary
			newHost := releaseCutoverHost{
				decisionTestHost: firstHost, admitError: tc.admitError, readError: tc.readError,
				commitOriginal: func() {
					var startErr error
					committed, startErr = first.Start(ctx, actor, original)
					require.NoError(t, startErr)
				},
			}
			second, err := NewService(store, newHost)
			require.NoError(t, err)
			request := original
			request.Inputs = tc.inputs
			result, err := second.Start(ctx, actor, request)
			require.NotNil(t, committed)
			if tc.wantError != nil {
				require.ErrorIs(t, err, tc.wantError)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				assert.EqualValues(t, committed, result)
			}
			var runs, events, dispatches int
			err = db.QueryRowContext(ctx, "SELECT COUNT(*), (SELECT COUNT(*) FROM workflow_event), (SELECT COUNT(*) FROM workflow_dispatch) FROM workflow_run").Scan(&runs, &events, &dispatches)
			require.NoError(t, err)
			assert.EqualValues(t, []int{1, 1, 1}, []int{runs, events, dispatches})
		})
	}
}
