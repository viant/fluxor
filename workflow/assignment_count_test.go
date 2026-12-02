package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type countTestHost struct {
	decisionTestHost
	authorize func(TaskAccess) (bool, error)
}

func (h *countTestHost) AuthorizeTask(_ context.Context, _ Principal, access TaskAccess) (bool, error) {
	return h.authorize(access)
}

func TestCountAssignmentsAcrossReaderBatches(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "inbox.db")+"?_foreign_keys=on")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(ctx, schema.Workflow)
	require.NoError(t, err)
	store, err := NewDatabase(ctx, db)
	require.NoError(t, err)
	defer store.Close(ctx)
	host := &countTestHost{decisionTestHost: decisionTestHost{document: []byte(decisionTestGraph)}}
	host.authorize = func(TaskAccess) (bool, error) { return true, nil }
	service, err := NewService(store, host)
	require.NoError(t, err)
	principal := Principal{Subject: "reviewer", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
	const total = 103
	for i := 0; i < total; i++ {
		_, err := service.Start(ctx, principal, StartRequest{URI: "workflow://review", Key: fmt.Sprint(i)})
		require.NoError(t, err)
		worked, err := service.WorkNext(ctx, time.Minute)
		require.NoError(t, err)
		require.True(t, worked)
	}

	unavailable := errors.New("task authority unavailable")
	for _, tc := range []struct {
		name      string
		lastError error
		want      *AssignmentCount
	}{
		{name: "hidden rows spanning two batches", want: &AssignmentCount{Count: 51}},
		{name: "authority failure in final batch", lastError: unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[string]bool{}
			host.authorize = func(access TaskAccess) (bool, error) {
				require.NotContains(t, seen, access.VisitID)
				seen[access.VisitID] = true
				if len(seen) == total && tc.lastError != nil {
					return false, tc.lastError
				}
				return len(seen)%2 == 0, nil
			}
			count, err := service.CountAssignments(ctx, principal, "")
			assert.ErrorIs(t, err, tc.lastError)
			assert.EqualValues(t, tc.want, count)
			assert.Len(t, seen, total)
		})
	}
}
