package workflow

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/lease"
	"github.com/viant/fluxor/internal/workflow/ready"
	"github.com/viant/fluxor/internal/workflow/start"
	"github.com/viant/fluxor/schema"
)

func TestDispatchLease(t *testing.T) {
	for _, tc := range []struct {
		name, status     string
		version          int
		available, until time.Duration
		wantWinner       bool
	}{
		{"two workers claim ready visit", "ready", 0, -time.Hour, 0, true},
		{"two workers take over expired lease", "leased", 1, -time.Hour, -time.Minute, true},
		{"unexpired lease", "leased", 3, -time.Hour, time.Hour, false},
		{"future timer", "ready", 0, time.Hour, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dsn := filepath.Join(t.TempDir(), "workflow.db") + "?_foreign_keys=on&_busy_timeout=5000&_journal_mode=WAL"
			workers := make([]*Database, 2)
			var fixture *sql.DB
			for i := range workers {
				db, err := sql.Open("sqlite3", dsn)
				require.NoError(t, err)
				defer db.Close()
				if i == 0 {
					fixture = db
					_, err = db.ExecContext(ctx, schema.Workflow)
					require.NoError(t, err)
				}
				workers[i], err = NewDatabase(ctx, db)
				require.NoError(t, err)
				defer workers[i].Close(ctx)
			}
			id, err := workers[0].EnsureScope(ctx, Scope{Issuer: "issuer", Tenant: "tenant", Account: "account", Workspace: "workspace"})
			require.NoError(t, err)
			rev := &Revision{Provider: "test", URI: "workflow://review", Revision: "1", PolicyRef: "owner", SnapshotRef: "versions/1"}
			now := time.Now().UTC().Truncate(time.Second)
			row := admissionRow(key.Binary(id[:]), "run", "alice", "start", digest("start"), rev, "review", []byte("{}"), now)
			work := row.Visits[0].Work[0]
			available := now.Add(tc.available)
			work.SetStatus(&tc.status)
			oldToken := "previous-worker"
			in := &start.StartInput{}
			in.SetStart([]*start.Run{row})
			_, err = workers[0].invoke(ctx, "POST", "start", in)
			require.NoError(t, err)
			_, err = fixture.ExecContext(ctx, "UPDATE workflow_dispatch SET available_at=?", available.Format(time.DateTime))
			require.NoError(t, err)
			if tc.status == "leased" {
				_, err = fixture.ExecContext(ctx, "UPDATE workflow_dispatch SET claim_version=?, lease_until=?, lease_token=?", tc.version, now.Add(tc.until).Format(time.DateTime), oldToken)
				require.NoError(t, err)
			}
			// Both workers observe the same ready version before either may write.
			var snapshots []*ready.Work
			for _, w := range workers {
				out, err := w.invoke(ctx, "GET", "ready", &ready.ReadyInput{})
				require.NoError(t, err)
				snapshots = append(snapshots, out.(*ready.ReadyOutput).Work...)
			}
			if !tc.wantWinner {
				assert.Empty(t, snapshots)
				return
			}
			require.Len(t, snapshots, 2)
			var wg sync.WaitGroup
			var leases [2]*DispatchLease
			var failures [2]error
			for i, w := range workers {
				wg.Go(func() {
					leases[i], failures[i] = w.claim(ctx, snapshots[i].ScopeId, snapshots[i].DispatchId, snapshots[i].ClaimVersion, snapshots[i].DatabaseTime, time.Minute)
				})
			}
			wg.Wait()
			var won []*DispatchLease
			for i, result := range leases {
				require.NoError(t, failures[i])
				if result != nil {
					won = append(won, result)
				}
			}
			require.Len(t, won, 1)
			var persisted struct {
				Status, Token string
				Version       int
			}
			err = fixture.QueryRowContext(ctx, "SELECT status,lease_token,claim_version FROM workflow_dispatch").Scan(&persisted.Status, &persisted.Token, &persisted.Version)
			require.NoError(t, err)
			assert.EqualValues(t, struct {
				Status, Token string
				Version       int
			}{"leased", won[0].Token, tc.version + 1}, persisted)
			// An old worker cannot demonstrate ownership with its superseded token.
			probe := &lease.LeaseInput{}
			probe.SetScopeID(id[:])
			probe.SetDispatchID([]byte(work.DispatchId))
			probe.SetVersion(tc.version + 1)
			probe.SetLeaseToken(oldToken)
			out, err := workers[0].invoke(ctx, "GET", "lease", probe)
			require.NoError(t, err)
			assert.Empty(t, out.(*lease.LeaseOutput).Leases)
			next, err := workers[0].ClaimNext(ctx, time.Minute)
			require.NoError(t, err)
			assert.Nil(t, next)
		})
	}
}
