package workflow

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/viant/fluxor/schema"
)

type agentFileTestHost struct {
	pinnedTestHost
	denyPrivate, denyTargetFor string
	lookups, submissions       int
	afterLookup                func()
}

func (*agentFileTestHost) AdmitAttachment(_ context.Context, p Principal, _ *Revision, in AttachmentInput) (*AdmittedAttachment, error) {
	return &AdmittedAttachment{Target: in.Target, Revision: "1", Fingerprint: digest(in.Target), Owner: p.Subject, PolicyRef: "review"}, nil
}

func (h *agentFileTestHost) AuthorizeRead(_ context.Context, p Principal, _, _ string) (RunAccess, error) {
	return RunAccess{ReadPrivateAttachments: h.denyPrivate != p.Subject}, nil
}

func (h *agentFileTestHost) AuthorizeReference(_ context.Context, p Principal, a ReferenceAccess) (bool, error) {
	return p.Subject != h.denyTargetFor || a.Reference.Port != "evidence", nil
}

func (h *agentFileTestHost) AgentAttachmentSubject(_ context.Context, req AgentExecution) (string, error) {
	if req.Executor != h.pins["prepare"] {
		return "", ErrRunDenied
	}
	return "automation", nil
}

func (h *agentFileTestHost) LookupAgent(context.Context, AgentExecution) (*AgentResult, error) {
	h.lookups++
	if h.afterLookup != nil {
		h.afterLookup()
	}
	return nil, nil
}

func (h *agentFileTestHost) EnsureAgent(context.Context, AgentExecution) (*AgentResult, error) {
	h.submissions++
	return &AgentResult{Status: "completed", RunID: "remote-run", TurnID: "turn", Outcome: "ready"}, nil
}

func TestAgentRechecksPinnedFilesAfterQueue(t *testing.T) {
	document, err := os.ReadFile("../e2e/regression/cases/022_agent_file_inputs/definition.json")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, denyPrivate, denyTargetFor                        string
		replaceRevision, revokeDuringLookup, expireDuringLookup bool
		wantCalls                                               [2]int
	}{
		{name: "both readers authorized", wantCalls: [2]int{1, 1}},
		{name: "lease expires during lookup", expireDuringLookup: true, wantCalls: [2]int{1, 0}},
		{name: "agent loses private role during lookup", revokeDuringLookup: true, wantCalls: [2]int{1, 0}},
		{name: "initiator loses private role", denyPrivate: "author"},
		{name: "agent loses private role", denyPrivate: "automation"},
		{name: "initiator loses artifact access", denyTargetFor: "author"},
		{name: "agent loses artifact access", denyTargetFor: "automation"},
		{name: "artifact revision changes", replaceRevision: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "files.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer pool.Close()
			_, err = pool.Exec(schema.Workflow)
			require.NoError(t, err)
			db, err := NewDatabase(ctx, pool)
			require.NoError(t, err)
			defer db.Close(ctx)
			pin := ExecutorPin{AgentURI: "agent://fixture/reviewer", AgentRevision: "r1", PlaybookURI: "playbook://fixture/review", PlaybookRevision: "p1", PlaybookHash: strings.Repeat("ab", 32)}
			h := &agentFileTestHost{pinnedTestHost: pinnedTestHost{decisionTestHost: decisionTestHost{document: document}, pins: map[string]ExecutorPin{"prepare": pin}}}
			s, err := NewService(db, h)
			require.NoError(t, err)
			author := Principal{Subject: "author", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
			_, err = s.Start(ctx, author, StartRequest{URI: "workflow://agent-files", Key: "start", Attachments: []AttachmentInput{
				{Port: "source", Target: "file://one", Visibility: "public"},
				{Port: "evidence", Target: "file://two", Visibility: "private"},
			}})
			require.NoError(t, err)
			worked, err := s.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.True(t, worked)
			h.denyPrivate, h.denyTargetFor = tc.denyPrivate, tc.denyTargetFor
			if tc.expireDuringLookup {
				h.afterLookup = func() {
					_, err := pool.Exec("UPDATE workflow_dispatch SET lease_until=CURRENT_TIMESTAMP WHERE dispatch_kind='agent'")
					require.NoError(t, err)
				}
			}
			if tc.revokeDuringLookup {
				h.afterLookup = func() { h.denyPrivate = "automation" }
			}
			if tc.replaceRevision {
				res, err := pool.Exec("UPDATE workflow_value SET target_revision=? WHERE target_ref=?", []byte("2"), "file://two")
				require.NoError(t, err)
				count, err := res.RowsAffected()
				require.NoError(t, err)
				require.EqualValues(t, 1, count)
			}
			_, err = s.WorkNext(ctx, time.Minute)
			if tc.expireDuringLookup {
				require.ErrorIs(t, err, ErrLeaseLost)
			} else if tc.wantCalls[1] == 0 {
				require.ErrorIs(t, err, ErrAttachment)
			} else {
				require.NoError(t, err)
			}
			assert.EqualValues(t, tc.wantCalls, [2]int{h.lookups, h.submissions})
			if !tc.replaceRevision && tc.wantCalls[1] == 0 {
				h.afterLookup = nil
				h.denyPrivate, h.denyTargetFor = "", ""
				_, err = pool.Exec("UPDATE workflow_dispatch SET lease_until=CURRENT_TIMESTAMP,available_at=CURRENT_TIMESTAMP WHERE dispatch_kind='agent'")
				require.NoError(t, err)
				worked, err = s.WorkNext(ctx, time.Minute)
				require.NoError(t, err)
				require.True(t, worked)
				assert.EqualValues(t, [2]int{tc.wantCalls[0] + 1, 1}, [2]int{h.lookups, h.submissions})
			}
		})
	}
}
