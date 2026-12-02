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

type reviewFileHost struct {
	fileMessageHost
	private bool
}

func (h *reviewFileHost) AuthorizeRead(context.Context, Principal, string, string) (RunAccess, error) {
	return RunAccess{ReadPrivateAttachments: h.private}, nil
}

func TestReviewRequiredFile(t *testing.T) {
	const doc = `{"schemaVersion":1,"start":"check","tasks":{"review":{"kind":"human","outcomes":["ok"]},"end":{"kind":"terminal"}},"steps":{"check":{"task":"review","reviewAttachments":[{"port":"brief"}],"performer":{"kind":"user","ref":"reviewer"},"transitions":{"ok":{"to":"done"}}},"done":{"task":"end"}}}`
	for _, tc := range []struct {
		name            string
		revoke, replace bool
		allowed         bool
	}{
		{"intact", false, false, true}, {"lost private role", true, false, false}, {"replaced revision", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "review.db")+"?_foreign_keys=on")
			require.NoError(t, err)
			defer pool.Close()
			_, err = pool.Exec(schema.Workflow)
			require.NoError(t, err)
			db, err := NewDatabase(ctx, pool)
			require.NoError(t, err)
			defer db.Close(ctx)
			host := &reviewFileHost{private: true}
			host.document = []byte(doc)
			s, err := NewService(db, host)
			require.NoError(t, err)
			p := Principal{Subject: "reviewer", Scope: Scope{"issuer", "tenant", "account", "work"}}
			_, err = s.Start(ctx, p, StartRequest{URI: "workflow://review", Key: "one", Attachments: []AttachmentInput{{Port: "brief", Target: "file://draft"}, {Port: "ignored", Target: "file://other"}}})
			require.NoError(t, err)
			worked, err := s.WorkNext(ctx, time.Minute)
			require.NoError(t, err)
			require.True(t, worked)
			page, err := s.ListAssignments(ctx, p, AssignmentRequest{})
			require.NoError(t, err)
			require.Len(t, page.Tasks, 1)
			id := page.Tasks[0].ID
			first, err := s.GetAssignment(ctx, p, id)
			require.NoError(t, err)
			require.Len(t, first.References, 1)
			assert.EqualValues(t, "file://draft", first.References[0].Target)
			host.private = !tc.revoke
			if tc.replace {
				_, err = pool.Exec("UPDATE workflow_value SET target_revision=? WHERE target_ref=?", []byte("new"), "file://draft")
				require.NoError(t, err)
			}
			after, err := s.GetAssignment(ctx, p, id)
			require.NoError(t, err)
			assert.EqualValues(t, !tc.allowed, after.ReviewIncomplete)
			_, err = s.Respond(ctx, p, DecisionRequest{TaskID: id, Key: "ok", ReviewHash: first.ReviewHash, ExpectedStepVersion: first.StepVersion, Outcome: "ok"})
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrDecisionDenied)
				require.Empty(t, after.References)
			}
			var count int
			require.NoError(t, pool.QueryRow("SELECT COUNT(*) FROM workflow_decision").Scan(&count))
			assert.EqualValues(t, tc.allowed, count == 1)
		})
	}
}

type versionedReviewHost struct{ reviewFileHost }

func (*versionedReviewHost) AdmitAttachment(_ context.Context, p Principal, _ *Revision, in AttachmentInput) (*AdmittedAttachment, error) {
	return &AdmittedAttachment{Target: in.Target, Revision: in.Revision, Fingerprint: digest(in.Target, in.Revision), Owner: p.Subject, PolicyRef: "review"}, nil
}

func TestReviewRevisionsAcrossVisits(t *testing.T) {
	const doc = `{"schemaVersion":1,"start":"technical","tasks":{"review":{"kind":"human","outcomes":["accept"]},"end":{"kind":"terminal"}},
       "steps":{"technical":{"task":"review","performer":{"kind":"user","ref":"author"},"reviewAttachments":[{"port":"brief"}],"transitions":{"accept":{"to":"release"}}},
                "release":{"task":"review","performer":{"kind":"user","ref":"author"},"reviewAttachments":[{"step":"technical","port":"updated"}],"transitions":{"accept":{"to":"end"}}},
                "end":{"task":"end"}}}`
	ctx := context.Background()
	pool, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "revisions.db")+"?_foreign_keys=on")
	require.NoError(t, err)
	defer pool.Close()
	_, err = pool.Exec(schema.Workflow)
	require.NoError(t, err)
	db, err := NewDatabase(ctx, pool)
	require.NoError(t, err)
	defer db.Close(ctx)
	host := &versionedReviewHost{}
	host.private, host.document = true, []byte(doc)
	svc, err := NewService(db, host)
	require.NoError(t, err)
	author := Principal{Subject: "author", Scope: Scope{"issuer", "tenant", "account", "workspace"}}
	const target = "file://brief"
	_, err = svc.Start(ctx, author, StartRequest{URI: "workflow://revisions", Key: "one", Attachments: []AttachmentInput{{Port: "brief", Target: target, Revision: "v1"}}})
	require.NoError(t, err)
	var reviewed []AssignmentDetail
	for _, tc := range []struct {
		step, revision string
		outputs        []AttachmentInput
	}{
		{"technical", "v1", []AttachmentInput{{Port: "updated", Target: target, Revision: "v2"}}}, {"release", "v2", nil},
	} {
		worked, err := svc.WorkNext(ctx, time.Minute)
		require.NoError(t, err)
		require.True(t, worked)
		active, err := svc.ListAssignments(ctx, author, AssignmentRequest{})
		require.NoError(t, err)
		require.Len(t, active.Tasks, 1)
		detail, err := svc.GetAssignment(ctx, author, active.Tasks[0].ID)
		require.NoError(t, err)
		require.Len(t, detail.References, 1)
		file := detail.References[0]
		assert.EqualValues(t, []string{tc.step, target, tc.revision}, []string{detail.Step, file.Target, file.Revision})
		_, err = svc.Respond(ctx, author, DecisionRequest{TaskID: detail.ID, Key: "accept", ReviewHash: detail.ReviewHash, ExpectedStepVersion: detail.StepVersion, Outcome: "accept", Attachments: tc.outputs})
		require.NoError(t, err)
		reviewed = append(reviewed, *detail)
		svc, err = NewService(db, host)
		require.NoError(t, err)
	}
	for _, before := range reviewed {
		after, err := svc.GetAssignment(ctx, author, before.ID)
		require.NoError(t, err)
		assert.EqualValues(t, []any{"completed", before.ReviewHash, before.References}, []any{after.Status, after.ReviewHash, after.References})
	}
}

func TestReferenceKindAdmission(t *testing.T) {
	const target = "https://example.test/brief"
	for _, tc := range []struct {
		name, requested, actual, revision string
		hashed                            bool
		want                              string
	}{
		{"legacy file", "", "", "1", true, "attachment"},
		{"managed document", "document", "document", "7", true, "document"},
		{"authorized URL", "link", "link", "", false, "link"},
		{"host classified as file", "document", "attachment", "1", true, ""},
		{"document without hash", "document", "document", "7", false, ""},
		{"URL carrying revision", "link", "link", "1", false, ""},
		{"URL carrying file digest", "link", "link", "", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := &AdmittedAttachment{Kind: tc.actual, Target: target, Revision: tc.revision, Owner: "author", PolicyRef: "review"}
			if tc.hashed {
				actual.Fingerprint = digest("bytes")
			}
			got, err := admittedKind(AttachmentInput{Kind: tc.requested, Target: target}, actual)
			if tc.want == "" {
				require.ErrorIs(t, err, ErrAttachment)
			} else {
				require.NoError(t, err)
			}
			assert.EqualValues(t, tc.want, got)
		})
	}
}
