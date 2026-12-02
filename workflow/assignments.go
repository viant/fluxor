package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"

	"github.com/viant/fluxor/internal/workflow/assignments"
)

var ErrInvalidTaskQuery = errors.New("invalid task status, page size or cursor")

// Assignee identifies an authority-issued name within a principal's account.
type Assignee struct{ Kind, Key string }

type TaskAccess struct {
	RunID, VisitID, RunPolicy, StepPolicy string
	Assignee                              Assignee
}

// AssignmentRequest selects human work. A missing status selects active tasks.
type AssignmentRequest struct {
	Status   string `json:"status,omitempty"`
	PageSize int    `json:"pageSize,omitempty"`
	Cursor   string `json:"cursor,omitempty"`
}

type Assignment struct {
	ReviewHash  string `json:"reviewHash"`
	ID          string `json:"id"`
	RunID       string `json:"runId"`
	VisitID     string `json:"visitId"`
	Step        string `json:"step"`
	Status      string `json:"status"`
	OpenedAt    string `json:"openedAt"`
	StepVersion int    `json:"stepVersion"`
}

type AssignmentPage struct {
	Tasks      []Assignment `json:"tasks"`
	NextCursor string       `json:"nextCursor,omitempty"`
}

type pageCursor struct {
	Query string `json:"q"`
	Time  string `json:"t"`
	ID    string `json:"i"`
}

// AssignmentCount is the number of matching assignments visible to the caller.
type AssignmentCount struct {
	Count int `json:"count"`
}

type assignmentInbox struct {
	scope         []byte
	label, status string
	cursor        pageCursor
	recipients    map[Assignee]bool
}

func (s *Service) assignmentInbox(ctx context.Context, p Principal, label, cursor string) (*assignmentInbox, error) {
	scope, err := p.Scope.id()
	if err != nil {
		return nil, err
	}
	if !identifier(p.Subject, 255) {
		return nil, ErrInvalidTaskQuery
	}
	if label == "" {
		label = "active"
	}
	status := label
	switch label {
	case "active":
		status = "pending"
	case "completed", "cancelled", "expired":
	default:
		return nil, ErrInvalidTaskQuery
	}
	after, err := decodePageCursor(cursor, digest(string(scope[:]), p.Subject, status))
	if err != nil {
		return nil, err
	}
	recipients, err := s.recipients(ctx, p)
	if err != nil {
		return nil, err
	}
	return &assignmentInbox{scope: scope[:], label: label, status: status, cursor: after, recipients: recipients}, nil
}

// CountAssignments reads each membership in bounded batches and counts only authorized tasks.
func (s *Service) CountAssignments(ctx context.Context, p Principal, status string) (*AssignmentCount, error) {
	inbox, err := s.assignmentInbox(ctx, p, status, "")
	if err != nil {
		return nil, err
	}
	result := &AssignmentCount{}
	for member := range inbox.recipients {
		err := s.visitAssignments(ctx, p, inbox, member, 100, func(_ *assignments.Assignment) bool {
			result.Count++
			return true
		})
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s *Service) ListAssignments(ctx context.Context, p Principal, req AssignmentRequest) (*AssignmentPage, error) {
	if req.PageSize == 0 {
		req.PageSize = 25
	}
	if req.PageSize < 1 || req.PageSize > 100 {
		return nil, ErrInvalidTaskQuery
	}
	inbox, err := s.assignmentInbox(ctx, p, req.Status, req.Cursor)
	if err != nil {
		return nil, err
	}
	var found []Assignment
	limit := req.PageSize + 1
	for member := range inbox.recipients {
		first := len(found)
		err := s.visitAssignments(ctx, p, inbox, member, limit, func(row *assignments.Assignment) bool {
			found = append(found, Assignment{
				ID: string(row.TaskId), RunID: string(row.RunId), VisitID: string(row.VisitId),
				Step: string(row.NodeId), Status: inbox.label, OpenedAt: row.Opened,
				ReviewHash: hex.EncodeToString(row.ReviewHash), StepVersion: row.ExpectedStepVersion,
			})
			return len(found)-first < limit
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].OpenedAt == found[j].OpenedAt {
			return found[i].ID < found[j].ID
		}
		return found[i].OpenedAt < found[j].OpenedAt
	})
	page := &AssignmentPage{Tasks: []Assignment{}}
	if len(found) > req.PageSize {
		last := found[req.PageSize-1]
		page.NextCursor, err = inbox.cursor.encode(last.OpenedAt, last.ID)
		if err != nil {
			return nil, err
		}
		found = found[:req.PageSize]
	}
	page.Tasks = append(page.Tasks, found...)
	return page, nil
}

func (c pageCursor) encode(timestamp, id string) (string, error) {
	c.Time, c.ID = timestamp, id
	raw, err := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw), err
}

func decodePageCursor(encoded string, query [sha256.Size]byte) (pageCursor, error) {
	key := base64.RawURLEncoding.EncodeToString(query[:])
	cursor := pageCursor{Query: key, Time: "1000-01-01 00:00:00", ID: "\x00"}
	if encoded == "" {
		return cursor, nil
	}
	if len(encoded) > 1024 {
		return pageCursor{}, ErrInvalidTaskQuery
	}
	b, err := base64.RawURLEncoding.DecodeString(encoded)
	var next pageCursor
	if err != nil || json.Unmarshal(b, &next) != nil || next.Query != key || !identifier(next.ID, 64) || len(next.Time) < 19 || len(next.Time) > 64 {
		return pageCursor{}, ErrInvalidTaskQuery
	}
	return next, nil
}

// visitAssignments visits authorized rows for one indexed membership in cursor order.
// Returning false stops this membership once the caller has enough results.
func (s *Service) visitAssignments(ctx context.Context, p Principal, inbox *assignmentInbox, member Assignee, batch int, visit func(*assignments.Assignment) bool) error {
	in := &assignments.AssignmentsInput{}
	in.SetScopeID(inbox.scope)
	in.SetAssigneeKind(member.Kind)
	in.SetAssigneeKey([]byte(member.Key))
	in.SetStatus(inbox.status)
	in.SetPageSize(batch)
	after := inbox.cursor
	for {
		in.SetOpenedAfter(after.Time)
		in.SetAfterID([]byte(after.ID))
		value, err := s.db.invoke(ctx, "GET", "assignments", in)
		if err != nil {
			return err
		}
		rows := value.(*assignments.AssignmentsOutput).Tasks
		for _, row := range rows {
			if row.RunPolicy == nil || row.StepPolicy == nil || len(row.TaskId) == 0 || row.Opened == "" {
				return errors.New("incomplete stored assignment")
			}
			after.Time, after.ID = row.Opened, string(row.TaskId)
			ok, err := s.host.AuthorizeTask(ctx, p, TaskAccess{RunID: string(row.RunId), VisitID: string(row.VisitId), RunPolicy: *row.RunPolicy, StepPolicy: *row.StepPolicy, Assignee: member})
			if err != nil {
				return err
			}
			if ok && !visit(row) {
				return nil
			}
		}
		if len(rows) < batch {
			return nil
		}
	}
}

func (s *Service) recipients(ctx context.Context, p Principal) (map[Assignee]bool, error) {
	members, err := s.host.AssignmentMemberships(ctx, p)
	if err != nil {
		return nil, err
	}
	recipients := map[Assignee]bool{{"user", p.Subject}: true}
	for _, member := range members {
		if (member.Kind != "role" && member.Kind != "group") || !identifier(member.Key, 255) {
			return nil, errors.New("invalid assignment membership from host")
		}
		recipients[member] = true
	}
	return recipients, nil
}
