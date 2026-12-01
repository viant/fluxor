package workflow

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/viant/fluxor/internal/workflow/runlist"
)

var ErrInvalidRunQuery = errors.New("invalid workflow run filter, page size or cursor")

type RunListRequest struct {
	URI      string `json:"uri,omitempty"`
	Status   string `json:"status,omitempty"`
	PageSize int    `json:"pageSize,omitempty"`
	Cursor   string `json:"cursor,omitempty"`
}

type RunItem struct {
	ID            string `json:"id"`
	URI           string `json:"uri"`
	Revision      string `json:"revision"`
	Status        string `json:"status"`
	BusinessState string `json:"businessState,omitempty"`
	Version       int    `json:"version"`
	CreatedAt     string `json:"createdAt"`
}

type RunPage struct {
	Runs       []RunItem `json:"runs"`
	NextCursor string    `json:"nextCursor,omitempty"`
}

// ListRuns applies current run policy to each candidate before exposing a row or cursor.
func (s *Service) ListRuns(ctx context.Context, p Principal, req RunListRequest) (*RunPage, error) {
	scope, err := p.Scope.id()
	if err != nil {
		return nil, err
	}
	if !identifier(p.Subject, 255) || (req.URI != "" && !identifier(req.URI, 4096)) {
		return nil, ErrInvalidRunQuery
	}
	status := req.Status
	switch status {
	case "":
		status = "*"
	case "running", "waiting", "completed", "failed", "cancelled":
	default:
		return nil, ErrInvalidRunQuery
	}
	if req.PageSize == 0 {
		req.PageSize = 25
	}
	if req.PageSize < 1 || req.PageSize > 100 {
		return nil, ErrInvalidRunQuery
	}
	after, err := decodePageCursor(req.Cursor, digest("runs", string(scope[:]), p.Subject, status, req.URI))
	if err != nil {
		return nil, ErrInvalidRunQuery
	}
	in := &runlist.RunlistInput{}
	in.SetScopeID(scope[:])
	in.SetStatus(status)
	in.SetURIHex("*")
	if req.URI != "" {
		in.SetURIHex(hex.EncodeToString([]byte(req.URI)))
	}
	batch := req.PageSize + 1
	in.SetPageSize(batch)
	page := &RunPage{Runs: []RunItem{}}
	for {
		in.SetCreatedAfter(after.Time)
		in.SetAfterID([]byte(after.ID))
		out, err := s.db.invoke(ctx, "GET", "runlist", in)
		if err != nil {
			return nil, err
		}
		rows := out.(*runlist.RunlistOutput).Runs
		for _, row := range rows {
			after.Time, after.ID = row.Created, string(row.RunId)
			if _, err = s.host.AuthorizeRead(ctx, p, after.ID, row.PolicyRef); errors.Is(err, ErrRunDenied) || errors.Is(err, ErrRunNotFound) {
				continue
			} else if err != nil {
				return nil, err
			}
			if len(page.Runs) == req.PageSize {
				last := page.Runs[len(page.Runs)-1]
				page.NextCursor, err = after.encode(last.CreatedAt, last.ID)
				return page, err
			}
			page.Runs = append(page.Runs, RunItem{ID: after.ID, URI: row.DefinitionUri, Revision: string(row.DefinitionRevision),
				Status: row.Status, BusinessState: string(row.BusinessState), Version: row.StateVersion, CreatedAt: row.Created})
		}
		if len(rows) < batch {
			return page, nil
		}
	}
}
