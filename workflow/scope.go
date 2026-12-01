package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/viant/fluxor/internal/workflow/findscope"
	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/scope"
)

// Scope is supplied by the embedding host after resolving the authenticated account.
type Scope struct {
	Issuer, Tenant, Account, Workspace string
}

func digest(parts ...string) [sha256.Size]byte {
	var encoded []byte
	for _, part := range parts {
		encoded = binary.BigEndian.AppendUint64(encoded, uint64(len(part)))
		encoded = append(encoded, part...)
	}
	return sha256.Sum256(encoded)
}

func (s Scope) id() ([sha256.Size]byte, error) {
	for _, part := range []string{s.Issuer, s.Tenant, s.Account, s.Workspace} {
		if len(part) == 0 || len(part) > 255 {
			return [sha256.Size]byte{}, fmt.Errorf("issuer, tenant, account and workspace each require 1–255 bytes")
		}
	}
	return digest(s.Issuer, s.Tenant, s.Account, s.Workspace), nil
}

// EnsureScope verifies or creates the immutable workspace identity. Concurrent first
// starts may both attempt insertion; the losing caller reads the committed mapping.
func (d *Database) EnsureScope(ctx context.Context, s Scope) ([]byte, error) {
	id, err := s.id()
	if err != nil {
		return nil, err
	}
	lookup := func() (bool, error) {
		in := &findscope.ScopeInput{}
		in.SetScopeID(id[:])
		out, err := d.invoke(ctx, "GET", "findscope", in)
		if err != nil {
			return false, err
		}
		rows := out.(*findscope.ScopeOutput).Scopes
		if len(rows) == 0 {
			return false, nil
		}
		row := rows[0]
		if len(rows) != 1 || string(row.IssuerId) != s.Issuer || string(row.TenantId) != s.Tenant || string(row.AccountId) != s.Account || string(row.WorkspaceId) != s.Workspace {
			return false, fmt.Errorf("stored workflow scope differs from its canonical identity")
		}
		return true, nil
	}
	found, err := lookup()
	if err != nil {
		return nil, err
	}
	if found {
		return id[:], nil
	}
	row := &scope.Scope{}
	row.SetScopeId(key.Binary(id[:]))
	row.SetIssuerId([]byte(s.Issuer))
	row.SetTenantId([]byte(s.Tenant))
	row.SetAccountId([]byte(s.Account))
	row.SetWorkspaceId([]byte(s.Workspace))
	in := &scope.ScopeInput{}
	in.SetScope([]*scope.Scope{row})
	if _, err = d.invoke(ctx, "POST", "scope", in); err != nil {
		if found, readErr := lookup(); readErr != nil || !found {
			return nil, fmt.Errorf("create workflow scope: %w", err)
		}
	}
	return id[:], nil
}
