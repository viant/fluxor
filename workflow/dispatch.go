package workflow

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/viant/fluxor/internal/workflow/candidate"
	"github.com/viant/fluxor/internal/workflow/claim"
	"github.com/viant/fluxor/internal/workflow/lease"
	"github.com/viant/fluxor/internal/workflow/ready"
)

// DispatchLease identifies one acquisition. A replacement worker receives a
// new token and version even when it resumes the same logical dispatch.
type DispatchLease struct {
	ScopeID    []byte
	DispatchID string
	RunID      string
	VisitID    string
	Kind       string
	Version    int
	Token      string
}

// ClaimNext returns nil when no work is due or another worker wins the race.
// The database clock determines eligibility and the lease deadline.
func (d *Database) ClaimNext(ctx context.Context, ttl time.Duration) (*DispatchLease, error) {
	value, err := d.invoke(ctx, "GET", "ready", &ready.ReadyInput{})
	if err != nil {
		return nil, err
	}
	rows := value.(*ready.ReadyOutput).Work
	if len(rows) == 0 {
		return nil, nil
	}
	row := rows[0]
	return d.claim(ctx, row.ScopeId, row.DispatchId, row.ClaimVersion, row.DatabaseTime, ttl)
}

// ClaimDispatch acquires a particular work item after a serverless queue notification.
func (d *Database) ClaimDispatch(ctx context.Context, scopeID, dispatchID []byte, ttl time.Duration) (*DispatchLease, error) {
	in := &candidate.CandidateInput{}
	in.SetScopeID(scopeID)
	in.SetDispatchID(dispatchID)
	value, err := d.invoke(ctx, "GET", "candidate", in)
	if err != nil {
		return nil, err
	}
	rows := value.(*candidate.CandidateOutput).Work
	if len(rows) == 0 {
		return nil, nil
	}
	row := rows[0]
	return d.claim(ctx, row.ScopeId, row.DispatchId, row.ClaimVersion, row.DatabaseTime, ttl)
}

func (d *Database) claim(ctx context.Context, scopeID, dispatchID []byte, version int, databaseTime string, ttl time.Duration) (*DispatchLease, error) {
	if ttl < time.Second || ttl%time.Second != 0 {
		return nil, fmt.Errorf("lease duration must be a positive whole number of seconds")
	}
	now, err := time.Parse(time.DateTime, databaseTime)
	if err != nil {
		return nil, fmt.Errorf("invalid dispatch database time: %w", err)
	}
	in := &claim.ClaimInput{}
	in.SetScopeHex(hex.EncodeToString(scopeID))
	in.SetDispatchHex(hex.EncodeToString(dispatchID))
	in.SetExpectedVersion(version)
	in.SetLeaseUntil(now.Add(ttl).Format(time.DateTime))
	in.SetLeaseToken(uuid.NewString())
	if _, err := d.invoke(ctx, "PUT", "claim", in); err != nil {
		return nil, err
	}
	check := &lease.LeaseInput{}
	check.SetScopeID(scopeID)
	check.SetDispatchID(dispatchID)
	check.SetVersion(version + 1)
	check.SetLeaseToken(in.LeaseToken)
	out, err := d.invoke(ctx, "GET", "lease", check)
	if err != nil {
		return nil, err
	}
	leases := out.(*lease.LeaseOutput).Leases
	if len(leases) == 0 {
		return nil, nil
	}
	owned := leases[0]
	if owned.DispatchKind == nil || owned.ClaimVersion == nil {
		return nil, fmt.Errorf("incomplete dispatch lease")
	}
	return &DispatchLease{ScopeID: owned.ScopeId, DispatchID: string(owned.DispatchId), RunID: string(owned.RunId), VisitID: string(owned.VisitId), Kind: *owned.DispatchKind, Version: *owned.ClaimVersion, Token: in.LeaseToken}, nil
}
