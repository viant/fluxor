package workflow

import (
	"context"
	"encoding/hex"
	"fmt"

	"github.com/viant/fluxor/internal/workflow/bindings"
)

// BoundReference locates a versioned artifact or a link in a visible workflow port.
type BoundReference struct {
	BindingID   string `json:"bindingId"`
	ValueID     string `json:"valueId"`
	VisitID     string `json:"visitId,omitempty"`
	Port        string `json:"port"`
	Direction   string `json:"direction"`
	Ordinal     int    `json:"ordinal"`
	Visibility  string `json:"visibility"`
	Kind        string `json:"kind"`
	Target      string `json:"target"`
	Revision    string `json:"revision,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// ReferenceAccess gives the host the workflow policies and target identity for its
// current authorization decision. Access to the run alone grants no artifact access.
type ReferenceAccess struct {
	RunID, Owner, ValuePolicy     string
	ProducerPolicy, BindingPolicy *string
	Reference                     BoundReference
}

func (s *Service) references(ctx context.Context, p Principal, scopeID, runID []byte, visitID string, access RunAccess, selected map[MessageFileID]bool) ([]BoundReference, error) {
	in := &bindings.BindingsInput{}
	in.SetScopeID(scopeID)
	in.SetRunID(runID)
	in.SetVisitHex(hex.EncodeToString([]byte(visitID)))
	in.SetReadPrivate(0)
	if access.ReadPrivateAttachments {
		in.SetReadPrivate(1)
	}
	out, err := s.db.invoke(ctx, "GET", "bindings", in)
	if err != nil {
		return nil, err
	}
	var visible []BoundReference
	for _, row := range out.(*bindings.BindingsOutput).Bindings {
		if selected != nil && !selected[MessageFileID{BindingID: string(row.BindingId), ValueID: string(row.ValueId)}] {
			continue
		}
		if row.Visibility == nil || row.PolicyRef == nil || row.TargetRef == nil || row.ValueKind == nil || row.PortKind == nil {
			return nil, fmt.Errorf("incomplete workflow value binding")
		}
		ref := BoundReference{BindingID: string(row.BindingId), Visibility: *row.Visibility, ValueID: string(row.ValueId), VisitID: string(row.VisitId), Port: string(row.PortName), Direction: *row.PortKind, Ordinal: row.OrdinalNo, Kind: *row.ValueKind, Target: *row.TargetRef, Revision: string(row.TargetRevision), Fingerprint: hex.EncodeToString(row.TargetHash)}
		allowed, err := s.host.AuthorizeReference(ctx, p, ReferenceAccess{RunID: string(runID), Owner: string(row.OwnerSubject), ValuePolicy: *row.PolicyRef, ProducerPolicy: row.ProducerPolicy, BindingPolicy: row.BindingPolicy, Reference: ref})
		if err != nil {
			return nil, err
		}
		if allowed {
			visible = append(visible, ref)
		}
	}
	return visible, nil
}
