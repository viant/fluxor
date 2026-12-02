package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/viant/fluxor/internal/workflow/review"
)

type reviewedFile struct {
	MessageFileID
	Identity string `json:"identity"`
}

func fileIdentity(kind, target, revision, fingerprint string) string {
	hash := digest(kind, target, revision, fingerprint)
	return hex.EncodeToString(hash[:])
}

// Pin both the ordered port slots and the external identity each slot selected.
func (d *Database) pinReview(ctx context.Context, l *DispatchLease, ports []OutputPort) ([]byte, error) {
	var files []reviewedFile
	for _, port := range ports {
		rows, err := d.filesAtPort(ctx, l, port)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row.TargetRef == nil || (row.ValueKind != "attachment" && row.ValueKind != "document" && row.ValueKind != "link") {
				return nil, fmt.Errorf("%w: invalid reference on review port %s", ErrAttachment, port.Port)
			}
			files = append(files, reviewedFile{
				MessageFileID: MessageFileID{BindingID: string(row.BindingId), ValueID: string(row.ValueId)},
				Identity:      fileIdentity(row.ValueKind, *row.TargetRef, string(row.TargetRevision), hex.EncodeToString(row.TargetHash)),
			})
		}
	}
	return json.Marshal(files)
}

func reviewFingerprint(definition, checkpoint []byte, run, visit string, stepVersion int, material []byte) [sha256.Size]byte {
	parts := []string{string(definition), string(checkpoint), run, visit, strconv.Itoa(stepVersion)}
	if len(material) > 0 {
		parts = append(parts, string(material))
	}
	return digest(parts...)
}

// Resolve only the recorded identities under the reviewer's current role and file policies.
func (s *Service) reviewMaterial(ctx context.Context, p Principal, scope []byte, row *review.Review) ([]BoundReference, bool, error) {
	expected := reviewFingerprint(row.DefinitionHash, row.CheckpointBytes, string(row.RunId), string(row.VisitId), row.ExpectedStepVersion, row.ReviewBytes)
	if !bytes.Equal(expected[:], row.ReviewHash) {
		return nil, false, ErrDecisionConflict
	}
	var files []reviewedFile
	if err := json.Unmarshal(row.ReviewBytes, &files); err != nil || len(files) == 0 {
		return nil, false, ErrDecisionConflict
	}
	selected := make(map[MessageFileID]bool, len(files))
	for _, file := range files {
		selected[file.MessageFileID] = true
	}
	access, err := s.host.AuthorizeRead(ctx, p, string(row.RunId), row.RunPolicy)
	if err != nil {
		return nil, false, err
	}
	visible, err := s.references(ctx, p, scope, row.RunId, "", access, selected)
	if err != nil {
		return nil, false, err
	}
	byID := make(map[MessageFileID]BoundReference, len(visible))
	for _, ref := range visible {
		byID[MessageFileID{BindingID: ref.BindingID, ValueID: ref.ValueID}] = ref
	}
	var result []BoundReference
	for _, file := range files {
		ref, ok := byID[file.MessageFileID]
		if ok && fileIdentity(ref.Kind, ref.Target, ref.Revision, ref.Fingerprint) == file.Identity {
			result = append(result, ref)
		}
	}
	return result, len(result) == len(files), nil
}
