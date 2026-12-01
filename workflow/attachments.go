package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"github.com/viant/datly/sql/dml"
	"github.com/viant/fluxor/internal/workflow/outputfile"
	"github.com/viant/fluxor/internal/workflow/outputslot"
	"strconv"
	"time"

	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/start"
)

const (
	VisibilityPublic  = "public"
	VisibilityPrivate = "private"
)

var ErrAttachment = errors.New("invalid workflow attachment")

// AttachmentInput references managed content. The host resolves the current
// actor's right to attach the requested revision with the chosen visibility.
type AttachmentInput struct {
	Port       string `json:"port"`
	Target     string `json:"target"`
	Revision   string `json:"revision,omitempty"`
	Visibility string `json:"visibility,omitempty"`
}

// AdmittedAttachment contains metadata returned by the artifact authority.
type AdmittedAttachment struct {
	Target, Revision, Owner, PolicyRef string
	Fingerprint                        [sha256.Size]byte
}

func normalizeAttachments(inputs []AttachmentInput) ([]AttachmentInput, error) {
	result := append([]AttachmentInput(nil), inputs...)
	for i := range result {
		entry := &result[i]
		if entry.Visibility == "" {
			entry.Visibility = VisibilityPrivate
		}
		if !identifier(entry.Port, 255) || entry.Target == "" || len(entry.Revision) > 255 || (entry.Visibility != VisibilityPublic && entry.Visibility != VisibilityPrivate) {
			return nil, ErrAttachment
		}
	}
	return result, nil
}

type admittedFile struct {
	AttachmentInput
	actual             *AdmittedAttachment
	ordinal            int
	valueID, bindingID string
}

func (s *Service) admitFiles(ctx context.Context, p Principal, revision *Revision, scope, runID, visit, direction string, refs []AttachmentInput) ([]admittedFile, error) {
	var files []admittedFile
	ordinals := map[string]int{}
	for _, input := range refs {
		actual, err := s.host.AdmitAttachment(ctx, p, revision, input)
		if err != nil {
			return nil, err
		}
		if actual == nil || actual.Target != input.Target || !identifier(actual.Revision, 255) || (input.Revision != "" && input.Revision != actual.Revision) || !identifier(actual.Owner, 255) || actual.PolicyRef == "" || actual.Fingerprint == ([sha256.Size]byte{}) {
			return nil, ErrAttachment
		}
		ordinal := ordinals[input.Port]
		ordinals[input.Port]++
		parts := []string{scope, runID, visit, direction, input.Port, strconv.Itoa(ordinal)}
		valueID := digest(append(parts, "value")...)
		bindingID := digest(append(parts, "binding")...)

		files = append(files, admittedFile{input, actual, ordinal, hex.EncodeToString(valueID[:]), hex.EncodeToString(bindingID[:])})
	}
	return files, nil
}

func (s *Service) attachInputs(ctx context.Context, p Principal, revision *Revision, row *start.Run, refs []AttachmentInput, now time.Time) error {
	files, err := s.admitFiles(ctx, p, revision, string(row.ScopeId), string(row.RunId), "run", "input", refs)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return nil
	}
	rows := make([]*start.Artifact, 0, len(files))
	kind, direction := "attachment", "input"
	for _, file := range files {
		actual := file.actual
		artifact := &start.Artifact{}
		artifact.SetScopeId(row.ScopeId)
		artifact.SetRunId(row.RunId)
		artifact.SetValueId(key.Binary(file.valueID))
		artifact.SetValueKind(&kind)
		artifact.SetVisibility(&file.Visibility)
		artifact.SetOwnerSubject([]byte(actual.Owner))
		artifact.SetPolicyRef(&actual.PolicyRef)
		artifact.SetTargetRef(&actual.Target)
		artifact.SetTargetRevision([]byte(actual.Revision))
		artifact.SetTargetHash(actual.Fingerprint[:])
		artifact.SetCreatedAt(&now)
		slot := &start.Slot{}
		slot.SetScopeId(row.ScopeId)
		slot.SetRunId(row.RunId)
		slot.SetValueId(artifact.ValueId)
		slot.SetBindingId(key.Binary(file.bindingID))
		slot.SetPortKind(&direction)
		slot.SetPortName([]byte(file.Port))
		slot.SetOrdinalNo(&file.ordinal)
		artifact.SetSlots([]*start.Slot{slot})
		rows = append(rows, artifact)
	}
	row.SetArtifacts(rows)
	return nil
}

func queueOutputFiles(data *dml.Data, scopeHex, runHex, visitHex string, files []admittedFile) error {
	for _, file := range files {
		actual := file.actual
		value := &outputfile.OutputfileInput{
			ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, ValueHex: hexText(file.valueID),
			Visibility: file.Visibility, OwnerHex: hexText(actual.Owner), Policy: actual.PolicyRef,
			Target: actual.Target, RevisionHex: hexText(actual.Revision), HashHex: hex.EncodeToString(actual.Fingerprint[:]),
		}
		if err := outputfile.NewOutputfileHandlerQueueStatement(data, value, &outputfile.OutputfileOutput{}); err != nil {
			return err
		}
		slot := &outputslot.OutputslotInput{
			ScopeHex: scopeHex, RunHex: runHex, VisitHex: visitHex, ValueHex: value.ValueHex,
			SlotHex: hexText(file.bindingID), PortHex: hexText(file.Port), Ordinal: file.ordinal,
		}
		if err := outputslot.NewOutputslotHandlerQueueStatement(data, slot, &outputslot.OutputslotOutput{}); err != nil {
			return err
		}
	}
	return nil
}
