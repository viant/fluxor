package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/viant/fluxor/workflow"
	"github.com/viant/mcp-protocol/schema"
)

func TestTaskUIResource(t *testing.T) {
	type identity struct{}
	ctx := t.Context()
	s, err := New(ctx, &workflow.Service{}, func(ctx context.Context) (workflow.Principal, error) {
		if ctx.Value(identity{}) == nil {
			return workflow.Principal{}, errors.New("no identity")
		}
		return workflow.Principal{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	client := s.AsClient(ctx)
	params := &schema.ReadResourceRequestParams{Uri: TaskUIResource}
	if _, err := client.ReadResource(ctx, params); err == nil {
		t.Fatal("anonymous read succeeded")
	}
	result, err := client.ReadResource(context.WithValue(ctx, identity{}, true), params)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Contents) != 1 || result.Contents[0].Uri != TaskUIResource || result.CacheScope != "private" {
		t.Fatalf("unexpected resource %+v", result)
	}
	var view map[string]any
	if err := json.Unmarshal([]byte(result.Contents[0].Text), &view); err != nil {
		t.Fatal(err)
	}
	if view["renderer"] != "fluxor.assignment" || view["version"] != float64(1) {
		t.Fatalf("unexpected view %v", view)
	}
}
