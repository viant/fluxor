// Package workflow runs durable workflows against a shared Datly-backed store.
package workflow

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"

	"github.com/viant/bindly/resource"
	"github.com/viant/datly/bootstrap"
	"github.com/viant/datly/exec"
	druntime "github.com/viant/datly/runtime"
	"github.com/viant/datly/runtime/handler/writer"
	"github.com/viant/datly/runtime/registry"
	"github.com/viant/datly/spec"
	dsql "github.com/viant/datly/sql"
	"github.com/viant/datly/sql/dml"
	"github.com/viant/datly/typecatalog"
	"github.com/viant/fluxor/internal/workflow/agentinput"
	"github.com/viant/fluxor/internal/workflow/assignments"
	"github.com/viant/fluxor/internal/workflow/bindings"
	"github.com/viant/fluxor/internal/workflow/cancelstate"
	"github.com/viant/fluxor/internal/workflow/candidate"
	"github.com/viant/fluxor/internal/workflow/claim"
	"github.com/viant/fluxor/internal/workflow/duetask"
	"github.com/viant/fluxor/internal/workflow/entry"
	"github.com/viant/fluxor/internal/workflow/findscope"
	"github.com/viant/fluxor/internal/workflow/key"
	"github.com/viant/fluxor/internal/workflow/lease"
	"github.com/viant/fluxor/internal/workflow/messagefiles"
	"github.com/viant/fluxor/internal/workflow/ready"
	"github.com/viant/fluxor/internal/workflow/review"
	"github.com/viant/fluxor/internal/workflow/run"
	"github.com/viant/fluxor/internal/workflow/runlist"
	"github.com/viant/fluxor/internal/workflow/scope"
	"github.com/viant/fluxor/internal/workflow/start"
	"github.com/viant/fluxor/internal/workflow/stephistory"
	"github.com/viant/fluxor/internal/workflow/visitcount"
	"github.com/viant/x"
)

// Database owns the workflow components. The caller owns the database connection pool.
type Database struct {
	entryReader, reviewReader, cancelReader exec.Reader
	pool                                    *sql.DB
	runtime                                 *druntime.Runtime
	targets                                 map[string]spec.Key
}

func NewDatabase(ctx context.Context, db *sql.DB) (*Database, error) {
	if db == nil {
		return nil, fmt.Errorf("workflow database is required")
	}
	if err := db.PingContext(ctx); err != nil {
		return nil, err
	}
	holders := []any{duetask.DuetaskComponent{}, cancelstate.CancelstateComponent{}, agentinput.AgentinputComponent{}, messagefiles.MessagefilesComponent{}, findscope.FindscopeComponent{}, scope.ScopeComponent{}, start.StartComponent{}, run.RunComponent{}, runlist.RunlistComponent{}, stephistory.StephistoryComponent{}, bindings.BindingsComponent{}, assignments.AssignmentsComponent{}, ready.ReadyComponent{}, candidate.CandidateComponent{}, claim.ClaimComponent{}, lease.LeaseComponent{}, entry.EntryComponent{}, review.ReviewComponent{}, visitcount.VisitcountComponent{}}
	reflected, err := bootstrap.ReflectPackages(bootstrap.LinkedPackagePaths(holders))
	if err != nil {
		return nil, err
	}
	if err = reflected.Types.LinkRuntimeAll(typecatalog.TypeOriginPackage, x.NewType(reflect.TypeFor[key.Binary]())); err != nil {
		return nil, err
	}
	resources := resource.New()
	for _, holder := range holders {
		embedded := holder.(bootstrap.EmbeddedResource)
		if err := resources.Register(embedded.EmbedNamespace(), *embedded.EmbedFS()); err != nil {
			return nil, err
		}
	}
	connector := &dsql.SQLComponent{DB: db}
	if err := connector.RegisterConnector("workflow", db); err != nil {
		return nil, err
	}
	targets := make(map[string]spec.Key)
	var entryReader, reviewReader, cancelReader exec.Reader
	var entries []*registry.RegisteredComponent
	for _, source := range reflected.Components {
		component, err := source.Resolve(source.LinkedInputType, source.LinkedOutputType)
		if err != nil {
			return nil, err
		}
		targets[component.Key.Name] = component.Key
		input := bootstrap.ArtifactInput{Component: component, InputType: source.LinkedInputType, OutputType: source.LinkedOutputType, Types: reflected.Types, Resources: resources, IdentifierProducts: connector.IdentifierProduct}
		if source.LinkedHandler != nil {
			input.Handler, err = source.LinkedHandler()
			if err != nil {
				return nil, err
			}
			input.HandlerOwnedOutput = true
		} else if method := component.Settings.Mutation; method != "" {
			input.Handler, err = writer.NewWithIdentifierProducts(component, input.InputType, input.OutputType, method, connector.IdentifierProduct)
			if err != nil {
				return nil, err
			}
			input.HandlerOwnedOutput = true
		}
		artifact, err := bootstrap.BuildArtifact(input)
		if err != nil {
			return nil, err
		}
		entry := registry.RegisteredComponent{DataSource: dml.Source{DB: db}}
		entry.Capabilities.Connector = connector
		view, err := artifact.NewViewProvider(bootstrap.ViewRuntimeConfig{SQL: connector})
		if err != nil {
			return nil, err
		}
		if view != nil {
			entry.Providers = append(entry.Providers, view)
		}
		if reader := artifact.ReaderCompilation(); !input.HandlerOwnedOutput && reader != nil {
			entry.Reader, err = reader.NewExecution(bootstrap.ReaderRuntimeConfig{SQL: connector})
			if err != nil {
				return nil, err
			}
		}
		if component.Key.Name == "entry" {
			entryReader = entry.Reader
		}
		if component.Key.Name == "cancelstate" {
			cancelReader = entry.Reader
		}
		if component.Key.Name == "review" {
			reviewReader = entry.Reader
		}
		registered, err := artifact.Registration(entry)
		if err != nil {
			return nil, err
		}
		entries = append(entries, registered)
	}
	rt, err := druntime.NewRuntime(entries, druntime.WithResources(resources))
	if err != nil {
		return nil, err
	}
	return &Database{entryReader: entryReader, reviewReader: reviewReader, cancelReader: cancelReader, pool: db, runtime: rt, targets: targets}, nil
}

func (d *Database) invoke(ctx context.Context, method, name string, input any) (any, error) {
	return d.runtime.InvokeComponent(ctx, exec.ComponentRequest{Target: exec.ComponentTarget{Component: d.targets[name], Route: spec.RouteRef{Method: method, Path: "/internal/workflow/" + name}}, Input: input})
}

func (d *Database) Close(ctx context.Context) error { return d.runtime.Shutdown(ctx) }
