// Command host supplies isolated identities and admitted definitions for the Endly suite.
// Workflow storage, tool registration and MCP transport are the production packages.
package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/mattn/go-sqlite3"
	"github.com/viant/fluxor"
	"github.com/viant/fluxor/workflow"
	workflowmcp "github.com/viant/fluxor/workflow/mcp"
	"gopkg.in/yaml.v3"
)

const uri = "workflow://example/document-review"

type host struct {
	reviewRace *reviewRace
	directory  string
	revision   string
	document   []byte
}

func (h host) Admit(ctx context.Context, p workflow.Principal, r workflow.StartRequest) (*workflow.Revision, error) {
	if r.URI != uri || p.Subject != "reviewer" {
		return nil, errors.New("unavailable")
	}
	graph, err := workflow.DecodeDefinition(h.document)
	if err != nil {
		return nil, err
	}
	pins := map[string]workflow.ExecutorPin{}
	for node, step := range graph.Steps {
		if graph.Tasks[step.Task].Kind != "ai" {
			continue
		}
		pin, err := fixtureExecutor(step.Performer)
		if err != nil {
			return nil, err
		}
		pins[node] = pin
	}
	return &workflow.Revision{Executors: pins, URI: uri, Provider: "fixture", Revision: h.revision, Fingerprint: sha256.Sum256(h.document), Document: h.document, SnapshotRef: uri + "/versions/" + h.revision, PolicyRef: "review-team"}, nil
}
func (h host) AdmitAttachment(ctx context.Context, p workflow.Principal, _ *workflow.Revision, in workflow.AttachmentInput) (*workflow.AdmittedAttachment, error) {
	if h.reviewRace != nil && p.Scope.Account == "account-assignments" && (p.Subject == "reviewer" || p.Subject == "observer") && in.Port == "signedReview" && in.Target == "file://fixture/review.pdf" {
		if err := h.reviewRace.admit(ctx, p.Subject); err != nil {
			return nil, err
		}
	} else if (p.Scope.Account != "account-files" && p.Scope.Account != "account-decisions" && p.Scope.Account != "account-b") || p.Subject != "reviewer" {
		return nil, errors.New("file unavailable")
	}
	switch in.Target {
	case "doc://fixture/brief":
		revision := in.Revision
		if revision == "" {
			revision = "7"
		}
		if revision != "7" && revision != "8" {
			return nil, workflow.ErrAttachment
		}
		return &workflow.AdmittedAttachment{Kind: "document", Target: in.Target, Revision: revision, Owner: p.Subject, PolicyRef: "review-team", Fingerprint: sha256.Sum256([]byte("brief revision " + revision))}, nil
	case "https://example.test/source":
		return &workflow.AdmittedAttachment{Kind: "link", Target: in.Target, Owner: p.Subject, PolicyRef: "review-team"}, nil
	case "file://fixture/review.pdf", "file://fixture/review.xlsx", "file://fixture/review.png":
	default:
		return nil, errors.New("file unavailable")
	}
	return &workflow.AdmittedAttachment{Target: in.Target, Revision: "1", Owner: p.Subject, PolicyRef: "review-team", Fingerprint: sha256.Sum256([]byte(strings.TrimPrefix(in.Target, "file://fixture/")))}, nil
}
func (h host) AuthorizeRead(ctx context.Context, p workflow.Principal, id, policy string) (workflow.RunAccess, error) {
	agentReader := p.Subject == "agent://fixture/reviewer" && p.Scope.Account == "account-b"
	if (p.Subject != "reviewer" && p.Subject != "observer" && !agentReader) || policy != "review-team" {
		return workflow.RunAccess{}, workflow.ErrRunDenied
	}
	members, err := h.AssignmentMemberships(ctx, p)
	if err != nil {
		return workflow.RunAccess{}, err
	}
	for _, member := range members {
		if member.Kind == "role" && member.Key == "private-attachments" {
			return workflow.RunAccess{ReadPrivateAttachments: true}, nil
		}
	}
	return workflow.RunAccess{}, nil
}

func (host) AuthorizeReference(_ context.Context, p workflow.Principal, value workflow.ReferenceAccess) (bool, error) {
	for _, policy := range []*string{value.BindingPolicy, value.ProducerPolicy} {
		if policy != nil && *policy != "review-team" {
			return false, nil
		}
	}
	if value.ValuePolicy != "review-team" && !(value.ValuePolicy == "owner-only" && value.Owner == p.Subject) {
		return false, nil
	}
	// The fixture artifact store grants the observer access only to the PDF and spreadsheet.
	switch value.Reference.Target {
	case "file://fixture/review.pdf", "file://fixture/review.xlsx", "doc://fixture/brief", "https://example.test/source":
		return true, nil
	case "file://fixture/review.png":
		return p.Subject == "reviewer", nil
	default:
		return false, nil
	}
}

func (h host) AssignmentMemberships(_ context.Context, p workflow.Principal) ([]workflow.Assignee, error) {
	if p.Scope.Account == "account-assignments" || p.Scope.Account == "account-assignments-other" {
		data, err := os.ReadFile(filepath.Join(h.directory, "assignment-memberships.json"))
		if err != nil {
			return nil, err
		}
		var accounts map[string]map[string][]workflow.Assignee
		if err := json.Unmarshal(data, &accounts); err != nil {
			return nil, err
		}
		return accounts[p.Scope.Account][p.Subject], nil
	}
	if p.Scope.Account == "account-decisions" && p.Subject == "observer" {
		return []workflow.Assignee{{Kind: "role", Key: "material-reviewers"}}, nil
	}
	if p.Subject == "reviewer" {
		members := []workflow.Assignee{{Kind: "role", Key: "reviewers"}, {Kind: "group", Key: "operations"}}
		if p.Scope.Account == "account-decisions" {
			members = append(members, workflow.Assignee{Kind: "role", Key: "material-reviewers"})
		}
		if p.Scope.Account == "account-files" || p.Scope.Account == "account-decisions" {
			members = append(members, workflow.Assignee{Kind: "role", Key: "private-attachments"})
		}
		return members, nil
	}
	return nil, nil
}
func (host) AuthorizeTask(_ context.Context, p workflow.Principal, t workflow.TaskAccess) (bool, error) {
	return t.RunPolicy == "review-team" && t.StepPolicy == "review-team" && (p.Subject == "reviewer" || p.Subject == "observer"), nil
}

func (host) AuthorizeStepHistory(ctx context.Context, p workflow.Principal, step workflow.StepHistoryAccess) (workflow.StepHistoryGrant, error) {
	if step.StepPolicy != "review-team" || (p.Subject != "reviewer" && p.Subject != "observer") {
		return workflow.StepHistoryGrant{}, nil
	}
	interactive, _ := ctx.Value(interactiveKey{}).(bool)
	decision := step.DecisionPolicy == "review-team" && (interactive || p.Subject == "observer")
	return workflow.StepHistoryGrant{Visible: true, ReadOutcome: decision, ReadNote: decision && p.Subject == step.DecisionActor}, nil
}

func (host) AuthorizeCancellation(ctx context.Context, p workflow.Principal, _ string, policy string, startedBy string) (bool, error) {
	interactive, _ := ctx.Value(interactiveKey{}).(bool)
	return interactive && p.Subject == startedBy && policy == "review-team", nil
}

type principalKey struct{}
type interactiveKey struct{}

// Separate fixture credentials model a human session and the same user's delegated agent session.
func (host) AuthorizeHumanDecision(ctx context.Context, p workflow.Principal, _ workflow.TaskAccess) (bool, error) {
	interactive, _ := ctx.Value(interactiveKey{}).(bool)
	return interactive && (p.Subject == "reviewer" || p.Subject == "observer"), nil
}

func main() {
	dir := flag.String("dir", "", "suite-owned directory")
	revision := flag.String("revision", "", "published revision")
	definition := flag.String("definition", "", "published document")
	loseAgentReceipt := flag.Bool("lose-agent-receipt", false, "drop the fixture agent admission response")
	loseReceipt := flag.Bool("lose-message-receipt", false, "interrupt this fixture worker after committing its remote message")
	enter := flag.Bool("enter", false, "execute one dispatch on a fresh worker, polling the queue when no IDs are given")
	claimTTL := flag.Duration("claim", 0, "claim one dispatch for this duration and exit")
	scopeHex := flag.String("scope", "", "hexadecimal dispatch scope")
	dispatchHex := flag.String("dispatch", "", "hexadecimal dispatch ID")
	static := flag.Bool("static", false, "serve the built workflow editor on loopback")
	flag.Parse()
	if *static && *dir != "" {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*dir, "builder.url"), []byte("http://"+listener.Addr().String()), 0600); err != nil {
			log.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.Handle("GET /", http.FileServer(http.Dir(filepath.Join(*dir, "dist"))))
		// The publication fixture receives the actual browser export and
		// returns the JSON document accepted by the workflow authority.
		mux.HandleFunc("POST /definition", func(w http.ResponseWriter, r *http.Request) {
			var document map[string]any
			if err := yaml.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&document); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, err := json.Marshal(document)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(data)
		})
		log.Fatal(http.Serve(listener, mux))
	}
	if *dir == "" || (*claimTTL == 0 && (*revision == "" || *definition == "")) {
		log.Fatal("dir, definition and revision required")
	}
	driver, dsn := "sqlite3", filepath.Join(*dir, "workflow.db")+"?_foreign_keys=on&_busy_timeout=5000&_journal_mode=WAL&_txlock=immediate"
	port, err := os.ReadFile(filepath.Join(*dir, "mysql.port"))
	if err == nil {
		pwd, err := os.ReadFile(filepath.Join(*dir, "mysql.password"))
		if err != nil {
			log.Fatal(err)
		}
		config := mysql.NewConfig()
		config.User, config.Passwd = "root", strings.TrimSpace(string(pwd))
		config.Net, config.Addr, config.DBName = "tcp", "127.0.0.1:"+strings.TrimSpace(string(port)), "fluxor"
		config.ParseTime = true
		config.Timeout = 5 * time.Second
		config.ReadTimeout = 20 * time.Second
		config.WriteTimeout = 20 * time.Second
		driver, dsn = "mysql", config.FormatDSN()
	} else if !os.IsNotExist(err) {
		log.Fatal(err)
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(1)
	defer db.Close()
	ctx := context.Background()
	if *claimTTL != 0 {

		scopeID, err := hex.DecodeString(*scopeHex)
		if err != nil {
			log.Fatal(err)
		}
		dispatchID, err := hex.DecodeString(*dispatchHex)
		if err != nil {
			log.Fatal(err)
		}
		if *enter {
			service, err := fluxor.Open(ctx, db, workerHost{mailboxHost: mailboxHost{host: host{directory: *dir}, path: filepath.Join(*dir, "mailbox.db"), loseReceipt: *loseReceipt}, dir: *dir, loseAgentReceipt: *loseAgentReceipt})
			if err != nil {
				log.Fatal(err)
			}
			defer service.Close(ctx)
			var advanced bool
			switch {
			case len(scopeID) == 0 && len(dispatchID) == 0:
				advanced, err = service.WorkNext(ctx, *claimTTL)
			case len(scopeID) > 0 && len(dispatchID) > 0:
				advanced, err = service.WorkDispatch(ctx, scopeID, dispatchID, *claimTTL)
			default:
				log.Fatal("targeted delivery requires both scope and dispatch")
			}
			if err != nil {
				log.Fatal(err)
			}
			fmt.Println(advanced)
			return
		}
		store, err := workflow.NewDatabase(ctx, db)
		if err != nil {
			log.Fatal(err)
		}
		defer store.Close(ctx)
		result, err := store.ClaimDispatch(ctx, scopeID, dispatchID, *claimTTL)
		if err != nil {
			log.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			log.Fatal(err)
		}
		return
	}
	data, err := os.ReadFile(*definition)
	if err != nil {
		log.Fatal(err)
	}
	authority := host{directory: *dir, revision: *revision, document: data}
	if *revision == "role-review" {
		authority.reviewRace = &reviewRace{ready: make(chan struct{})}
	}
	svc, err := fluxor.Open(ctx, db, authority)
	if err != nil {
		log.Fatal(err)
	}
	defer svc.Close(ctx)
	server, err := workflowmcp.New(ctx, svc, func(ctx context.Context) (workflow.Principal, error) {
		p, ok := ctx.Value(principalKey{}).(workflow.Principal)
		if !ok {
			return p, errors.New("missing fixture identity")
		}
		return p, nil
	})
	if err != nil {
		log.Fatal(err)
	}
	httpServer := server.HTTP(ctx, "")
	transport := httpServer.Handler

	httpServer.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		account, subject := "account-a", "reviewer"
		interactive := false
		switch r.Header.Get("Authorization") {
		case "Bearer fixture-account-a":
		case "Bearer fixture-assignment-reviewer":
			account, interactive = "account-assignments", true
		case "Bearer fixture-assignment-peer":
			account, subject, interactive = "account-assignments", "observer", true
		case "Bearer fixture-assignment-peer-other":
			account, subject, interactive = "account-assignments-other", "observer", true
		case "Bearer fixture-decisions-human":
			account, interactive = "account-decisions", true
		case "Bearer fixture-decisions-observer":
			account, subject = "account-decisions", "observer"
		case "Bearer fixture-decisions-agent":
			account = "account-decisions"
		case "Bearer fixture-files-human":
			account, interactive = "account-files", true
		case "Bearer fixture-files-observer":
			account, subject = "account-files", "observer"
		case "Bearer fixture-runs":
			account = "account-runs"
		case "Bearer fixture-tasks":
			account = "account-tasks"
		case "Bearer fixture-files":
			account = "account-files"
		case "Bearer fixture-account-b-human":
			account, interactive = "account-b", true
		case "Bearer fixture-account-b":
			account = "account-b"
		default:
			http.Error(w, "unauthenticated", http.StatusUnauthorized)
			return
		}
		p := workflow.Principal{Subject: subject, Scope: workflow.Scope{Issuer: "fixture", Tenant: "tenant", Account: account, Workspace: "workspace"}}
		transport.ServeHTTP(w, r.WithContext(context.WithValue(context.WithValue(r.Context(), interactiveKey{}, interactive), principalKey{}, p)))
	})
	if info, err := os.Stat(filepath.Join(*dir, "ui")); err == nil && info.IsDir() {
		mux := http.NewServeMux()
		mux.Handle("/mcp", httpServer.Handler)
		files := http.FileServer(http.Dir(filepath.Join(*dir, "ui")))
		mux.Handle("GET /test/", files)
		mux.Handle("GET /assets/", files)
		httpServer.Handler = mux
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	address := fmt.Sprintf("http://%s/mcp", listener.Addr())
	if err = os.WriteFile(filepath.Join(*dir, "endpoint-"+*revision), []byte(address), 0600); err != nil {
		log.Fatal(err)
	}
	log.Fatal(httpServer.Serve(listener))
}
