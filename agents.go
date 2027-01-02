package fancysauce

import (
	"context"
	"crypto/rand"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/FancysauceAI/sauce-development-kit-go/internal/worker"
)

const (
	claude = "claude-code"
	codex  = "codex-cli"
)

// Deployment identifies a registered worker. IntegrationID defaults to Config.Name.
// InstallID overrides the installation discovered by a worker.
type Deployment struct {
	TenantID, IntegrationID, Host, Namespace, InstallID string
}

type Factory struct {
	client               *Client
	scope                Scope
	namespace, installID string
}

type Job struct {
	factory *Factory
	expired *atomic.Bool
	id      string
}

type Handoff struct {
	IntegrationID, Host, ExecutionID string
}

// Step identifies one execution. Zero visit and attempt default to one.
// Omit LaunchID to generate a new ID for this invocation.
type Step struct {
	Name                   string
	Visit, Attempt         int
	LaunchID, ParentStepID string
	Handoff                *Handoff
	// DeferLaunch waits for the worker to verify the collector, even with an installation override.
	DeferLaunch bool
}

// Result contains only the identities observed by the worker for one session.
type Result struct {
	SessionID string
	Requests  []Request
	// InstallID identifies the loaded collector. NoCollector suppresses all collector claims.
	InstallID   string
	NoCollector bool
}

// Invoke runs the client's worker with the supplied environment additions.
// When factory attribution is disabled, the additions are nil and identities
// are ignored. Otherwise return observed identities even on provider errors.
type Invoke func(context.Context, []string) (Result, error)

func (client *Client) Factory(c Deployment) (*Factory, error) {
	if client == nil || client.post == nil {
		return nil, errors.New("fancysauce: call Init first")
	}
	if client.closed.Load() {
		return nil, errClosed
	}
	if client.disableFactoryAttribution {
		return &Factory{client: client}, nil
	}
	if c.IntegrationID == "" {
		c.IntegrationID = client.name
	}
	if !validID(c.TenantID) || !validID(c.IntegrationID) || (c.InstallID != "" && !validID(c.InstallID)) ||
		strings.TrimSpace(c.Host) == "" || !refID.MatchString(c.Namespace) {
		return nil, errors.New("fancysauce: invalid scope, namespace or installation")
	}
	return &Factory{
		client:    client,
		scope:     Scope{TenantID: c.TenantID, IntegrationID: c.IntegrationID, Host: deliveryHost(c.Host)},
		namespace: c.Namespace,
		installID: c.InstallID,
	}, nil
}

func (f *Factory) Job(id string) Job {
	// An invalid factory must never construct a standalone job.
	if f == nil {
		f = &Factory{}
	}
	return Job{factory: f, id: id}
}

// Run scopes a job handle to the supplied callback. Use Job for longer-lived jobs.
func (f *Factory) Run(id string, work func(Job) error) error {
	if f == nil || f.client == nil || f.client.closed.Load() {
		return errClosed
	}
	if work == nil || (!f.client.disableFactoryAttribution && !refID.MatchString(id)) {
		return errors.New("fancysauce: invalid job or callback")
	}
	job := f.Job(id)
	job.expired = new(atomic.Bool)
	defer job.expired.Store(true)
	return work(job)
}

// FactoryAttributionEnabled tells worker adapters whether to prepare a collector.
func (j Job) FactoryAttributionEnabled() bool {
	return j.factory != nil && j.factory.client != nil && !j.factory.client.disableFactoryAttribution
}

// CollectorInstallID resolves the deployment override or a valid discovered ID.
func (j Job) CollectorInstallID(discovered string) string {
	if j.factory != nil && j.factory.installID != "" {
		return j.factory.installID
	}
	if validID(discovered) {
		return discovered
	}
	return ""
}

// Claude invokes the worker once. A worker error can accompany a nonempty batch.
func (j Job) Claude(ctx context.Context, step Step, invoke Invoke) (Batch, error) {
	return j.run(ctx, step, claude, invoke)
}

// Codex invokes the worker once. A worker error can accompany a nonempty batch.
func (j Job) Codex(ctx context.Context, step Step, invoke Invoke) (Batch, error) {
	return j.run(ctx, step, codex, invoke)
}

func (j Job) run(ctx context.Context, step Step, provider string, invoke Invoke) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	if j != (Job{}) && !j.open() {
		return Batch{}, errClosed
	}
	if invoke == nil {
		return Batch{}, errors.New("fancysauce: missing worker")
	}
	ctx, adapter := worker.Take(ctx)
	if !j.FactoryAttributionEnabled() {
		if ctx.Value(progressKey{}) != nil {
			ctx = context.WithValue(ctx, progressKey{}, (*stepProgress)(nil))
		}
		_, err := invoke(ctx, nil)
		return Batch{}, err
	}
	obs, err := j.observation(step)
	if err != nil {
		return Batch{}, err
	}
	q := &j.factory.client.factory
	if q.owner != nil {
		if !q.beginStep() {
			return Batch{}, errClosed
		}
		defer q.endStep()
	}
	obs.Role = "agent"
	if step.LaunchID == "" {
		step.LaunchID = rand.Text()
	}
	scope := j.factory.scope
	launch := Evidence{
		Scope: scope, Version: 1, Kind: "launch",
		JobID: j.id, StepID: obs.StepID, Attempt: obs.Attempt,
		LaunchID: step.LaunchID, Provider: provider,
		EventKey: key("launch", scope.TenantID, scope.IntegrationID, scope.Host, step.LaunchID),
	}
	env := []string{
		"FANCYSAUCE_FACTORY_NAMESPACE=" + j.factory.namespace,
		"FANCYSAUCE_FACTORY_RUN_ENV=SOUS_RUN_ID", "SOUS_RUN_ID=" + j.id,
		"FANCYSAUCE_FACTORY_LAUNCH_ENV=SOUS_LAUNCH_ID", "SOUS_LAUNCH_ID=" + step.LaunchID,
	}
	obs.StartedAt, obs.Status = time.Now().UTC(), "running"
	p := &stepProgress{job: j, launch: launch, seen: make(map[string]bool)}
	p.start = p.event("start", obs)
	start := Batch{Events: []Event{p.start}}
	if !step.DeferLaunch && j.factory.installID != "" {
		p.launch.InstallID = j.factory.installID
		start.Evidence = []Evidence{p.launch}
	}
	id := observationKey(scope, obs, "finish")
	p.mu.Lock()
	if !q.register(id, p) {
		p.mu.Unlock()
		q.warn("factory attempt already reported, use a new attempt number to record a retry")
		_, err := invoke(context.WithValue(ctx, progressKey{}, (*stepProgress)(nil)), env)
		return Batch{}, err
	}
	defer q.unregister(id)
	if adapter == nil {
		p.queue(start, false, nil)
	} else {
		// Reserve the attempt now, but leave no open record until the
		// launcher hands the adapter a process.
		p.start.Observation.StartedAt = time.Time{}
		adapter.Started = p.started
	}
	p.mu.Unlock()
	result, err := invoke(context.WithValue(ctx, progressKey{}, p), env)
	obs.EndedAt = time.Now().UTC()
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		obs.Status = "cancelled"
	case err != nil:
		obs.Status = "failed"
	default:
		obs.Status = "completed"
	}
	p.mu.Lock()
	if !p.done {
		p.done = true
		if !p.start.Observation.StartedAt.IsZero() {
			obs.StartedAt = p.start.Observation.StartedAt
		}
		if recordErr := p.record(result, &obs); recordErr != nil && recordErr != ErrObservationConflict {
			err = errors.Join(err, recordErr)
		}
	}
	batch := p.batch
	p.batch, p.seen, p.pending = Batch{}, nil, nil
	p.mu.Unlock()
	if p.launch.InstallID == "" || result.NoCollector {
		msg := "collector unavailable or unverified"
		if adapter != nil && len(adapter.Ambiguous) > 0 {
			msg = "ambiguous collector data folders: " + strings.Join(adapter.Ambiguous, ", ")
		}
		q.warn(provider + ": " + msg + ", sending the step without collector evidence")
	}
	return batch, err
}

func (j Job) open() bool {
	return j.factory != nil && j.factory.client != nil && !j.factory.client.closed.Load() && (j.expired == nil || !j.expired.Load())
}

func (j Job) observation(step Step) (Observation, error) {
	if step.Visit == 0 {
		step.Visit = 1
	}
	if step.Attempt == 0 {
		step.Attempt = 1
	}
	if !refID.MatchString(j.id) || !refID.MatchString(step.Name) || (step.LaunchID != "" && !refID.MatchString(step.LaunchID)) ||
		step.Visit < 1 || int64(step.Visit) > 1<<53-1 || step.Attempt < 1 || int64(step.Attempt) > 1<<53-1 {
		return Observation{}, errors.New("fancysauce: invalid job, step, attempt or launch")
	}
	stepID := step.Name + "/" + strconv.Itoa(step.Visit)
	if step.ParentStepID != "" && (!validID(step.ParentStepID) || step.ParentStepID == stepID) {
		return Observation{}, errors.New("fancysauce: invalid parent step")
	}
	scope := j.factory.scope
	obs := Observation{
		JobID: j.id, StepID: stepID, ParentStepID: step.ParentStepID,
		Attempt: step.Attempt,
	}
	if h := step.Handoff; h != nil {
		host := deliveryHost(h.Host)
		if !validID(h.IntegrationID) || strings.TrimSpace(h.Host) == "" || !validID(h.ExecutionID) ||
			(host == scope.Host && h.IntegrationID == scope.IntegrationID && h.ExecutionID == j.id) {
			return Observation{}, errors.New("fancysauce: invalid handoff")
		}
		obs.Links = append(obs.Links, Link{Kind: "handoff", IntegrationID: h.IntegrationID, Host: host, ExecutionID: h.ExecutionID})
	}
	return obs, nil
}
