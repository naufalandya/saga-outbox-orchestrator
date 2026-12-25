package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
)

var (
	// ErrOrchestratorFenced is returned when the orchestrator's fencing token is
	// superseded by a newer leader. Crucially, a fenced-off orchestrator aborts
	// immediately WITHOUT running compensating transactions so it cannot undo
	// work owned by the new leader.
	ErrOrchestratorFenced = errors.New("saga: orchestrator fenced by stale token")
	// ErrSimulatedCrash is returned when a chaos test injects a process crash.
	ErrSimulatedCrash = errors.New("saga: simulated orchestrator crash")
	// ErrEmptyDefinition is returned when a saga definition has no steps.
	ErrEmptyDefinition = errors.New("saga: definition must contain at least one step")
)

// StepContext passes durable execution metadata and fencing token to a saga step.
type StepContext struct {
	SagaID       string
	StepName     string
	FencingToken uint64
	Attempt      int
	Input        json.RawMessage
	StepOutputs  map[string]json.RawMessage
}

// Step defines one forward action and its optional compensating action.
type Step struct {
	Name       string
	MaxRetries int
	Execute    func(ctx context.Context, sc StepContext) (json.RawMessage, error)
	Compensate func(ctx context.Context, sc StepContext) error
}

// Definition describes an ordered multi-step saga workflow.
type Definition struct {
	Name  string
	Steps []Step
}

// RunOptions controls optional fault injection (such as mid-saga crash simulation).
type RunOptions struct {
	// CrashAfterStep halts execution with ErrSimulatedCrash immediately after the
	// named forward step is durably journaled as completed (simulating SIGKILL).
	CrashAfterStep string
	// CrashAfterCompensation halts execution with ErrSimulatedCrash immediately
	// after the named step's compensation is durably journaled.
	CrashAfterCompensation string
	// KeepLease skips releasing the coordinator lease on return (useful for
	// simulating a paused worker whose lease will expire).
	KeepLease bool
}

// Result summarizes the outcome of an orchestrator Execute or Resume call.
type Result struct {
	SagaID           string
	Status           Status
	FencingToken     uint64
	ExecutedSteps    []string
	SkippedSteps     []string
	CompensatedSteps []string
	FailedStep       string
	FailureReason    string
	ResumedFromCrash bool
	JournalRecordCnt int
}

// Orchestrator executes durable, fencing-token-bound sagas with automatic reverse
// compensation and crash-resume recovery.
type Orchestrator struct {
	id          string
	journal     *Journal
	coordinator *fencing.LeaseCoordinator
	fencedStore *fencing.FencedStore
	leaseTTL    time.Duration
}

// NewOrchestrator creates an Orchestrator bound to a durable Journal, a
// Kleppmann LeaseCoordinator, and a FencedStore.
func NewOrchestrator(
	orchestratorID string,
	journal *Journal,
	coordinator *fencing.LeaseCoordinator,
	fencedStore *fencing.FencedStore,
	leaseTTL time.Duration,
) *Orchestrator {
	if leaseTTL <= 0 {
		leaseTTL = 30 * time.Second
	}
	return &Orchestrator{
		id:          orchestratorID,
		journal:     journal,
		coordinator: coordinator,
		fencedStore: fencedStore,
		leaseTTL:    leaseTTL,
	}
}

// Execute starts or resumes sagaID by acquiring a fresh lease from the coordinator.
func (o *Orchestrator) Execute(
	ctx context.Context,
	sagaID string,
	def Definition,
	input json.RawMessage,
	opts RunOptions,
) (Result, error) {
	if len(def.Steps) == 0 {
		return Result{}, ErrEmptyDefinition
	}
	resource := leaseResource(sagaID)
	lease, err := o.coordinator.Acquire(resource, o.id, o.leaseTTL)
	if err != nil {
		return Result{}, fmt.Errorf("saga %s: acquire lease: %w", sagaID, err)
	}
	if !opts.KeepLease {
		defer func() {
			_ = o.coordinator.Release(resource, o.id, lease.Token)
		}()
	}
	return o.ExecuteWithLease(ctx, sagaID, lease, def, input, opts)
}

// ExecuteWithLease runs or resumes sagaID using an explicitly supplied fencing lease.
// Useful for failover testing and demonstrating stale-token rejection by zombie instances.
func (o *Orchestrator) ExecuteWithLease(
	ctx context.Context,
	sagaID string,
	lease fencing.Lease,
	def Definition,
	input json.RawMessage,
	opts RunOptions,
) (Result, error) {
	if len(def.Steps) == 0 {
		return Result{}, ErrEmptyDefinition
	}
	scope := leaseResource(sagaID)

	// Fence the storage scope immediately so any older leader with token < lease.Token
	// is rejected before this orchestrator even performs its first step.
	if o.fencedStore != nil {
		if err := o.fencedStore.Fence(scope, lease.Token); err != nil {
			if errors.Is(err, fencing.ErrStaleFencingToken) {
				return Result{
					SagaID:       sagaID,
					FencingToken: lease.Token,
				}, fmt.Errorf("%w: %w", ErrOrchestratorFenced, err)
			}
			return Result{}, err
		}
	}

	state, err := o.journal.Replay(sagaID)
	resumed := true
	if errors.Is(err, ErrSagaNotFound) {
		resumed = false
		if _, err := o.journal.Append(JournalRecord{
			SagaID:       sagaID,
			Kind:         RecordSagaStarted,
			FencingToken: lease.Token,
			Payload:      input,
		}); err != nil {
			return Result{}, err
		}
		state, err = o.journal.Replay(sagaID)
		if err != nil {
			return Result{}, err
		}
	} else if err != nil {
		return Result{}, err
	}

	res := Result{
		SagaID:           sagaID,
		Status:           state.Status,
		FencingToken:     lease.Token,
		ResumedFromCrash: resumed,
		FailedStep:       state.FailedStep,
		FailureReason:    state.FailureReason,
	}

	// Already terminal — idempotent return.
	if state.Status == StatusCompleted || state.Status == StatusCompensated || state.Status == StatusFailed {
		res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
		return res, nil
	}

	effectiveInput := input
	if len(state.Input) > 0 {
		effectiveInput = state.Input
	}

	// If we crashed mid-compensation, jump straight back to completing reverse compensation.
	if state.Status == StatusCompensating {
		return o.runCompensations(ctx, sagaID, lease, def, effectiveInput, state, res, opts)
	}

	// Forward execution phase.
	for _, step := range def.Steps {
		if _, done := state.CompletedSteps[step.Name]; done {
			res.SkippedSteps = append(res.SkippedSteps, step.Name)
			continue
		}

		maxAttempts := max(1, step.MaxRetries+1)
		var (
			stepOut json.RawMessage
			stepErr error
		)

		for attempt := 1; attempt <= maxAttempts; attempt++ {
			if _, err := o.journal.Append(JournalRecord{
				SagaID:       sagaID,
				Kind:         RecordStepStarted,
				StepName:     step.Name,
				FencingToken: lease.Token,
				Attempt:      attempt,
			}); err != nil {
				return res, err
			}

			sc := StepContext{
				SagaID:       sagaID,
				StepName:     step.Name,
				FencingToken: lease.Token,
				Attempt:      attempt,
				Input:        slices.Clone(effectiveInput),
				StepOutputs:  cloneOutputs(state.CompletedSteps),
			}
			stepOut, stepErr = step.Execute(ctx, sc)
			if stepErr == nil {
				break
			}
			// Fenced-off zombie orchestrator MUST abort without compensating!
			if errors.Is(stepErr, fencing.ErrStaleFencingToken) {
				res.Status = state.Status
				res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
				return res, fmt.Errorf("%w: step=%s: %w", ErrOrchestratorFenced, step.Name, stepErr)
			}
			if errors.Is(stepErr, ErrSimulatedCrash) {
				res.Status = StatusRunning
				res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
				return res, stepErr
			}
		}

		if stepErr != nil {
			if _, err := o.journal.Append(JournalRecord{
				SagaID:       sagaID,
				Kind:         RecordStepFailed,
				StepName:     step.Name,
				FencingToken: lease.Token,
				Error:        stepErr.Error(),
			}); err != nil {
				return res, err
			}
			state.Status = StatusCompensating
			state.FailedStep = step.Name
			state.FailureReason = stepErr.Error()
			res.FailedStep = step.Name
			res.FailureReason = stepErr.Error()
			return o.runCompensations(ctx, sagaID, lease, def, effectiveInput, state, res, opts)
		}

		if _, err := o.journal.Append(JournalRecord{
			SagaID:       sagaID,
			Kind:         RecordStepCompleted,
			StepName:     step.Name,
			FencingToken: lease.Token,
			Payload:      stepOut,
		}); err != nil {
			return res, err
		}

		state.CompletedSteps[step.Name] = slices.Clone(stepOut)
		state.CompletedOrder = append(state.CompletedOrder, step.Name)
		res.ExecutedSteps = append(res.ExecutedSteps, step.Name)

		if opts.CrashAfterStep != "" && opts.CrashAfterStep == step.Name {
			res.Status = StatusRunning
			res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
			return res, fmt.Errorf("%w: halted after step %s", ErrSimulatedCrash, step.Name)
		}
	}

	if _, err := o.journal.Append(JournalRecord{
		SagaID:       sagaID,
		Kind:         RecordSagaCompleted,
		FencingToken: lease.Token,
	}); err != nil {
		return res, err
	}

	res.Status = StatusCompleted
	res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
	return res, nil
}

func (o *Orchestrator) runCompensations(
	ctx context.Context,
	sagaID string,
	lease fencing.Lease,
	def Definition,
	input json.RawMessage,
	state *State,
	res Result,
	opts RunOptions,
) (Result, error) {
	stepByName := make(map[string]Step, len(def.Steps))
	for _, s := range def.Steps {
		stepByName[s.Name] = s
	}

	// Execute compensations in strict reverse order of completed steps.
	for i := len(state.CompletedOrder) - 1; i >= 0; i-- {
		stepName := state.CompletedOrder[i]
		if state.CompensatedSteps[stepName] {
			continue
		}
		step, ok := stepByName[stepName]
		if !ok || step.Compensate == nil {
			continue
		}

		maxAttempts := max(1, step.MaxRetries+1)
		var compErr error
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			if _, err := o.journal.Append(JournalRecord{
				SagaID:       sagaID,
				Kind:         RecordCompensationStarted,
				StepName:     stepName,
				FencingToken: lease.Token,
				Attempt:      attempt,
			}); err != nil {
				return res, err
			}

			sc := StepContext{
				SagaID:       sagaID,
				StepName:     stepName,
				FencingToken: lease.Token,
				Attempt:      attempt,
				Input:        slices.Clone(input),
				StepOutputs:  cloneOutputs(state.CompletedSteps),
			}
			compErr = step.Compensate(ctx, sc)
			if compErr == nil {
				break
			}
			if errors.Is(compErr, fencing.ErrStaleFencingToken) {
				res.Status = StatusCompensating
				res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
				return res, fmt.Errorf("%w: compensate=%s: %w", ErrOrchestratorFenced, stepName, compErr)
			}
		}

		if compErr != nil {
			_, _ = o.journal.Append(JournalRecord{
				SagaID:       sagaID,
				Kind:         RecordCompensationFailed,
				StepName:     stepName,
				FencingToken: lease.Token,
				Error:        compErr.Error(),
			})
			_, _ = o.journal.Append(JournalRecord{
				SagaID:       sagaID,
				Kind:         RecordSagaFailed,
				StepName:     stepName,
				FencingToken: lease.Token,
				Error:        compErr.Error(),
			})
			res.Status = StatusFailed
			res.FailureReason = compErr.Error()
			res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
			return res, fmt.Errorf("saga %s: compensation %s failed: %w", sagaID, stepName, compErr)
		}

		if _, err := o.journal.Append(JournalRecord{
			SagaID:       sagaID,
			Kind:         RecordCompensationCompleted,
			StepName:     stepName,
			FencingToken: lease.Token,
		}); err != nil {
			return res, err
		}

		state.CompensatedSteps[stepName] = true
		res.CompensatedSteps = append(res.CompensatedSteps, stepName)

		if opts.CrashAfterCompensation != "" && opts.CrashAfterCompensation == stepName {
			res.Status = StatusCompensating
			res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
			return res, fmt.Errorf("%w: halted after compensating %s", ErrSimulatedCrash, stepName)
		}
	}

	if _, err := o.journal.Append(JournalRecord{
		SagaID:       sagaID,
		Kind:         RecordSagaCompensated,
		FencingToken: lease.Token,
	}); err != nil {
		return res, err
	}

	res.Status = StatusCompensated
	res.JournalRecordCnt = len(o.journal.RecordsFor(sagaID))
	return res, nil
}

func leaseResource(sagaID string) string {
	return "saga:" + sagaID
}

func cloneOutputs(src map[string]json.RawMessage) map[string]json.RawMessage {
	dst := make(map[string]json.RawMessage, len(src))
	for k, v := range src {
		dst[k] = slices.Clone(v)
	}
	return dst
}
