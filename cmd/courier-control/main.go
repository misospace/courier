// Command courier-control is the trusted control pod's entrypoint: the
// native coordinator harness (HARNESS.md §5). It bootstraps the control
// identity, probes the semantic capabilities the harness depends on, and —
// when the required capabilities are healthy — runs the coordinator loop:
// model sessions normalized in trusted control, delegation to the untrusted
// worker over the signed protocol, and the terminal outcome declaration.
// A capability gate failure declares the run NeedsHuman with the redacted
// capability table. There is no silent fallback to the legacy OpenCode shim.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/harness"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/protocol"
	"github.com/misospace/courier/internal/skills"
	"github.com/misospace/courier/internal/topology"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// termination mirrors the operator's terminationMessage contract: the
// phase/result pair must satisfy validTerminationPhaseResult for the exit
// code, and the declared outcome travels in Outcome. ResultKind carries the
// trusted native terminal result kind (#127): the fallback copy of the
// classification when the persisted status write never landed, so an
// infrastructure failure remains distinguishable from a workload failure on
// the fallback channel too.
type termination struct {
	PublishedHead   string                            `json:"published_head,omitempty"`
	Phase           string                            `json:"phase"`
	Result          string                            `json:"result"`
	ExitCode        int32                             `json:"exit_code"`
	Reason          string                            `json:"reason"`
	Outcome         string                            `json:"outcome,omitempty"`
	ResultKind      string                            `json:"result_kind,omitempty"`
	WorkspaceSafety *executor.WorkspaceSafetyEvidence `json:"workspace_safety,omitempty"`
	// Category is the structured diagnostic vocabulary the operator persists
	// verbatim when it is one it knows (TerminalDiagnosticCategory). Only
	// fixed, code-owned strings travel here — never provider response bodies
	// or model text.
	Category string `json:"category,omitempty"`
	// ProviderResetAfterSeconds is the bounded authoritative provider reset
	// hint in seconds, capacity-exhaustion endings only; 0/absent means no
	// hint, so the operator keeps its default cooldown.
	ProviderResetAfterSeconds int64 `json:"provider_reset_after_seconds,omitempty"`
	// Summary is the run's compact usage telemetry (#960): request counts,
	// provider-reported tokens, and the explicit reported-or-unknown spend
	// state, persisted to status.telemetry by the operator. Absent when the
	// run observed no model request.
	Summary *courierv1alpha1.RunTelemetry `json:"summary,omitempty"`
	// Escalation carries the escalation record of an escalated ending
	// (#930): the lane's declared target and the coordinator's bounded
	// brief. The operator stamps the incarnation fence and the instant; the
	// control never claims them.
	Escalation *courierv1alpha1.Escalation `json:"escalation,omitempty"`
	// RebaseRefusal carries the bounded structured refusal for a semantic
	// conflict (#1077); absent on every other ending.
	RebaseRefusal *courierv1alpha1.RebaseRefusalEvidence `json:"rebase_refusal,omitempty"`
}

// Probe retry rounds are bounded infrastructure retries covering a
// dependency that is still starting (the broker pod is created before
// control). They are not run-duration limits: persistent failure after the
// rounds declares NeedsHuman with the capability table.
const (
	probeRetryRounds = 5
)

// probeRetryDelay is the wait between capability-gate re-probe rounds. It is
// a var so the startup-order regressions can shrink it (#730 review): they
// drive the gate through every round.
var probeRetryDelay = 10 * time.Second

// maxTerminationReasonBytes bounds the termination reason. The kubelet caps
// termination message files, and an oversized payload would truncate the
// structured result; the reason carries names, categories, and short
// diagnostics, never full model output. The marshaled line is then
// budgeted against executor.MaxTerminationLineBytes by handoff, so a
// reason that survives boundReason but inflates under JSON escaping is
// still cut by the shared line fit (#210).
const maxTerminationReasonBytes = 1200

// boundReason bounds the reason to maxTerminationReasonBytes, splitting only
// on a rune boundary so the trusted reason remains valid UTF-8. It reuses the
// shared executor.TerminationTruncationSuffix marker so every COURIER_TERMINATION
// producer (this path, the legacy courier-executor, the operator's
// boundedDiagnosticReason) ends the truncated reason on the same bytes.
func boundReason(reason string) string {
	if len(reason) <= maxTerminationReasonBytes {
		return reason
	}
	limit := maxTerminationReasonBytes - len(executor.TerminationTruncationSuffix)
	// Never split a multi-byte rune: back off only over the UTF-8
	// continuation bytes at the cut point.
	for limit > 0 && !utf8.ValidString(reason[:limit]) {
		limit--
	}
	return reason[:limit] + executor.TerminationTruncationSuffix
}

// terminationRedactor builds the trusted redaction policy the termination
// handoff applies to model-authored text (#930): every secret-bearing
// environment value the control process holds is registered, so a credential
// the model quotes into a brief never survives into the handoff line, the
// persisted terminal result, or the source report. It is the same policy the
// legacy executor's reporter registers, scoped to this process's environment.
func terminationRedactor() *courierlog.Redactor {
	red := courierlog.NewRedactor()
	red.RegisterEnvironment(os.Environ())
	return red
}

func main() {
	if err := runArgs(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "courier-control: %v\n", err)
		os.Exit(1)
	}
}

func runArgs(args []string) error {
	flags := flag.NewFlagSet("courier-control", flag.ContinueOnError)
	var probeTimeout time.Duration
	flags.DurationVar(&probeTimeout, "probe-timeout", 2*time.Minute, "per-capability probe bound")
	if err := flags.Parse(args); err != nil {
		return err
	}

	identity, err := loadIdentity()
	if err != nil {
		return err
	}
	// The trusted status reporter is created before the run context is
	// reconstructed: every fail-closed ending below — a malformed declared
	// context policy (#636) or a capability-gate failure — persists its
	// trusted terminal result (#127) through the broker before the process
	// exits, exactly as a run that ends through the coordinator loop does.
	reporter := harness.NewStatusReporter(identity.brokerStatusClient(), identity.controlKubeUID, identity.workerUID, 0)
	invocation, err := executor.InvocationFromEnv(os.Getenv)
	if err != nil {
		// A malformed declared context policy is operator configuration, not
		// infrastructure: a relaunch would re-read the same pod env and fail
		// the same way, so the run declares NeedsHuman instead of
		// crashlooping an unparseable configuration (#636).
		if errors.Is(err, executor.ErrInvalidContextPolicy) {
			return declareNeedsHuman(
				"the lane's declared context policy cannot be reconstructed from the run environment",
				[]harness.Capability{{
					Name: "context-policy", State: harness.StateUnavailable,
					Detail: "COURIER_CONTEXT_JSON is not a valid context policy", Required: true,
				}},
				reporter, identity)
		}
		if errors.Is(err, executor.ErrInvalidRebaseAssist) {
			return declareNeedsHuman(
				"the lane's rebase-assist configuration cannot be reconstructed from the run environment",
				[]harness.Capability{{
					Name: "rebase-assist", State: harness.StateUnavailable,
					Detail: "COURIER_REBASE_ASSIST_* is not a valid rebase-assist declaration", Required: true,
				}},
				reporter, identity)
		}
		return fmt.Errorf("courier-control: run context: %w", err)
	}
	bindings, err := harness.BindRoles(invocation.Roles)
	if err != nil {
		return fmt.Errorf("courier-control: lane roles: %w", err)
	}
	// The lane's declared context policy (#636): the same policy gates the
	// capability probe and budgets the coordinator's sessions, resolved
	// harness-side against the gateway-verified model input limits. A lane
	// that declares no policy converts to the zero policy: no role is
	// gated, no session compacts — the documented unbudgeted legacy
	// behavior, preserved for old invocations and profiles.
	policy := harness.ContextPolicyFromLane(invocation.Context)
	budgetInputs := make(map[string]harness.ContextBudgetInput)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	// The model transport is the lane's declared wire format (#716): the
	// OpenAI-compatible surface or the native Anthropic Messages surface,
	// against the same deployment-configured gateway endpoint. An unknown
	// declared transport fails closed here — a mistyped lane never falls
	// back to a wire format its model does not speak. A mechanical-only
	// rebase never calls a model and needs no gateway; model-assisted
	// resolution and every coordinator session still require one.
	var gateway harness.ModelTransport
	if invocation.Mode != courierv1alpha1.ModeRebase || invocation.RebaseModelAssist {
		gateway, err = harness.NewModelTransport(
			invocation.GatewayTransport,
			os.Getenv(topology.EnvGatewayURL),
			gatewayKey(os.Getenv(topology.EnvGatewayKeyFile)),
			nil,
			// Provider-specific exhaustion codes are deployment configuration:
			// the provider-neutral defaults are extended, never replaced (#320).
			harness.ParseExhaustionSignals(
				os.Getenv("COURIER_MODEL_EXHAUSTION_CODES"),
				os.Getenv("COURIER_MODEL_EXHAUSTION_TYPES"),
			),
		)
		if err != nil {
			return fmt.Errorf("courier-control: model transport: %w", err)
		}
	}

	// The run's model telemetry (#738): one shared emitter serves both the
	// per-request model.call lines and the terminal model.telemetry summary,
	// and the tally tallies every request observation and applied compaction
	// the native harness produces — the capability probe's and the
	// coordinator's sessions' alike — so the summary next to the terminal
	// handoff accounts for the run's whole model spend. Telemetry is
	// observability only: a run without provider-reported usage is tallied
	// with an explicit absence, never a zero.
	modelEvents := courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL")))
	modelTally := harness.NewModelTelemetry(modelRequestSink{
		emitter:    modelEvents,
		stderr:     os.Stderr,
		invocation: invocation,
		runUID:     identity.runUID,
	})

	// The trusted library-documentation adapter (#1255): a fixed
	// endpoint from operator configuration, disabled when unset.
	var libdocsKey string
	if os.Getenv(topology.EnvLibDocsURL) != "" {
		libdocsKey = libDocsKey(os.Getenv(topology.EnvLibDocsKeyFile))
	}
	libdocs, err := harness.ParseLibDocsConfig(
		os.Getenv(topology.EnvLibDocsURL),
		os.Getenv(topology.EnvLibDocsSource),
		libdocsKey,
	)
	if err != nil {
		return fmt.Errorf("courier-control: libdocs configuration: %w", err)
	}

	// The deployment's advisory independent completion check (#935): the
	// mode and decision model rendered into this pod's environment. An
	// unparseable or contradictory declaration is operator configuration
	// that never reached the gate — a relaunch would re-read the same pod
	// env and fail the same way — so the run declares NeedsHuman instead
	// of crashlooping an unparseable configuration, exactly like the
	// malformed context policy above (#636).
	completionAdvisory, err := harness.ParseCompletionAdvisoryConfig(
		os.Getenv(topology.EnvCompletionAdvisoryMode),
		os.Getenv(topology.EnvCompletionAdvisoryModel),
	)
	if err != nil {
		emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), "")
		return declareNeedsHuman(
			"the deployment's completion-advisory configuration cannot be reconstructed from the run environment",
			[]harness.Capability{{
				Name: "completion-advisory", State: harness.StateUnavailable,
				Detail: "COURIER_COMPLETION_ADVISORY_MODE/MODEL is not a valid advisory declaration", Required: false,
			}},
			reporter, identity)
	}

	if invocation.Mode == courierv1alpha1.ModeRebase || invocation.Mode == courierv1alpha1.ModeFixPR {
		result, terminal, preflightErr := processControlPreflight(ctx, controlPreflightDeps{
			Invocation:   invocation,
			Broker:       identity.brokerClient(),
			Forge:        identity.brokerForgeClient(),
			WorkspaceDir: filepath.Join(topology.ControlWorkspacePath, "rebase-preflight"),
			Gateway:      gateway,
			Emitter:      modelEvents,
			Redactor:     terminationRedactor(),
		})
		if preflightErr != nil {
			emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), "")
			return declare(failedResult("trusted rebase pre-flight failed: "+preflightErr.Error()), invocation, reporter, identity, modelTally.Summary())
		}
		if terminal {
			emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), "")
			return declare(result, invocation, reporter, identity, modelTally.Summary())
		}
		if invocation.Mode == courierv1alpha1.ModeRebase {
			emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), "")
			return declare(failedResult("the rebase pre-flight did not produce a terminal outcome"), invocation, reporter, identity, modelTally.Summary())
		}
	}

	// The trusted non-model startup phase (#730 review): the publication
	// engine, the run's skill view, and the model-surface provenance digest —
	// computed from the production assembly and durably persisted through the
	// broker's trusted status path — all before the capability gate can issue
	// its first model request. The digest needs the skill view first: whether
	// the skill tool is wired is a surface fact the tool builders encode. A
	// run whose provenance never landed issues zero model requests — the
	// gate's capability probes included.
	work, gateFail, err := prepareModelWork(modelWorkDeps{
		ctx:          ctx,
		identity:     identity,
		reporter:     reporter,
		bindings:     bindings,
		invocation:   invocation,
		policy:       policy,
		gateway:      gateway,
		emitter:      modelEvents,
		tally:        modelTally,
		budgetInputs: budgetInputs,
		probeTimeout: probeTimeout,
		libdocs:      libdocs,
	})
	if err != nil {
		// A skill-load failure is operator-authored run configuration that
		// never reached the gate (#659): it declares NeedsHuman with the
		// skills capability. No model request has been issued.
		var skillsErr *skillLoadError
		if errors.As(err, &skillsErr) {
			emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), "")
			return declareNeedsHuman(skillsErr.reason(), []harness.Capability{skillsErr.capability()}, reporter, identity)
		}
		emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), "")
		return err
	}
	if gateFail != nil {
		// The digest is already durable here: every later telemetry line
		// carries the surface identity that explains the gate's probe spend
		// (#730 review).
		if gateFail.exhausted {
			emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), work.surface.Digest)
			return declareBlockedExternal(gateFail.reason, gateFail.caps, reporter, identity)
		}
		emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), work.surface.Digest)
		return declareNeedsHuman(gateFail.reason, gateFail.caps, reporter, identity)
	}

	// The coordinator loop. It is interrupted by pod termination (context)
	// and, when the lane declares one (#901), by the run's coordination
	// budget — a declared wall-clock and tool-call bound, not a
	// deployment-imposed run limit.
	//
	// The status reporter is the harness's only path to the run's status: it
	// asks the broker's trusted status listener, which alone holds the
	// status-write identity (§6). Earned heartbeats and dispatch evidence
	// travel through it; the worker has no path to any of it.
	if err := reporter.ReconcileOperations(ctx); err != nil {
		// Best-effort hygiene: a fresh process holds no in-flight operations,
		// and stale entries are ignored by the operator's validity rules. A
		// broker that refuses status writes fails closed at the first
		// persist-before-dispatch instead.
		fmt.Printf("active-operation reconcile failed (continuing): %v\n", err)
	}
	coordinator, err := harness.NewCoordinator(harness.CoordinatorConfig{
		Transport: gateway,
		Bindings:  bindings,
		Worker:    identity.delegator(),
		Forge:     identity.brokerForgeClient(),
		Snapshot:  work.engine.PrepareSnapshot,
		Publisher: work.engine,
		Activity:  reporter,
		Status:    reporter,
		// The budget inputs the gate verified (#636), resolved once here by
		// NewCoordinator — the same declared-plus-verified values the
		// capability table reported.
		ContextBudgets: budgetInputs,
		// The lane's declared reasoning-effort policy (#1213), resolved once
		// here by NewCoordinator into the per-role levels the sessions
		// carry. A lane that declares no policy resolves nothing, and every
		// request is exactly as it is today.
		Reasoning: harness.ReasoningPolicyFromLane(invocation.Reasoning),
		// Operator soft-stop (#238): the control request arrives only
		// through the broker's trusted listener, fenced to this exact
		// incarnation, and is acknowledged durably through the same
		// trusted status path before the stop latch flips.
		Control:             harness.NewControlWatcher(identity.brokerStatusClient(), reporter),
		WorkRefBeyondAnchor: work.engine.WorkRefBeyondAnchor,
		CapacityWorkspaceSafety: func(ctx context.Context) (executor.WorkspaceSafetyEvidence, error) {
			evidence, err := work.engine.CapacityWorkspaceSafety(ctx)
			// The integration checkout uses a private branch; the broker's pinned
			// publication destination is the run branch from trusted invocation.
			evidence.Branch = invocation.Branch
			return evidence, err
		},
		// The lane's declared coordination budget (#901): the total
		// tool-call ceiling and wall-clock bound the coordinator loop
		// enforces, converted from the pinned COURIER_BUDGET_JSON
		// declarations. Absent, the run enforces nothing.
		Budget: harness.BudgetPolicyFromLane(invocation.Budget),
		Compactions: compactionSink{
			emitter:    courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL"))),
			stderr:     os.Stderr,
			invocation: invocation,
		},
		BudgetExhausted: budgetSink{
			emitter:    courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL"))),
			stderr:     os.Stderr,
			invocation: invocation,
		},
		// The near-limit half of the same seam (#901): one
		// session.budget_warning line per axis at the warning share of the
		// declared bound, so the log shows the run approaching its ceiling.
		BudgetNearLimit: budgetSink{
			emitter:    courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL"))),
			stderr:     os.Stderr,
			invocation: invocation,
		},
		// The run's model telemetry (#738): the sessions it opens report each
		// request attempt through it and their applied compactions chain its
		// tally beside the primary compaction sink, so the terminal
		// model.telemetry summary accounts for the whole run's model spend.
		Telemetry: modelTally,
		BootstrapReceipts: bootstrapReceiptSink{
			emitter:    courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL"))),
			stderr:     os.Stderr,
			invocation: invocation,
		},
		Skills: work.skills,
		// The trusted library-documentation adapter (#1255): nil or
		// disabled is the unchanged baseline; an enabled config wires
		// the fixed-endpoint fetcher into the coordinator and, through
		// prepareModelWork, into the model-surface assembly.
		LibDocs: work.libdocs,
		// The deployment's advisory independent completion check (#935):
		// nil or mode off is the disabled baseline; observe and act wire
		// the bounded judge through the same gateway, and the check's one
		// event per evaluation rides the structured event log.
		CompletionAdvisory: completionAdvisory,
		CompletionAdvisoryTelemetry: completionAdvisorySink{
			emitter:    courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL"))),
			stderr:     os.Stderr,
			invocation: invocation,
		},
	})
	if err != nil {
		// A coordinator that failed construction already made its gate's
		// probe requests, and the surface identity that explains them is
		// durable (#730 review): the summary is emitted before the failure
		// returns, on the same best-effort terms as every other exit (#738).
		emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), work.surface.Digest)
		return fmt.Errorf("courier-control: %w", err)
	}

	result := coordinator.Run(ctx, invocation)
	emitModelTelemetry(modelEvents, invocation, identity.runUID, modelTally.Summary(), work.surface.Digest)
	// The coordination-budget consumption (#901): one run.budget line on
	// every finished run whose lane declared a budget, so operators see how
	// close the run came to its ceilings without reading the terminal
	// result. A non-declaring run emits nothing.
	if consumption, declared := coordinator.BudgetConsumption(); declared {
		emitRunBudget(modelEvents, invocation, consumption)
	}
	return declare(result, invocation, reporter, identity, modelTally.Summary())
}

// modelWorkDeps carries what the pre-model startup phase needs: the run's
// trusted identity and status reporter, the resolved bindings and invocation
// the digest assembles from, and the model boundary the capability gate
// probes through.
type modelWorkDeps struct {
	ctx          context.Context
	identity     *controlIdentity
	reporter     *harness.StatusReporter
	bindings     harness.Bindings
	invocation   executor.Invocation
	policy       harness.ContextPolicy
	gateway      harness.ModelTransport
	emitter      *courierlog.Emitter
	tally        *harness.ModelTelemetry
	budgetInputs map[string]harness.ContextBudgetInput
	probeTimeout time.Duration
	libdocs      *harness.LibDocsConfig
}

// modelWork is the prepared pre-model state the coordinator loop consumes:
// the final capability table, the run's loaded skill view, the publication
// engine, and the persisted model-surface provenance.
type modelWork struct {
	caps    []harness.Capability
	skills  *harness.SkillSet
	engine  *harness.PublicationEngine
	surface *harness.ModelSurface
	libdocs *harness.LibDocsConfig
}

// gateFailure is a capability gate that will not pass: the reason it stopped,
// the final capability table, and whether the failure is a confirmed
// provider allowance exhaustion — a blocked-external ending the source
// re-offers once capacity returns (#320). The caller owns the declare,
// because the declare path exits the process.
type gateFailure struct {
	reason    string
	caps      []harness.Capability
	exhausted bool
}

// prepareModelWork runs the trusted non-model startup phase and the
// capability gate in the order the model-surface contract requires (#730
// review): the publication engine, the run's skill view, and the
// model-surface provenance digest — computed from the production assembly,
// the same tool builders and bindings the coordinator's sessions declare
// through, and durably persisted through the broker's trusted status path —
// all before any capability probe can issue a model request. A run whose
// provenance never landed fails closed with zero model requests issued, the
// gate's probes included. Engine, skill-load, assembly, and persistence
// failures return as errors; a gate that will not pass returns as the
// *gateFailure the caller declares, alongside the prepared work — the digest
// is already durable by then, so every later telemetry line carries it.
func prepareModelWork(deps modelWorkDeps) (*modelWork, *gateFailure, error) {
	// The trusted integration tree and publication engine (#125): the tree
	// lives in the control pod's private workspace, is seeded from the
	// broker's live observation, and owns the one-commit-per-brief cadence.
	// The scope is the operator-resolved path policy; absent an operator
	// resolution the whole repository is in scope — there are no default
	// path filters.
	integrator := harness.NewIntegrator(
		filepath.Join(topology.ControlWorkspacePath, "integration"), nil)
	engine, err := harness.NewPublicationEngine(deps.identity.brokerClient(), integrator)
	if err != nil {
		// No model request has been issued: the provenance phase and the
		// gate have not run (#730 review). The summary is emitted before the
		// failure returns, on the same best-effort terms as every other exit
		// (#738).
		emitModelTelemetry(deps.emitter, deps.invocation, deps.identity.runUID, deps.tally.Summary(), "")
		return nil, nil, fmt.Errorf("courier-control: publication engine: %w", err)
	}

	// Skill loading (#659): a pinned run resolves and verifies its pinned
	// skill identities against the deployment-mounted bundle config before
	// any model work starts. Missing, drifted, or oversized content is a
	// clear pre-model failure — never an omitted skill — and the loaded
	// identities are the only skill view every harness role sees for this
	// incarnation. A seed failure for repository-local discovery is
	// infrastructure the relaunch owns. The view loads before the surface
	// assembly: whether the skill tool is wired is a surface fact the tool
	// builders encode (#730 review).
	skillSet, err := loadRunSkills(deps.ctx, deps.invocation, engine)
	if err != nil {
		// No model request has been issued. The caller declares the
		// skills-capability NeedsHuman, because the declare path exits the
		// process.
		emitModelTelemetry(deps.emitter, deps.invocation, deps.identity.runUID, deps.tally.Summary(), "")
		return nil, nil, fmt.Errorf("courier-control: skills: %w", err)
	}

	// The run's model-surface provenance digest (#730): computed from the
	// production assembly and persisted through the broker's trusted status
	// path before any capability probe can issue a model request (#730
	// review). The persist-before-execution contract is the same one
	// dispatch evidence rides: a run whose provenance never landed durably
	// does not run a model — and its probe spend never exists without the
	// durable surface identity that explains it. A computation or
	// persistence failure is an infrastructure failure the relaunch owns,
	// bounded by the crashloop backstop. Forge reads use the run's authenticated
	// broker client, the same seam the coordinator receives.
	forgeClient := deps.identity.brokerForgeClient()
	surface, err := harness.AssembleModelSurface(deps.bindings, forgeClient, skillSet, harness.ModelSurfaceInputs{
		GatewayTransport: deps.invocation.GatewayTransport,
		LaneFraming:      deps.invocation.Framing,
		ContextPolicy:    deps.invocation.Context,
		SkillsJSON:       deps.invocation.Skills,
		CriteriaJSON:     deps.invocation.Criteria,
		Mode:             deps.invocation.Mode,
		Escalation:       deps.invocation.Escalation,
		LibDocs:          deps.libdocs != nil && deps.libdocs.Enabled,
	})
	if err != nil {
		emitModelTelemetry(deps.emitter, deps.invocation, deps.identity.runUID, deps.tally.Summary(), "")
		return nil, nil, fmt.Errorf("courier-control: model-surface provenance: %w", err)
	}
	emitRunSurface(deps.emitter, deps.invocation, surface)
	if err := deps.reporter.ModelSurface(deps.ctx, surface.SchemaVersion, surface.Digest); err != nil {
		emitModelTelemetry(deps.emitter, deps.invocation, deps.identity.runUID, deps.tally.Summary(), "")
		return nil, nil, fmt.Errorf("courier-control: persist model-surface provenance: %w", err)
	}

	// Startup capability health (§5): every semantic capability the harness
	// depends on is probed and named. Required and unavailable fails closed
	// before any model work starts; optional capabilities proceed degraded.
	// Transient probe failures (a broker pod still starting, one gateway
	// hiccup) are re-probed for bounded rounds before declaring, so a
	// slow-to-start dependency does not park the run with a human. The gate
	// runs after the digest is durable: its model probes are model requests
	// the surface identity must already explain (#730 review).
	gate := harness.ProbeDeps{
		Transport:          deps.gateway,
		Bindings:           deps.bindings,
		Broker:             deps.identity.brokerProber(),
		Mode:               string(deps.invocation.Mode),
		PublicationPresent: true, // the publisher is wired above (#125)
		SnapshotPresent:    true, // the snapshot provider is wired above (#125)
		Context:            deps.policy,
		// The probe records each declared role's resolution input — declared
		// policy plus the gateway-verified limit — and those inputs feed
		// CoordinatorConfig.ContextBudgets verbatim (#636), so the sessions
		// the coordinator opens execute under exactly the limits this gate
		// verified; there is no second gateway read that could disagree with
		// the one that decided capability health. The retry loop overwrites
		// per role, so after the gate passes the map holds the passing
		// round's inputs for every declared role.
		OnContextBudget: func(role string, input harness.ContextBudgetInput) {
			deps.budgetInputs[role] = input
		},
		ProbeWorker: func(probeCtx context.Context) harness.Capability {
			return deps.identity.probeWorker(probeCtx)
		},
		ModelProbe: func(probeCtx context.Context, model string) ([]harness.Event, error) {
			return probeModel(probeCtx, deps.gateway, model)
		},
		// The gate's model spend rides the run's model telemetry: one probe
		// observation per unique bound model (#738).
		Requests: deps.tally,
	}
	var caps []harness.Capability
	for attempt := 0; ; attempt++ {
		probeCtx, cancelProbe := context.WithTimeout(deps.ctx, deps.probeTimeout)
		caps = harness.ProbeCapabilities(probeCtx, gate)
		cancelProbe()
		_, err := harness.Gate(caps)
		if err == nil {
			break
		}
		reason, retryable := classifyGateFailure(err)
		if !retryable || attempt >= probeRetryRounds {
			// A confirmed provider allowance exhaustion is a recoverable
			// resource-availability condition, not a human decision: a
			// blocked-external ending so the source re-offers the work once
			// capacity returns (#320). The caller declares it.
			work := &modelWork{caps: caps, skills: skillSet, engine: engine, surface: surface, libdocs: deps.libdocs}
			if exhaustedGate(err) {
				return work, &gateFailure{reason: reason, caps: caps, exhausted: true}, nil
			}
			return work, &gateFailure{reason: reason, caps: caps}, nil
		}
		fmt.Printf("transient capability failure, re-probing: %s\n", reason)
		select {
		case <-deps.ctx.Done():
			return &modelWork{caps: caps, skills: skillSet, engine: engine, surface: surface, libdocs: deps.libdocs},
				&gateFailure{reason: reason, caps: caps}, nil
		case <-time.After(probeRetryDelay):
		}
	}
	fmt.Printf("capability health: %s\n", mustJSON(caps))
	return &modelWork{caps: caps, skills: skillSet, engine: engine, surface: surface, libdocs: deps.libdocs}, nil, nil
}

// classifyGateFailure decides, for a harness.Gate failure, the reason the
// probe loop declares when it stops and whether a re-probe round may run.
// harness.Gate returns a *GateError today, but a non-GateError must still
// fail closed: it declares with the gate-failure error itself, so a change
// to that contract cannot nil-deref the declare path.
func classifyGateFailure(err error) (reason string, retryable bool) {
	var gateErr *harness.GateError
	if !errors.As(err, &gateErr) {
		return fmt.Sprintf("capability gate failed: %v", err), false
	}
	return gateErr.Error(), gateErr.AllRetryable()
}

// exhaustedGate reports whether a gate failure is a confirmed provider
// allowance exhaustion. Such a failure is recoverable and must declare a
// blocked-external ending rather than NeedsHuman (#320).
func exhaustedGate(err error) bool {
	var gateErr *harness.GateError
	return errors.As(err, &gateErr) && gateErr.Exhausted()
}

// emitModelTelemetry records the run's model-telemetry summary (#738) on the
// structured event log: one model.telemetry line carrying the request
// tallies by class and by role/model cell, the split between provider-
// reported and missing usage, the token sums the provider reported, the
// peaks, and the compaction account. The provider's token fields appear only
// when some provider reported usage — a run with no reported usage carries
// the counts that are always known, never zero token sums that could read as
// a free run. modelSurface, when non-empty, is the run's model-surface
// provenance digest (#730): the digest string only, so the run's model spend
// and the model-visible contract that produced it correlate in one line. The
// event is Verbose so the summary reaches the log store at
// info level on every finished run, like run.summary. Emission is
// best-effort: a dropped event is noted on stderr and the run continues.
func emitModelTelemetry(emitter *courierlog.Emitter, invocation executor.Invocation, runUID string, summary harness.ModelTelemetrySummary, modelSurface string) {
	cells := make([]map[string]any, 0, len(summary.ByRoleModel))
	for _, cell := range summary.ByRoleModel {
		cells = append(cells, map[string]any{
			"role":           cell.Role,
			"model":          cell.Model,
			"requests":       cell.Requests,
			"retries":        cell.Retries,
			"usage_reported": cell.UsageReported,
			"usage_missing":  cell.UsageMissing,
		})
	}
	detail := map[string]any{
		"requests":                    summary.TotalRequests,
		"probe_requests":              summary.ProbeRequests,
		"work_requests":               summary.WorkRequests,
		"retries":                     summary.Retries,
		"by_role_model":               cells,
		"usage_reported":              summary.UsageReported,
		"usage_missing":               summary.UsageMissing,
		"spend_reported":              summary.SpendReported,
		"spend_unknown":               summary.SpendUnknown,
		"max_estimated_prompt_tokens": summary.MaxEstimatedPromptTokens,
		"compactions":                 summary.Compactions,
		"compactions_net_saved":       summary.CompactionsNetSaved,
		"last_compaction_before":      summary.LastCompactionBefore,
		"last_compaction_after":       summary.LastCompactionAfter,
	}
	if modelSurface != "" {
		detail["model_surface"] = modelSurface
	}
	if summary.UsageReported > 0 {
		detail["input_tokens"] = summary.InputTokens
		detail["output_tokens"] = summary.OutputTokens
		detail["cache_read_tokens"] = summary.CacheReadTokens
		detail["cache_write_tokens"] = summary.CacheWriteTokens
		detail["max_input_tokens"] = summary.MaxInputTokens
	}
	// Spend rides only when the gateway named it: an all-unknown run says so
	// through spend_unknown, never through a zero sum (#960).
	if summary.SpendReported > 0 {
		detail["spend_usd"] = summary.SpendUSD
	}
	// No status: like session.compacted, the summary is observability, never
	// a liveness or completion claim about the run.
	err := emitter.Emit(courierlog.Event{
		Type:    courierlog.EventModelTelemetry,
		RunID:   invocation.RunName,
		Repo:    invocation.Repo,
		Ref:     invocation.Ref,
		Mode:    string(invocation.Mode),
		Lane:    invocation.Lane,
		RunUID:  runUID,
		Detail:  detail,
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "courier-control: dropped %s event: %v\n", courierlog.EventModelTelemetry, err)
	}
}

// emitRunBudget records the finished run's coordination-budget consumption
// (#901) on the structured event log: tool calls reserved against the
// declared ceiling, elapsed seconds against the declared wall clock, and
// whether (and on which axis) the budget tripped. Emitted once per finished
// run whose lane declared a budget, next to model.telemetry; a run with no
// declared budget has nothing to report. No status: the consumption is
// observability, never a liveness or completion claim. Emission is
// best-effort: a dropped event is noted on stderr and the run continues.
func emitRunBudget(emitter *courierlog.Emitter, invocation executor.Invocation, consumption harness.BudgetConsumption) {
	detail := map[string]any{
		"tool_calls": consumption.ToolCalls,
		"tripped":    consumption.Tripped,
	}
	if consumption.MaxToolCalls > 0 {
		detail["max_tool_calls"] = consumption.MaxToolCalls
	}
	if consumption.WallClockSeconds > 0 {
		detail["elapsed_seconds"] = consumption.ElapsedSeconds
		detail["wall_clock_seconds"] = consumption.WallClockSeconds
	}
	if consumption.TripAxis != "" {
		detail["trip_axis"] = consumption.TripAxis
	}
	err := emitter.Emit(courierlog.Event{
		Type:    courierlog.EventRunBudget,
		RunID:   invocation.RunName,
		Repo:    invocation.Repo,
		Ref:     invocation.Ref,
		Mode:    string(invocation.Mode),
		Detail:  detail,
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "courier-control: dropped %s event: %v\n", courierlog.EventRunBudget, err)
	}
}

// emitRunSurface records the run's model-surface provenance (#730) on the
// structured event log: one run.surface line carrying the schema version,
// the digest, and the canonical encoding that produced the digest — the
// input identities, carried as names and digests only. Prompt bodies, skill
// instruction bodies, model output, workspace contents, and secret material
// are never part of the encoding, so emitting it whole exposes nothing the
// digest does not already name. The event is Verbose so the identities reach
// the log store at info level on every finished run that computed them, like
// run.summary. Emission is best-effort: a dropped event is noted on stderr
// and the run continues.
func emitRunSurface(emitter *courierlog.Emitter, invocation executor.Invocation, surface *harness.ModelSurface) {
	err := emitter.Emit(courierlog.Event{
		Type:  courierlog.EventRunSurface,
		RunID: invocation.RunName,
		Repo:  invocation.Repo,
		Ref:   invocation.Ref,
		Mode:  string(invocation.Mode),
		// No status: like model.telemetry, the provenance is observability,
		// never a liveness or completion claim about the run.
		Detail: map[string]any{
			"schema_version": surface.SchemaVersion,
			"digest":         surface.Digest,
			"encoding":       json.RawMessage(surface.Encoding),
		},
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "courier-control: dropped %s event: %v\n", courierlog.EventRunSurface, err)
	}
}

// declare maps the harness result onto the operator's exit contract:
// changes exits 0 (Verifying), no_change_needed exits 3 (AwaitingReview),
// needs_decision and blocked_external exit 2 (NeedsHuman), and an
// infrastructure failure or undeclared ending exits 1 so the operator's
// relaunch and crashloop backstop own the recovery. Before the process
// exits, the trusted terminal result is persisted through the run's broker
// status path (#127): the exit code alone is never the classification, and
// the persisted result is the durable intent the operator classifies from —
// the termination handoff below is the fallback channel for a write that
// never landed.
func declare(result executor.HarnessResult, invocation executor.Invocation, reporter *harness.StatusReporter, identity *controlIdentity, summary harness.ModelTelemetrySummary) error {
	payload := terminationFor(result, executor.EscalationTarget(invocation.Escalation))
	payload.Summary = runTelemetryFrom(summary)
	persistTerminalResult(payload, noChangeProposalFor(invocation.Mode, result), reporter, identity)
	return handoff(payload)
}

// runTelemetryFrom folds the harness model-telemetry snapshot into the compact
// status form (#960); ModelCalls counts completed work turns, with the gate's
// probes and transport-rejected requests staying in the model.telemetry log split.
func runTelemetryFrom(summary harness.ModelTelemetrySummary) *courierv1alpha1.RunTelemetry {
	if summary.TotalRequests == 0 {
		return nil
	}
	telemetry := &courierv1alpha1.RunTelemetry{ModelCalls: summary.CompletedWorkRequests}
	if summary.UsageReported > 0 {
		telemetry.Tokens = &courierv1alpha1.TokenUsage{
			Input:      summary.InputTokens,
			Output:     summary.OutputTokens,
			CacheRead:  summary.CacheReadTokens,
			CacheWrite: summary.CacheWriteTokens,
			Total:      summary.TokenTotal,
		}
	}
	// SpendUnknown counts every unpriced request, so every run lands in exactly one spend state.
	switch {
	case summary.SpendReported == 0:
		telemetry.SpendState = courierv1alpha1.SpendStateUnknown
	case summary.SpendUnknown == 0:
		telemetry.SpendState = courierv1alpha1.SpendStateReported
		telemetry.SpendUSD = strconv.FormatFloat(summary.SpendUSD, 'f', -1, 64)
	default:
		telemetry.SpendState = courierv1alpha1.SpendStatePartial
		telemetry.SpendUSD = strconv.FormatFloat(summary.SpendUSD, 'f', -1, 64)
	}
	return telemetry
}

// noChangeProposalFor gates the grounded close proposal (#720): durable only
// for a resolve-issue no-change ending; every other mode or kind writes
// nothing new, and the proposal never travels without its matching result.
func noChangeProposalFor(mode courierv1alpha1.Mode, result executor.HarnessResult) *courierv1alpha1.NoChangeClose {
	if mode != courierv1alpha1.ModeResolveIssue || result.Kind != courierv1alpha1.NativeResultNoChange {
		return nil
	}
	return result.NoChange
}

// persistTerminalResult writes the trusted native terminal result through
// the broker's status path before process exit (#127). The durable reason is
// the code-owned label derived from the result kind (NativeResultReason) —
// never the termination handoff's reason, which may carry the coordinator's
// declared evidence, question, or missing-dependency text (model data) for
// the kubelet handoff and the source report. Keeping the two channels apart
// is the trust boundary: model-authored text never lands on durable status —
// the redacted escalation brief (#930) is the one documented exception, and
// it rides the same fenced write as the result it belongs to.
// The write is bounded and runs on a context that survives the caller's
// cancellation so a SIGTERM'd exit still records durable intent; a failure
// is reported on stderr and the exit proceeds — the operator then falls back
// to the termination handoff, and the absence of a persisted result never
// grants trust.
func persistTerminalResult(payload termination, noChange *courierv1alpha1.NoChangeClose, reporter *harness.StatusReporter, identity *controlIdentity) {
	if reporter == nil || identity == nil || payload.ResultKind == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), terminalResultWriteTimeout)
	defer cancel()
	result := courierv1alpha1.NativeResult{
		PublishedHead:     payload.PublishedHead,
		Kind:              courierv1alpha1.NativeResultKind(payload.ResultKind),
		Reason:            courierv1alpha1.NativeResultReason(courierv1alpha1.NativeResultKind(payload.ResultKind)),
		CoordinatorPodUID: identity.controlKubeUID,
		At:                metav1.NewTime(clockNow()),
	}
	// The proposal rides the same fenced write as the result, stamped with
	// the same incarnation UID and instant (#720): the operator trusts the
	// conclusion only from the coordinator pod whose termination carries the
	// same identity as the evidence.
	if noChange != nil {
		noChange = noChange.DeepCopy()
		noChange.CoordinatorPodUID = identity.controlKubeUID
		noChange.At = metav1.NewTime(clockNow())
	}
	// The escalated ending's bounded brief rides the same fenced write
	// (#930): the record passed the trusted redactor when the handoff was
	// built, and a handoff that never lands must not lose the record. The
	// control forges the fence and the instant on its own copy — the
	// handoff line keeps the record unstamped for the operator.
	var escalation *courierv1alpha1.Escalation
	if payload.Escalation != nil {
		escalation = payload.Escalation.DeepCopy()
		escalation.CoordinatorPodUID = identity.controlKubeUID
		escalation.At = metav1.NewTime(clockNow())
	}
	if err := reporter.TerminalResult(ctx, result, noChange, escalation); err != nil {
		fmt.Fprintf(os.Stderr, "courier-control: trusted terminal result was not persisted: %v\n", err)
	}
}

// terminalResultWriteTimeout bounds the pre-exit terminal-result write. It
// is an availability bound on one durable write, not a work limit.
const terminalResultWriteTimeout = 15 * time.Second

// clockNow is the time source for the terminal result's At stamp, a var so
// tests can pin it.
var clockNow = time.Now

// compactionSink adapts the harness's applied-compaction telemetry onto the
// run's structured event log (#243): one session.compacted line carrying
// the role, its bound model, and the before/after/net/digested token counts.
//
// It sets no Status. Compaction is observability — an operator watching
// session.compacted lines understands a run's context behavior from run
// telemetry instead of inferring it from gateway failover — and a
// compaction is never a liveness or completion claim, so it must never
// touch the status vocabulary. Detail is Verbose so the counts reach the log
// store at info level, matching run.summary. Emission is best-effort: a
// dropped event is noted on stderr and the run continues, because losing an
// observability line must never change what the harness does next.
type compactionSink struct {
	emitter    *courierlog.Emitter
	stderr     io.Writer
	invocation executor.Invocation
}

// SessionCompacted implements harness.CompactionSink.
func (s compactionSink) SessionCompacted(event harness.CompactEvent) {
	err := s.emitter.Emit(courierlog.Event{
		Type:    courierlog.EventSessionCompacted,
		RunID:   s.invocation.RunName,
		Repo:    s.invocation.Repo,
		Ref:     s.invocation.Ref,
		Mode:    string(s.invocation.Mode),
		Role:    event.Role,
		Model:   event.Model,
		Detail:  map[string]any{"before": event.Before, "after": event.After, "reclaimed": event.NetSaved, "digested": event.DigestedTokens},
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(s.stderr, "courier-control: dropped %s event: %v\n", courierlog.EventSessionCompacted, err)
	}
}

// budgetSink adapts the harness's coordination-budget seams (#901) onto the
// run's structured event log: one session.budget_exhausted line carrying the
// exhausted axis, the observed count, the declared limit, and the role whose
// boundary tripped it, and at most one session.budget_warning line per axis
// carrying the same shape at the warning share of that axis's bound.
//
// It sets no Status: like session.compacted, the trip and the warning are
// observability, never a liveness or completion claim, and the
// budget_exhausted terminal result remains the classification surface.
// Detail is Verbose so the counts reach the log store at info level.
// Emission is best-effort: a dropped event is noted on stderr and the run
// continues.
type budgetSink struct {
	emitter    *courierlog.Emitter
	stderr     io.Writer
	invocation executor.Invocation
}

// BudgetExhausted implements harness.BudgetExhaustSink.
func (s budgetSink) BudgetExhausted(event harness.BudgetExhaustedEvent) {
	err := s.emitter.Emit(courierlog.Event{
		Type:  courierlog.EventSessionBudgetExhausted,
		RunID: s.invocation.RunName,
		Repo:  s.invocation.Repo,
		Ref:   s.invocation.Ref,
		Mode:  string(s.invocation.Mode),
		Role:  event.Role,
		Detail: map[string]any{
			"budget": event.Axis,
			"count":  event.Count,
			"limit":  event.Limit,
		},
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(s.stderr, "courier-control: dropped %s event: %v\n", courierlog.EventSessionBudgetExhausted, err)
	}
}

// BudgetNearLimit implements harness.BudgetWarningSink: the same line shape
// under the warning event type, so an operator sees a run approaching its
// ceiling before the trip line says it bound.
func (s budgetSink) BudgetNearLimit(event harness.BudgetWarningEvent) {
	err := s.emitter.Emit(courierlog.Event{
		Type:  courierlog.EventSessionBudgetWarning,
		RunID: s.invocation.RunName,
		Repo:  s.invocation.Repo,
		Ref:   s.invocation.Ref,
		Mode:  string(s.invocation.Mode),
		Role:  event.Role,
		Detail: map[string]any{
			"budget": event.Axis,
			"count":  event.Count,
			"limit":  event.Limit,
		},
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(s.stderr, "courier-control: dropped %s event: %v\n", courierlog.EventSessionBudgetWarning, err)
	}
}

// completionAdvisorySink adapts the harness's advisory completion check
// telemetry (#935) onto the run's structured event log: one
// run.completion_advisory line per evaluation. The judge's reason is
// model-authored text and rides only as bounded, redacted detail, never a
// status claim; a degraded evaluation sets Status to error, a fact about the
// advisory path, never a run-status claim.
type completionAdvisorySink struct {
	emitter    *courierlog.Emitter
	stderr     io.Writer
	invocation executor.Invocation
}

// CompletionAdvisoryObserved implements harness.CompletionAdvisorySink.
func (s completionAdvisorySink) CompletionAdvisoryObserved(event harness.CompletionAdvisoryEvent) {
	status := courierlog.StatusOK
	if event.Outcome == harness.AdvisoryOutcomeDegraded {
		status = courierlog.StatusError
	}
	detail := map[string]any{
		"mode":     event.Mode,
		"outcome":  event.Outcome,
		"trigger":  event.Trigger,
		"model":    event.Model,
		"advisory": event.AdvisoryNumber,
	}
	if event.Verdict != "" {
		detail["verdict"] = event.Verdict
	}
	if event.Reason != "" {
		detail["reason"] = event.Reason
	}
	if event.ElapsedMillis > 0 {
		detail["elapsed_ms"] = event.ElapsedMillis
	}
	detail["usage_reported"] = event.Usage != nil
	if event.Usage != nil {
		detail["input_tokens"] = event.Usage.InputTokens
		detail["output_tokens"] = event.Usage.OutputTokens
	}
	err := s.emitter.Emit(courierlog.Event{
		Type:    courierlog.EventCompletionAdvisory,
		RunID:   s.invocation.RunName,
		Repo:    s.invocation.Repo,
		Ref:     s.invocation.Ref,
		Mode:    string(s.invocation.Mode),
		Status:  status,
		Detail:  detail,
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(s.stderr, "courier-control: dropped %s event: %v\n", courierlog.EventCompletionAdvisory, err)
	}
}

// modelRequestSink adapts the harness's per-request model telemetry (#738)
// onto the run's structured event log: one model.call line per model request
// the native harness sent — a capability-gate probe or a session turn
// attempt, retries included — carrying the role, its bound model, the
// attempt number, and the usage the provider reported when it did.
//
// A failed request sets Status to error: the attempt is a fact about the
// provider, reported alongside the capability table's own vocabulary, never
// a run-status claim. When the provider reported no usage, the detail says
// so (usage_reported false) and carries no token counts: an absence is
// recorded as an absence, never a zero. Detail is Verbose so the counts
// reach the log store at info level. Emission is best-effort: a dropped
// event is noted on stderr and the run continues.
type modelRequestSink struct {
	emitter    *courierlog.Emitter
	stderr     io.Writer
	invocation executor.Invocation
	// runUID is the CoderRun UID this incarnation's requests correlate to (#960).
	runUID string
}

// ModelRequestObserved implements harness.ModelRequestSink.
func (s modelRequestSink) ModelRequestObserved(observation harness.RequestObservation) {
	status := courierlog.StatusOK
	if !observation.OK {
		status = courierlog.StatusError
	}
	detail := map[string]any{
		"class":                   string(observation.Class),
		"attempt":                 observation.Attempt,
		"usage_reported":          observation.Usage != nil,
		"estimated_prompt_tokens": observation.EstimatedPromptTokens,
		// The gateway-visible model half is the identity LiteLLM's own
		// logs carry, so a spend lookup can start from this line (#960).
		"gateway_model_id": harness.GatewayModelID(observation.Model),
	}
	// Spend is the gateway's report or an explicit unknown, never zero (#960).
	spendReported := observation.Usage != nil && observation.Usage.SpendUSD != nil
	detail["spend_reported"] = spendReported
	if spendReported {
		detail["spend_usd"] = *observation.Usage.SpendUSD
	}
	if observation.Usage != nil {
		detail["input_tokens"] = observation.Usage.InputTokens
		detail["output_tokens"] = observation.Usage.OutputTokens
		detail["cache_read_tokens"] = observation.Usage.CacheReadTokens
		detail["cache_write_tokens"] = observation.Usage.CacheWriteTokens
	}
	err := s.emitter.Emit(courierlog.Event{
		Type:    courierlog.EventModelCall,
		RunID:   s.invocation.RunName,
		Repo:    s.invocation.Repo,
		Ref:     s.invocation.Ref,
		Mode:    string(s.invocation.Mode),
		Lane:    s.invocation.Lane,
		RunUID:  s.runUID,
		Role:    observation.Role,
		Model:   observation.Model,
		Status:  status,
		Detail:  detail,
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(s.stderr, "courier-control: dropped %s event: %v\n", courierlog.EventModelCall, err)
	}
}

// bootstrapReceiptSink adapts the harness's structured bootstrap receipts
// (#414) onto the run's structured event log: one workspace.bootstrap line
// carrying the status, the fixed failure reason when failed, each bounded
// task's elapsed milliseconds and exit code, the environment-key count, the
// validated mise diagnostics (executable path, version, data dir, toolchain
// bake, offline mode), and the bounded stderr tails a failed task returned —
// the tail is what names the exact download or pin that refused (#797). The
// receipt is composed trusted-side and carries no secret values; the tails
// are untrusted but bounded task output, observability only, and never enter
// the durable failure reason. The status maps onto the event's status
// vocabulary — "applied" emits ok, "failed" emits error — and detail is
// Verbose so the receipt reaches the log store at info level. Emission is
// best-effort: a dropped event is noted on stderr and the run continues.
type bootstrapReceiptSink struct {
	emitter    *courierlog.Emitter
	stderr     io.Writer
	invocation executor.Invocation
}

// BootstrapRecorded implements harness.BootstrapReceiptSink.
func (s bootstrapReceiptSink) BootstrapRecorded(receipt harness.BootstrapReceipt) {
	status := courierlog.StatusOK
	if receipt.Status != harness.BootstrapReceiptApplied {
		status = courierlog.StatusError
	}
	detail := map[string]any{
		"status":               receipt.Status,
		"reason":               receipt.Reason,
		"bootstrap_elapsed_ms": receipt.BootstrapElapsedMs,
		"capture_elapsed_ms":   receipt.CaptureElapsedMs,
		"bootstrap_exit_code":  receipt.BootstrapExitCode,
		"capture_exit_code":    receipt.CaptureExitCode,
		"env_keys":             receipt.EnvKeys,
		"mise_diagnostics":     receipt.Diagnostics,
	}
	// The bounded stderr tails are diagnostic evidence of a refusal (#797):
	// emitted only when a task actually returned one, so an applied receipt
	// carries no empty-tail fields.
	if receipt.BootstrapStderrTail != "" {
		detail["bootstrap_stderr"] = receipt.BootstrapStderrTail
	}
	if receipt.CaptureStderrTail != "" {
		detail["capture_stderr"] = receipt.CaptureStderrTail
	}
	err := s.emitter.Emit(courierlog.Event{
		Type:    courierlog.EventWorkspaceBootstrap,
		RunID:   s.invocation.RunName,
		Repo:    s.invocation.Repo,
		Ref:     s.invocation.Ref,
		Mode:    string(s.invocation.Mode),
		Status:  status,
		Detail:  detail,
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(s.stderr, "courier-control: dropped %s event: %v\n", courierlog.EventWorkspaceBootstrap, err)
	}
}

// skillLoadError marks a pinned skill set that failed to load (#659): a
// pre-model, fail-closed condition the run declares as NeedsHuman with the
// skills capability, never an omitted skill.
type skillLoadError struct {
	err error
}

func (e *skillLoadError) Error() string { return e.err.Error() }

func (e *skillLoadError) Unwrap() error { return e.err }

func (e *skillLoadError) reason() string {
	return "the run's pinned skill bundles failed to load: " + e.err.Error()
}

func (e *skillLoadError) capability() harness.Capability {
	return harness.Capability{
		Name:     "skills",
		State:    harness.StateUnavailable,
		Detail:   boundReason(e.err.Error()),
		Required: true,
	}
}

// loadRunSkills resolves the run's pinned skill identities into the harness
// skill set (#659). A skillless run loads nothing and requires no mount. A
// pinned run seeds the integration checkout first — the world at incarnation
// start is the deterministic state repository-local skills are discovered
// against, and every run needs that seed before its first dispatch anyway —
// then loads through skills.LoadForRun, which verifies each pin against the
// deployment-mounted bundle content and fails closed on any gap. The
// composed set is bounded by the loader's and SkillSet's own limits.
func loadRunSkills(ctx context.Context, invocation executor.Invocation, engine *harness.PublicationEngine) (*harness.SkillSet, error) {
	pins, err := executor.SkillPins(invocation)
	if err != nil {
		// Unreachable through the reconstruction boundary, but a hand-built
		// invocation must fail in the same class as every other skill
		// failure: pre-model, named by the capability table.
		return nil, &skillLoadError{err: fmt.Errorf("skill pins: %w", err)}
	}
	if len(pins) == 0 {
		return nil, nil
	}
	if _, err := engine.PrepareSnapshot(ctx); err != nil {
		return nil, fmt.Errorf("integration seed for skill discovery: %w", err)
	}
	loaded, err := skills.LoadForRun(pins, invocation.SkillBundlesFile,
		filepath.Join(topology.ControlWorkspacePath, "integration"))
	if err != nil {
		return nil, &skillLoadError{err: err}
	}
	set, err := harness.NewSkillSet(loaded)
	if err != nil {
		return nil, &skillLoadError{err: err}
	}
	emitSkillsLoaded(invocation, loaded,
		courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL"))), os.Stderr)
	return set, nil
}

// emitSkillsLoaded records the run's loaded skill view on the structured
// event log (#659): each visible skill's name, origin, content digest,
// bounded description, and asset counts, plus the shadowed and quarantined
// names — the identities an operator inspects, never instruction bodies.
// The event is Verbose so the identities reach the log store at info level
// on every pinned run, not only on debug runs. Emission is best-effort: a
// dropped event is noted on stderr and the run continues, because losing an
// observability line must never change what the harness does next.
func emitSkillsLoaded(invocation executor.Invocation, loaded skills.LoadedSkills, emitter *courierlog.Emitter, stderr io.Writer) {
	type skillIdentity struct {
		Name        string `json:"name"`
		Origin      string `json:"origin"`
		Digest      string `json:"digest,omitempty"`
		Description string `json:"description,omitempty"`
		Files       int    `json:"files"`
		Bytes       int64  `json:"bytes"`
	}
	identities := make([]skillIdentity, 0, len(loaded.Visible))
	for _, view := range loaded.Visible {
		identities = append(identities, skillIdentity{
			Name:        view.Name,
			Origin:      string(view.Origin),
			Digest:      view.Digest,
			Description: view.Description,
			Files:       len(view.Files),
			Bytes:       view.FilesBytes,
		})
	}
	err := emitter.Emit(courierlog.Event{
		Type:    courierlog.EventSkillsLoaded,
		RunID:   invocation.RunName,
		Repo:    invocation.Repo,
		Ref:     invocation.Ref,
		Mode:    string(invocation.Mode),
		Status:  courierlog.StatusOK,
		Detail:  map[string]any{"skills": identities, "shadowed": loaded.Shadowed, "rejected": loaded.Rejected},
		Verbose: true,
	})
	if err != nil {
		fmt.Fprintf(stderr, "courier-control: dropped %s event: %v\n", courierlog.EventSkillsLoaded, err)
	}
}

// terminationFor renders the operator handoff payload. Its phase/result pair
// must satisfy validTerminationPhaseResult for the exit code — the operator
// discards the trusted reason and outcome otherwise — and the coordinator's
// own declared outcome travels in Outcome. The trusted native terminal
// result kind (#127) travels in ResultKind. escalationTarget is the lane's
// declared escalation target (#930): the target the operator routes an
// escalated ending to, never anything the model chose.
func terminationFor(result executor.HarnessResult, escalationTarget string) termination {
	reason := result.Reason
	exit := int32(1)
	phase := "Failed"
	handoffResult := "failure"
	outcome := ""
	resultKind := string(result.Kind)
	category := ""
	var escalation *courierv1alpha1.Escalation
	switch {
	case result.Err != nil && result.Outcome == executor.OutcomeChanges:
		// Declared changes, publication failed: infrastructure failure that
		// a relaunch reconciles against the world.
		outcome = string(result.Outcome)
		reason = result.Err.Error()
	case result.Err != nil:
		reason = result.Err.Error()
	case result.Outcome == executor.OutcomeChanges:
		exit, phase, handoffResult, outcome = 0, "Verifying", "success", string(result.Outcome)
	case result.Outcome == executor.OutcomeNoChangeNeeded:
		exit, phase, handoffResult, outcome = 3, "NoChangeNeeded", "success", string(result.Outcome)
	case result.Outcome == executor.OutcomeNeedsDecision, result.Outcome == executor.OutcomeBlockedExternal:
		exit, phase, handoffResult, outcome = 2, "NeedsHuman", "needs-human", string(result.Outcome)
	case result.Outcome == executor.OutcomeEscalated:
		// An escalated run parks for a human like any other decision, and
		// carries the escalation record the operator routes to the lane's
		// declared target: the target and the coordinator's bounded brief.
		exit, phase, handoffResult, outcome = 2, "NeedsHuman", "needs-human", string(result.Outcome)
		category = string(courierv1alpha1.TerminalDiagnosticCategoryEscalated)
		if result.Escalation != nil {
			// The brief is model text: the trusted redaction policy applies
			// to every field before the record reaches the handoff line, the
			// persisted terminal result, or the source report (#930).
			escalation = &courierv1alpha1.Escalation{Target: escalationTarget, Brief: *executor.RedactEscalationBrief(terminationRedactor(), result.Escalation)}
		}
	case result.Outcome == executor.OutcomeCapacityExhausted:
		// Confirmed execution-capacity exhaustion travels as its own
		// structured signal: exit 2 keeps the handoff vocabulary valid, the
		// outcome routes the operator to the recoverable capacity path, and
		// the category is the durable diagnostic (#320/#327). The operator
		// never sees this as a failure exit or a human park.
		exit, phase, handoffResult, outcome = 2, "NeedsHuman", "needs-human", string(result.Outcome)
		category = string(courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion)
	}
	return termination{
		Phase:                     phase,
		PublishedHead:             result.PublishedHead,
		Result:                    handoffResult,
		ExitCode:                  exit,
		Reason:                    boundReason(reason),
		Outcome:                   outcome,
		ResultKind:                resultKind,
		Category:                  category,
		WorkspaceSafety:           result.WorkspaceSafety,
		ProviderResetAfterSeconds: providerResetSeconds(result),
		Escalation:                escalation,
		RebaseRefusal:             result.RebaseRefusal,
	}
}

// providerResetSeconds renders the provider reset hint for a confirmed
// capacity-exhaustion ending through the shared producer bound (whole seconds,
// rounded up, clamped to the 24h horizon). Any other ending — including a
// transient rate limit — is hint-free: only the authoritative exhaustion
// signal may extend the lane capacity cooldown.
func providerResetSeconds(result executor.HarnessResult) int64 {
	if result.Outcome != executor.OutcomeCapacityExhausted {
		return 0
	}
	return executor.ProviderResetSeconds(result.CapacityResetAfter)
}

// handoff writes the structured termination payload to stdout and the
// termination file, then exits with the payload's exit code. The whole
// line is bounded by the Kubernetes pod termination-message budget
// (4 KiB): a reason built from capability detail strings can inflate
// under JSON escaping, and a truncated line loses the entire handoff —
// the same risk the legacy executor's fit path defends against (#188).
// The shared executor.MarshalTerminationLine / FitTerminationLine are the
// single marshaling and line-fit path every COURIER_TERMINATION producer
// uses so the wire prefix, the budget, and the truncation marker cannot
// drift between them (#210).
func handoff(payload termination) error {
	// The shared line fit bounds the line, letting the escalation brief's
	// model text — then the record itself — give ground only as far as the
	// budget demands, so an escape-heavy brief reaches the source truncated
	// rather than silently dropped (#930).
	line := executor.FitTerminationLine(&payload)
	if line == "" {
		// A marshal failure leaves no handoff line; write nothing rather
		// than an empty line that would truncate the termination file.
		return nil
	}
	fmt.Print(line)
	if path := os.Getenv("COURIER_TERMINATION_FILE"); path != "" {
		if err := os.WriteFile(path, []byte(line), 0o600); err != nil {
			return fmt.Errorf("courier-control: write termination file: %w", err)
		}
	}
	os.Exit(int(payload.ExitCode))
	return nil
}

// declareBlockedExternal writes a structured blocked-external handoff with the
// capability table as the reason, then exits 2. The operator maps exit 2 plus
// the blocked_external outcome to a recoverable external-dependency block, so
// a confirmed provider allowance exhaustion waits for capacity instead of
// parking the run for a human (#320). The trusted terminal result is
// persisted through the broker first (#127).
func declareBlockedExternal(reason string, caps []harness.Capability, reporter *harness.StatusReporter, identity *controlIdentity) error {
	table, _ := json.Marshal(caps)
	fmt.Printf("capability health: %s\n", table)
	payload := terminationFor(executor.HarnessResult{
		Outcome: executor.OutcomeBlockedExternal,
		Kind:    courierv1alpha1.NativeResultBlockedExternal,
		Reason:  reason,
	}, "")
	persistTerminalResult(payload, nil, reporter, identity)
	return handoff(payload)
}

// declareNeedsHuman writes the structured NeedsHuman handoff with the
// capability table as the reason, then exits 2 — the operator's fail-closed
// contract for a run that cannot proceed. The trusted terminal result is
// persisted through the broker first (#127).
func declareNeedsHuman(reason string, caps []harness.Capability, reporter *harness.StatusReporter, identity *controlIdentity) error {
	table, _ := json.Marshal(caps)
	fmt.Printf("capability health: %s\n", table)
	payload := termination{
		Phase:      "NeedsHuman",
		Result:     "needs-human",
		ExitCode:   2,
		Reason:     boundReason(reason),
		ResultKind: string(courierv1alpha1.NativeResultNeedsHuman),
	}
	persistTerminalResult(payload, nil, reporter, identity)
	return handoff(payload)
}

func mustJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(data)
}

type controlIdentity struct {
	runUID string
	// controlUID is the minted control-incarnation identifier the signed
	// worker protocol binds envelopes to.
	controlUID string
	// controlKubeUID is this pod's Kubernetes UID; it is the only value the
	// broker accepts as the fencing UID of a trusted status write.
	controlKubeUID string
	workerUID      string
	workerURL      string
	brokerURL      string
	statusURL      string
	signingKey     []byte
	// brokerTokenSource reads the projected broker-audience token per
	// request: kubelet rotates the mounted file, so the bytes are never
	// frozen into control identity.
	brokerTokenSource harness.BrokerTokenSource
	brokerCA          []byte
}

func loadIdentity() (*controlIdentity, error) {
	out := &controlIdentity{
		runUID:         os.Getenv(topology.EnvRunUID),
		controlUID:     os.Getenv(topology.EnvControlPodUID),
		controlKubeUID: os.Getenv(topology.EnvControlKubeUID),
		workerUID:      os.Getenv(topology.EnvWorkerPodUID),
		workerURL:      os.Getenv(topology.EnvWorkerURL),
		brokerURL:      os.Getenv(topology.EnvBrokerURL),
		statusURL:      os.Getenv(topology.EnvBrokerStatusURL),
	}
	if out.runUID == "" || out.controlUID == "" || out.controlKubeUID == "" || out.workerUID == "" || out.workerURL == "" || out.brokerURL == "" || out.statusURL == "" {
		return nil, errors.New("courier-control: identity environment is incomplete")
	}
	key, err := os.ReadFile(os.Getenv(topology.EnvSigningKeyFile))
	if err != nil || len(key) != 64 {
		return nil, errors.New("courier-control: signing key is missing or unusable")
	}
	out.signingKey = key
	out.brokerTokenSource = harness.NewFileBrokerTokenSource(os.Getenv(topology.EnvBrokerTokenFile))
	if token, tokenErr := out.brokerTokenSource.BrokerToken(); tokenErr != nil || len(token) == 0 {
		return nil, errors.New("courier-control: projected broker token is missing")
	}
	out.brokerCA, err = os.ReadFile(os.Getenv(topology.EnvBrokerCAFile))
	if err != nil || len(out.brokerCA) == 0 {
		return nil, errors.New("courier-control: broker CA certificate is missing")
	}
	return out, nil
}

// delegator wires the signed worker protocol for the harness.
func (i *controlIdentity) delegator() *harness.Delegator {
	key := make(ed25519.PrivateKey, ed25519.PrivateKeySize)
	copy(key, i.signingKey)
	delegator, err := harness.NewDelegator(&protocol.Client{BaseURL: i.workerURL}, harness.WorkerIdentity{
		RunUID:        i.runUID,
		ControlPodUID: i.controlUID,
		WorkerPodUID:  i.workerUID,
		Key:           key,
	})
	if err != nil {
		// Identity was validated at load; this is unreachable in practice
		// and failing closed here is correct if it ever happens.
		panic("courier-control: worker delegator rejected identity: " + err.Error())
	}
	return delegator
}

// brokerProber reaches the broker's typed capability report over TLS.
func (i *controlIdentity) brokerProber() *harness.BrokerProbeClient {
	return &harness.BrokerProbeClient{BaseURL: i.brokerURL, TokenSource: i.brokerTokenSource, CA: i.brokerCA}
}

// brokerClient reaches the broker's typed publication API over TLS.
func (i *controlIdentity) brokerClient() *harness.BrokerClient {
	return &harness.BrokerClient{BaseURL: i.brokerURL, TokenSource: i.brokerTokenSource, CA: i.brokerCA}
}

// brokerForgeClient routes model-facing forge reads through the run broker.
func (i *controlIdentity) brokerForgeClient() *harness.BrokerForgeClient {
	return &harness.BrokerForgeClient{BaseURL: i.brokerURL, TokenSource: i.brokerTokenSource, CA: i.brokerCA}
}

// brokerStatusClient reaches the broker's separate trusted status listener
// over TLS. It is part of the control identity: without it the harness can
// neither earn heartbeats nor persist dispatch evidence, so a missing URL
// fails the launch.
func (i *controlIdentity) brokerStatusClient() *harness.BrokerClient {
	return &harness.BrokerClient{BaseURL: i.statusURL, TokenSource: i.brokerTokenSource, CA: i.brokerCA}
}

// probeWorker exercises the signed worker protocol end to end: snapshot
// upload, dispatch, and a verified result. The probe task is inert. Every
// failure is transient-class: the worker pod is fresh infrastructure the
// operator fences on death, so re-probing after a wait can succeed.
func (i *controlIdentity) probeWorker(ctx context.Context) harness.Capability {
	unavailable := func(detail string) harness.Capability {
		return harness.Capability{Name: "worker-protocol", State: harness.StateUnavailable, Detail: detail, Required: true, Retryable: true}
	}
	client := &protocol.Client{BaseURL: i.workerURL}
	if err := client.UploadSnapshot(ctx, []byte("courier-control capability probe")); err != nil {
		return unavailable("snapshot upload failed")
	}
	task, err := json.Marshal(protocol.Task{Command: []string{"git", "--version"}})
	if err != nil {
		return unavailable("task encoding failed")
	}
	// The probe mints a fresh operation ID per attempt: the worker keeps
	// replay state in process memory, and a fixed ID would conflict (409) on
	// every re-probe round, making transient recovery impossible.
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		return unavailable("probe entropy unavailable")
	}
	env := protocol.NewEnvelope(time.Now(), 5*time.Minute, task)
	env.Kind = protocol.KindDispatch
	env.RunUID = i.runUID
	env.ControlPodUID = i.controlUID
	env.WorkerPodUID = i.workerUID
	env.BriefID = "capability-probe"
	env.OpID = "capability-probe." + hex.EncodeToString(nonce)
	if _, err := client.Dispatch(ctx, ed25519.PrivateKey(i.signingKey), env, task); err != nil {
		return unavailable("dispatch failed")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		state, err := client.Result(ctx, env.OpID)
		if err != nil {
			return unavailable("result poll failed")
		}
		if state.Status == protocol.ResultCompleted {
			return harness.Capability{Name: "worker-protocol", State: harness.StateHealthy, Required: true}
		}
		if state.Status == protocol.ResultFailed || state.Status == protocol.ResultCancelled {
			return unavailable("probe task did not complete")
		}
		if time.Now().After(deadline) {
			return unavailable("probe task timed out")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// gatewayKey reads the projected model gateway key. An unconfigured key file
// means the gateway accepts unauthenticated callers — the same convention the
// transports document — while a configured-but-unreadable key is a hard
// configuration error the run must not start past.
func gatewayKey(keyFile string) string {
	if keyFile == "" {
		return ""
	}
	key, err := os.ReadFile(keyFile)
	if err != nil || len(key) == 0 {
		// The transport constructors treat an empty key as "no auth", which
		// would silently downgrade a configured deployment. Fail loudly here:
		// a key that was projected empty or unreadable is a broken
		// configuration, not an unauthenticated gateway.
		fmt.Fprintf(os.Stderr, "courier-control: projected model gateway key is missing\n")
		os.Exit(1)
	}
	return string(key)
}

// libDocsKey reads the projected library-documentation API key (#1255).
// An unconfigured key file means the endpoint accepts unauthenticated
// callers; a configured-but-unreadable key is a hard configuration error,
// mirroring gatewayKey.
func libDocsKey(keyFile string) string {
	if keyFile == "" {
		return ""
	}
	key, err := os.ReadFile(keyFile)
	if err != nil || len(key) == 0 {
		fmt.Fprintf(os.Stderr, "courier-control: projected libdocs key is missing\n")
		os.Exit(1)
	}
	return strings.TrimSpace(string(key))
}

// probeModel performs one cheap completion probe for a role binding and
// returns the probe stream's normalized events alongside the result. The
// events carry the usage the provider reported on the probe's terminal event
// (#738). The diagnostic is a fixed category: provider response bodies are
// never echoed.
func probeModel(ctx context.Context, gateway harness.ModelTransport, model string) ([]harness.Event, error) {
	events, err := gateway.StreamChat(ctx, harness.ChatRequest{
		Model:    model,
		Messages: []harness.Message{{Role: "user", Content: "Reply with the single word: ready"}},
	})
	if err != nil {
		return nil, errors.New("model probe request could not be built")
	}
	for _, event := range events {
		if event.Kind == harness.KindError {
			return events, event.Err
		}
	}
	return events, nil
}
