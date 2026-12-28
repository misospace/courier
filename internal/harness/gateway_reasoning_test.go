package harness

import (
	"context"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// --- reasoning effort (#1213) -----------------------------------------------
//
// A lane may declare a default reasoning effort with per-role overrides. The
// declaration is a request parameter: each transport renders it in its own
// wire format, two roles bound to the same model may carry different levels
// against the same endpoint, an undeclared effort leaves the request exactly
// as it is today, and a transport that cannot express a declared level
// reports it instead of dropping or downgrading it.

// TestReasoningPolicyFromLaneConversion pins the conversion seam: a nil CRD
// policy converts to the zero policy — the lane declares nothing — and a
// declared policy carries its default and per-role overrides verbatim.
func TestReasoningPolicyFromLaneConversion(t *testing.T) {
	if policy := ReasoningPolicyFromLane(nil); policy.Effort != "" || len(policy.Roles) != 0 {
		t.Fatalf("nil lane policy converted to %+v, want the zero policy", policy)
	}
	converted := ReasoningPolicyFromLane(&courierv1alpha1.ReasoningPolicy{
		Effort: courierv1alpha1.ReasoningEffortMedium,
		Roles: map[string]courierv1alpha1.ReasoningEffort{
			"coordinator": courierv1alpha1.ReasoningEffortHigh,
			"coder":       courierv1alpha1.ReasoningEffortLow,
		},
	})
	if converted.Effort != ReasoningEffortMedium {
		t.Fatalf("converted effort = %q, want %q", converted.Effort, ReasoningEffortMedium)
	}
	if converted.Roles["coordinator"] != ReasoningEffortHigh || converted.Roles["coder"] != ReasoningEffortLow {
		t.Fatalf("converted roles = %+v, want the declared overrides", converted.Roles)
	}
}

// TestReasoningPolicyEffortForRoleResolution pins the resolution order: the
// role's override wins over the lane default, a role the declaration does not
// name keeps the default, an empty declaration names nothing, and a level
// outside the vocabulary is an explicit error — never a silent drop or a
// downgrade to the nearest level.
func TestReasoningPolicyEffortForRoleResolution(t *testing.T) {
	policy := ReasoningPolicy{
		Effort: ReasoningEffortMedium,
		Roles:  map[string]string{"coordinator": ReasoningEffortHigh},
	}
	if got, err := policy.EffortForRole(RoleCoordinator); err != nil || got != ReasoningEffortHigh {
		t.Fatalf("EffortForRole(coordinator) = %q, %v, want the override %q", got, err, ReasoningEffortHigh)
	}
	if got, err := policy.EffortForRole("coder"); err != nil || got != ReasoningEffortMedium {
		t.Fatalf("EffortForRole(coder) = %q, %v, want the lane default %q", got, err, ReasoningEffortMedium)
	}
	nothing, err := ReasoningPolicy{}.EffortForRole(RoleCoordinator)
	if err != nil || nothing != "" {
		t.Fatalf("empty policy resolved to %q, %v, want nothing declared", nothing, err)
	}
	_, err = ReasoningPolicy{Effort: ReasoningEffortMinimal, Roles: map[string]string{"coder": "gauge"}}.EffortForRole("coder")
	if err == nil || !strings.Contains(err.Error(), "gauge") {
		t.Fatalf("unknown override error = %v, want the declared value named", err)
	}
	_, err = ReasoningPolicy{Effort: "ultra"}.EffortForRole(RoleCoordinator)
	if err == nil || !strings.Contains(err.Error(), "ultra") {
		t.Fatalf("unknown default error = %v, want the declared value named", err)
	}
}

// TestGatewaySessionsSendPerRoleReasoningEffort is the fixture proof #1213
// asks for: two role-bound sessions on one endpoint, bound to the same model,
// carry their own resolved effort levels on the wire — the coordinator's
// override and the coder's lane default differ on every request each sends.
func TestGatewaySessionsSendPerRoleReasoningEffort(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{body: sse(finishChunk("stop"))},
		gatewayResponse{body: sse(finishChunk("stop"))},
	)
	defer cleanup()
	// Both roles bind the same model: the fixture's point is that the effort
	// levels differ on one model and endpoint, not the models.
	bindings, err := BindRoles(map[string]string{
		RoleCoordinator: "test/shared-model",
		"coder":         "test/shared-model",
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := NewSession(gateway, bindings, RoleCoordinator, nil,
		WithReasoningEffort(ReasoningEffortHigh))
	if err != nil {
		t.Fatal(err)
	}
	coordinator.Append(Message{Role: "user", Content: "coordinate"})
	if events := coordinator.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("coordinator terminal = %+v, want final", events[len(events)-1])
	}
	coder, err := NewSession(gateway, bindings, "coder", nil,
		WithReasoningEffort(ReasoningEffortLow))
	if err != nil {
		t.Fatal(err)
	}
	coder.Append(Message{Role: "user", Content: "code"})
	if events := coder.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("coder terminal = %+v, want final", events[len(events)-1])
	}

	calls := mocker.calls
	if len(calls) != 2 {
		t.Fatalf("gateway requests = %d, want 2", len(calls))
	}
	if calls[0].model != calls[1].model {
		t.Fatalf("wire models differ (%q, %q), want the same bound model on both", calls[0].model, calls[1].model)
	}
	first, second := decodeRequest(t, calls[0].rawBody), decodeRequest(t, calls[1].rawBody)
	if first.ReasoningEffort != ReasoningEffortHigh {
		t.Fatalf("coordinator wire effort = %q, want %q", first.ReasoningEffort, ReasoningEffortHigh)
	}
	if second.ReasoningEffort != ReasoningEffortLow {
		t.Fatalf("coder wire effort = %q, want %q", second.ReasoningEffort, ReasoningEffortLow)
	}
}

// TestGatewayReasoningEffortUnsetLeavesRequestUnchanged pins the preserved
// behavior: a session with no declared effort sends no reasoning_effort field
// at all, so its requests are exactly as they are today.
func TestGatewayReasoningEffortUnsetLeavesRequestUnchanged(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(gatewayResponse{body: sse(finishChunk("stop"))})
	defer cleanup()

	session, err := NewSession(gateway, testBindings(), RoleCoordinator, nil)
	if err != nil {
		t.Fatal(err)
	}
	session.Append(Message{Role: "user", Content: "hi"})
	if events := session.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("terminal = %+v, want final", events[len(events)-1])
	}
	if len(mocker.calls) != 1 {
		t.Fatalf("gateway requests = %d, want 1", len(mocker.calls))
	}
	if strings.Contains(mocker.calls[0].rawBody, "reasoning_effort") {
		t.Fatalf("undeclared effort emitted a reasoning_effort field: %s", mocker.calls[0].rawBody)
	}
}

// TestAnthropicSessionsSendPerRoleReasoningEffort pins the same fixture proof
// on the Messages transport: two role-bound sessions on one endpoint carry
// their own effort levels, each rendered as the Messages API's own
// output_config.effort declaration.
func TestAnthropicSessionsSendPerRoleReasoningEffort(t *testing.T) {
	transport, requests, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1"}}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	bindings, err := BindRoles(map[string]string{
		RoleCoordinator: "test/shared-model",
		"coder":         "test/shared-model",
	})
	if err != nil {
		t.Fatal(err)
	}

	coordinator, err := NewSession(transport, bindings, RoleCoordinator, nil,
		WithReasoningEffort(ReasoningEffortHigh))
	if err != nil {
		t.Fatal(err)
	}
	coordinator.Append(Message{Role: "user", Content: "coordinate"})
	if events := coordinator.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("coordinator terminal = %+v, want final", events[len(events)-1])
	}
	coder, err := NewSession(transport, bindings, "coder", nil,
		WithReasoningEffort(ReasoningEffortLow))
	if err != nil {
		t.Fatal(err)
	}
	coder.Append(Message{Role: "user", Content: "code"})
	if events := coder.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("coder terminal = %+v, want final", events[len(events)-1])
	}

	if len(*requests) != 2 {
		t.Fatalf("gateway requests = %d, want 2", len(*requests))
	}
	if !strings.Contains(string((*requests)[0]), `"output_config":{"effort":"high"}`) {
		t.Fatalf("coordinator wire body lacks the high effort declaration: %s", (*requests)[0])
	}
	if !strings.Contains(string((*requests)[1]), `"output_config":{"effort":"low"}`) {
		t.Fatalf("coder wire body lacks the low effort declaration: %s", (*requests)[1])
	}
}

// TestAnthropicReasoningEffortUnsetLeavesRequestUnchanged pins the preserved
// behavior on the Messages transport: no declared effort emits no
// output_config field, and the request is exactly as it is today.
func TestAnthropicReasoningEffortUnsetLeavesRequestUnchanged(t *testing.T) {
	transport, requests, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1"}}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()

	session, err := NewSession(transport, testBindings(), RoleCoordinator, nil)
	if err != nil {
		t.Fatal(err)
	}
	session.Append(Message{Role: "user", Content: "hi"})
	if events := session.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("terminal = %+v, want final", events[len(events)-1])
	}
	if len(*requests) != 1 {
		t.Fatalf("gateway requests = %d, want 1", len(*requests))
	}
	if strings.Contains(string((*requests)[0]), "output_config") {
		t.Fatalf("undeclared effort emitted an output_config field: %s", (*requests)[0])
	}
}

// TestAnthropicReasoningEffortUnsupportedLevelReports pins the fail-closed
// report: a declared level the Messages API cannot express — minimal among
// them — fails the turn with an explicit error naming the level, and no
// request reaches the gateway: the declaration is never dropped, and never
// downgraded to the nearest level the API does name.
func TestAnthropicReasoningEffortUnsupportedLevelReports(t *testing.T) {
	transport, requests, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1"}}),
	))
	defer cleanup()

	session, err := NewSession(transport, testBindings(), RoleCoordinator, nil,
		WithReasoningEffort(ReasoningEffortMinimal))
	if err != nil {
		t.Fatal(err)
	}
	session.Append(Message{Role: "user", Content: "hi"})
	events := session.Turn(context.Background(), nil)
	terminal := events[len(events)-1]
	if terminal.Kind != KindError {
		t.Fatalf("terminal = %+v, want an error", terminal)
	}
	if !strings.Contains(terminal.Err.Error(), ReasoningEffortMinimal) {
		t.Fatalf("error = %v, want the unsupported level named", terminal.Err)
	}
	if !strings.Contains(terminal.Err.Error(), "anthropic") {
		t.Fatalf("error = %v, want the transport named", terminal.Err)
	}
	if len(*requests) != 0 {
		t.Fatalf("gateway requests = %d, want none: the unsupported declaration must not ride a request", len(*requests))
	}
}

// TestCoordinatorSessionsCarryResolvedReasoningEffort pins the propagation
// half of the declaration end to end: the coordinator resolves the lane's
// policy per bound role — override over default — and every session it opens
// carries that role's resolved level on the wire, so the hop from the
// declaration to a provider request is never silently dropped.
func TestCoordinatorSessionsCarryResolvedReasoningEffort(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{body: sse(finishChunk("stop"))},
		gatewayResponse{body: sse(finishChunk("stop"))},
	)
	defer cleanup()

	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Reasoning: ReasoningPolicy{
			Effort: ReasoningEffortMedium,
			Roles:  map[string]string{RoleCoordinator: ReasoningEffortHigh},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	primary, err := coordinator.newSession(RoleCoordinator)
	if err != nil {
		t.Fatal(err)
	}
	primary.Append(Message{Role: "user", Content: "coordinate"})
	if events := primary.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("coordinator terminal = %+v, want final", events[len(events)-1])
	}
	delegate, err := coordinator.newSession("coder")
	if err != nil {
		t.Fatal(err)
	}
	delegate.Append(Message{Role: "user", Content: "code"})
	if events := delegate.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("delegate terminal = %+v, want final", events[len(events)-1])
	}

	calls := mocker.calls
	if len(calls) != 2 {
		t.Fatalf("gateway requests = %d, want 2", len(calls))
	}
	if got := decodeRequest(t, calls[0].rawBody).ReasoningEffort; got != ReasoningEffortHigh {
		t.Fatalf("coordinator wire effort = %q, want the resolved override %q", got, ReasoningEffortHigh)
	}
	if got := decodeRequest(t, calls[1].rawBody).ReasoningEffort; got != ReasoningEffortMedium {
		t.Fatalf("coder wire effort = %q, want the resolved lane default %q", got, ReasoningEffortMedium)
	}
}

// TestCoordinatorAdvisoryRequestCarriesLaneDefaultEffort pins the wire half
// of the advisory propagation (#1213): the judge request the coordinator's
// advisory sends rides the lane's declared wire format carrying the
// lane-wide default effort, so the check's spend never silently omits a
// declaration the lane made.
func TestCoordinatorAdvisoryRequestCarriesLaneDefaultEffort(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(gatewayResponse{body: sse(finishChunk("stop"))})
	defer cleanup()

	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport:          gateway,
		Bindings:           testBindings(),
		Reasoning:          ReasoningPolicy{Effort: ReasoningEffortMedium},
		CompletionAdvisory: &CompletionAdvisoryConfig{Mode: CompletionAdvisoryObserve, Model: "judge"},
	})
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	coordinator.completionAdvisory.assess(context.Background(), state, advisoryEvidence())
	if len(mocker.calls) != 1 {
		t.Fatalf("gateway requests = %d, want 1", len(mocker.calls))
	}
	if got := decodeRequest(t, mocker.calls[0].rawBody).ReasoningEffort; got != ReasoningEffortMedium {
		t.Fatalf("judge wire effort = %q, want the lane default %q", got, ReasoningEffortMedium)
	}
}

// TestCoordinatorAdvisoryRequestCarriesLaneDefaultEffortAnthropic pins the
// same proof on the Messages transport: the judge request renders the lane
// default as the API's own output_config.effort declaration.
func TestCoordinatorAdvisoryRequestCarriesLaneDefaultEffortAnthropic(t *testing.T) {
	transport, requests, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1"}}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()

	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport:          transport,
		Bindings:           testBindings(),
		Reasoning:          ReasoningPolicy{Effort: ReasoningEffortHigh},
		CompletionAdvisory: &CompletionAdvisoryConfig{Mode: CompletionAdvisoryObserve, Model: "judge"},
	})
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	coordinator.completionAdvisory.assess(context.Background(), state, advisoryEvidence())
	if len(*requests) != 1 {
		t.Fatalf("gateway requests = %d, want 1", len(*requests))
	}
	if !strings.Contains(string((*requests)[0]), `"output_config":{"effort":"high"}`) {
		t.Fatalf("judge wire body lacks the high effort declaration: %s", (*requests)[0])
	}
}

// TestGatewayReasoningEffortMinimalVerbatim pins the OpenAI transport's
// verbatim rendering for the level the Messages API cannot express: the
// declared level rides the request as-is, so an unsupported declaration is
// the gateway's to report, never Courier's to drop or downgrade.
func TestGatewayReasoningEffortMinimalVerbatim(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(gatewayResponse{body: sse(finishChunk("stop"))})
	defer cleanup()

	session, err := NewSession(gateway, testBindings(), RoleCoordinator, nil,
		WithReasoningEffort(ReasoningEffortMinimal))
	if err != nil {
		t.Fatal(err)
	}
	session.Append(Message{Role: "user", Content: "hi"})
	if events := session.Turn(context.Background(), nil); events[len(events)-1].Kind != KindFinal {
		t.Fatalf("terminal = %+v, want final", events[len(events)-1])
	}
	if len(mocker.calls) != 1 {
		t.Fatalf("gateway requests = %d, want 1", len(mocker.calls))
	}
	if got := decodeRequest(t, mocker.calls[0].rawBody).ReasoningEffort; got != ReasoningEffortMinimal {
		t.Fatalf("wire effort = %q, want the declared level verbatim", got)
	}
}

// TestNewCoordinatorRejectsUnknownReasoningEffort pins the construction-time
// fail-closed seam: a bound role whose declared effort the vocabulary does not
// name stops the coordinator before its first model request, instead of
// opening a session that cannot honor the declaration.
func TestNewCoordinatorRejectsUnknownReasoningEffort(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(finishChunk("stop"))})
	defer cleanup()

	_, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Reasoning: ReasoningPolicy{Effort: "ultra"},
	})
	if err == nil || !strings.Contains(err.Error(), "ultra") {
		t.Fatalf("NewCoordinator error = %v, want the unknown effort named", err)
	}
	if _, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Reasoning: ReasoningPolicy{
			Effort: ReasoningEffortMedium,
			Roles:  map[string]string{RoleCoordinator: ReasoningEffortHigh},
		},
	}); err != nil {
		t.Fatalf("NewCoordinator with a declared policy: %v", err)
	}
}

// TestNewCoordinatorRejectsUnknownAdvisoryEffort pins the same construction
// seam on the advisory path (#1213): a lane-wide default outside the
// vocabulary stops the coordinator before its first model request even when
// every bound role overrides it — the advisory's judge request would carry
// the default. With the check disabled the default is not live, and
// construction does not refuse it.
func TestNewCoordinatorRejectsUnknownAdvisoryEffort(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(finishChunk("stop"))})
	defer cleanup()

	overrides := map[string]string{RoleCoordinator: ReasoningEffortHigh, "coder": ReasoningEffortLow}
	_, err := NewCoordinator(CoordinatorConfig{
		Transport:          gateway,
		Bindings:           testBindings(),
		Reasoning:          ReasoningPolicy{Effort: "ultra", Roles: overrides},
		CompletionAdvisory: &CompletionAdvisoryConfig{Mode: CompletionAdvisoryObserve, Model: "judge"},
	})
	if err == nil || !strings.Contains(err.Error(), "ultra") {
		t.Fatalf("NewCoordinator error = %v, want the unknown effort named", err)
	}
	if _, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Reasoning: ReasoningPolicy{Effort: "ultra", Roles: overrides},
	}); err != nil {
		t.Fatalf("NewCoordinator with the check disabled: %v", err)
	}
}
