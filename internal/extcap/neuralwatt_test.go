package extcap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// neuralwattNow is the fixed clock the adapter tests read against.
var neuralwattNow = time.Date(2026, time.January, 15, 12, 0, 0, 0, time.UTC)

// neuralwattPeriodEndAt is the instant the shared fixture's monthly billing
// period ends: after the fixed clock, so the document reads as current.
var neuralwattPeriodEndAt = time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC)

// neuralwattSuccessFixture is the documented account-wide quota document: a
// monthly subscription with 10 of 20 included kWh left, an unblocked key
// allowance with 80 of 100 USD left on a monthly period, a high paid-credit
// balance, and a daily free energy bonus — the last two never gate
// admission. The plan name and the subscription status do not change the
// reading. The snapshot time is the fixed clock, so the document is fresh.
func neuralwattSuccessFixture() string {
	return fmt.Sprintf(`{
  "snapshot_at": %q,
  "subscription": {
    "plan": "pro",
    "status": "active",
    "billing_interval": "month",
    "current_period_start": "2026-01-01T00:00:00Z",
    "current_period_end": %q,
    "kwh_included": 20,
    "kwh_remaining": 10,
    "in_overage": false
  },
  "key": {"allowance": {"limit_usd": 100, "period": "monthly", "spent_usd": 20, "remaining_usd": 80, "blocked": false}},
  "balance": {"credits_remaining_usd": 42.5},
  "daily_free_energy": {"kwh_remaining": 5, "reset_at": "2026-01-16T00:00:00Z"}
}`, neuralwattNow.Format(time.RFC3339), neuralwattPeriodEndAt.Format(time.RFC3339))
}

// newNeuralwattTestProvider builds the adapter against the fixed clock the
// shared fixtures are dated against.
func newNeuralwattTestProvider(t *testing.T, cfg CheckConfig, client *http.Client, lookup TokenFunc) *neuralwattProvider {
	t.Helper()
	p, err := newNeuralwattProvider(cfg, client, lookup)
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	p.now = func() time.Time { return neuralwattNow }
	return p
}

func neuralwattConfig(baseURL string) CheckConfig {
	cfg := testCheck("pool")
	cfg.ProviderName = ProviderNeuralwatt
	cfg.ModelName = ""
	cfg.CredentialSecretName = "courier-neuralwatt"
	cfg.CredentialSecretKey = "token"
	cfg.BaseURL = baseURL
	return cfg
}

// neuralwattLiveSnapshot renders a snapshot timestamp against the wall clock.
// The registry-level tests do not inject a clock into the adapter, so their
// documents must be dated against the real one to read as fresh.
func neuralwattLiveSnapshot() string {
	return time.Now().UTC().Format(time.RFC3339)
}

func TestNeuralwattRemaining(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		want        float64
		wantResetAt time.Time
		wantCycle   string
		wantErr     bool
		wantInvalid bool
		wantStale   bool
	}{
		{
			name:        "success reads the subscription percent",
			body:        neuralwattSuccessFixture(),
			want:        50,
			wantResetAt: neuralwattPeriodEndAt,
			wantCycle:   ResetCycleMonthly,
		},
		{
			name:        "the plan name and the status do not change the reading",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"plan":"team","status":"trialing","billing_interval":"month","current_period_end":"2026-02-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":80,"blocked":false}}}`,
			want:        50,
			wantResetAt: neuralwattPeriodEndAt,
			wantCycle:   ResetCycleMonthly,
		},
		{
			name:      "the lower key allowance percent wins",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":25,"blocked":false}}}`,
			want:      25,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:      "a higher key allowance percent does not raise the reading",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":2,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":90,"blocked":false}}}`,
			want:      10,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:      "in_overage reports no remaining allowance even with credits and energy left",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":true},"balance":{"credits_remaining_usd":99}}`,
			want:      0,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:      "in_overage reports zero even when the energy fields are missing",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"in_overage":true}}`,
			want:      0,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:        "a subscription that states no overage status is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a null overage status is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":null}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a subscription-less account fails closed on high credits",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":null,"balance":{"credits_remaining_usd":99}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "missing kwh fields",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "null kwh_remaining",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":null,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "kwh_included zero",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":0,"kwh_remaining":0,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "kwh_remaining above kwh_included",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":21,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "negative kwh_remaining",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":-1,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:      "a blocked key reports no remaining allowance",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"daily","remaining_usd":80,"blocked":true}}}`,
			want:      0,
			wantCycle: ResetCycleDaily,
		},
		{
			name:      "an exhausted key allowance reports no remaining allowance",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"weekly","remaining_usd":0,"blocked":false}}}`,
			want:      0,
			wantCycle: ResetCycleWeekly,
		},
		{
			name:        "a key allowance that states no blocked status is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":80}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a null blocked status is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":80,"blocked":null}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a document that omits the key section is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a key that states no allowance is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"name":"my-production-key"}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a key section that is not an object is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":"my-production-key"}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a key allowance that is not an object is invalid",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:      "an explicit null allowance reads the subscription percent",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
			want:      50,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:      "an explicit null key reads the subscription percent",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":null}`,
			want:      50,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:        "key allowance missing remaining_usd",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","blocked":false}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "key allowance missing limit_usd",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"period":"monthly","remaining_usd":80,"blocked":false}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "key allowance limit zero",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":0,"period":"monthly","remaining_usd":0,"blocked":false}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "key allowance remaining above limit",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":101,"blocked":false}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:      "daily free energy is never read",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"daily_free_energy":{"kwh_remaining":999,"kwh_included":999,"reset_at":"2026-01-16T00:00:00Z"},"key":{"allowance":null}}`,
			want:      50,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:        "a monthly billing interval carries the period end as the reset instant",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_start":"2026-01-01T00:00:00Z","current_period_end":"2026-02-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
			want:        50,
			wantResetAt: neuralwattPeriodEndAt,
			wantCycle:   ResetCycleMonthly,
		},
		{
			name:      "an annual billing interval reports the monthly cycle and no instant",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"year","current_period_start":"2026-01-01T00:00:00Z","current_period_end":"2027-01-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
			want:      50,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:      "a missing billing interval reports the monthly cycle and no instant",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"current_period_end":"2026-02-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
			want:      50,
			wantCycle: ResetCycleMonthly,
		},
		{
			name:      "a closed billing period is a stale observation",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_end":"2026-01-15T10:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false}}`,
			wantErr:   true,
			wantStale: true,
		},
		{
			name:        "a period end inside the one-minute tolerance is still a current reading",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_end":"2026-01-15T11:59:30Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
			want:        50,
			wantResetAt: neuralwattNow.Add(-30 * time.Second),
			wantCycle:   ResetCycleMonthly,
		},
		{
			name:        "an unparseable period end is an invalid observation",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_end":"2026-02-01","kwh_included":20,"kwh_remaining":10,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a missing allowance period is an invalid observation",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"remaining_usd":80,"blocked":false}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "an unknown allowance period is an invalid observation",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"yearly","remaining_usd":80,"blocked":false}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:      "the binding key allowance reports its own cycle and no instant",
			body:      `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_end":"2026-02-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"weekly","remaining_usd":25,"blocked":false}}}`,
			want:      25,
			wantCycle: ResetCycleWeekly,
		},
		{
			name:        "the subscription keeps its instant when the allowance does not bind",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_end":"2026-02-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"daily","remaining_usd":90,"blocked":false}}}`,
			want:        50,
			wantResetAt: neuralwattPeriodEndAt,
			wantCycle:   ResetCycleMonthly,
		},
		{
			name:        "a tie keeps the subscription's semantics",
			body:        `{"snapshot_at":"2026-01-15T12:00:00Z","subscription":{"billing_interval":"month","current_period_end":"2026-02-01T00:00:00Z","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"weekly","remaining_usd":50,"blocked":false}}}`,
			want:        50,
			wantResetAt: neuralwattPeriodEndAt,
			wantCycle:   ResetCycleMonthly,
		},
		{
			name:    "401 unauthorized",
			status:  http.StatusUnauthorized,
			body:    `{"error":"invalid api key"}`,
			wantErr: true,
		},
		{
			name:    "429 rate limited",
			status:  http.StatusTooManyRequests,
			body:    `slow down`,
			wantErr: true,
		},
		{
			name:    "500 server error",
			status:  http.StatusInternalServerError,
			body:    `oops`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `{"subscription":`,
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			p := newNeuralwattTestProvider(t, neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
			obs, err := p.Observe(context.Background())
			switch {
			case tc.wantErr && err == nil:
				t.Fatalf("RemainingPercent = %v, want error", obs.RemainingPercent)
			case !tc.wantErr && err != nil:
				t.Fatalf("Observe: %v", err)
			case tc.wantErr:
				if errors.Is(err, ErrInvalid) != tc.wantInvalid {
					t.Fatalf("errors.Is(err, ErrInvalid) = %v, want %v (err %v)", errors.Is(err, ErrInvalid), tc.wantInvalid, err)
				}
				if errors.Is(err, ErrStaleObservation) != tc.wantStale {
					t.Fatalf("errors.Is(err, ErrStaleObservation) = %v, want %v (err %v)", errors.Is(err, ErrStaleObservation), tc.wantStale, err)
				}
			default:
				if obs.RemainingPercent != tc.want {
					t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
				}
				if !obs.ResetAt.Equal(tc.wantResetAt) {
					t.Fatalf("ResetAt = %v, want %v", obs.ResetAt, tc.wantResetAt)
				}
				if obs.ResetCycle != tc.wantCycle {
					t.Fatalf("ResetCycle = %q, want %q", obs.ResetCycle, tc.wantCycle)
				}
			}
		})
	}
}

// neuralwattSnapshotField renders the quota document's snapshot_time member.
// The key is omitted for a document that states no time, and null for one that
// states an explicit null.
func neuralwattSnapshotField(raw string) string {
	switch raw {
	case "":
		return ""
	case "null":
		return `"snapshot_at":null,`
	default:
		return fmt.Sprintf(`"snapshot_at":%q,`, raw)
	}
}

// TestNeuralwattSnapshotFreshness pins the freshness contract on the quota
// document's own snapshot time: a document older than the bound is a stale
// observation, a document that states no usable timestamp is invalid, and a
// document inside the bound still reads as current (#984).
func TestNeuralwattSnapshotFreshness(t *testing.T) {
	cases := []struct {
		name        string
		snapshotAt  string
		periodEnd   string
		wantErr     bool
		wantInvalid bool
		wantStale   bool
	}{
		{
			name:       "a fresh snapshot reads as current",
			snapshotAt: neuralwattNow.Format(time.RFC3339),
		},
		{
			name:       "the documented thirty second lag is current",
			snapshotAt: neuralwattNow.Add(-30 * time.Second).Format(time.RFC3339),
		},
		{
			name:       "a snapshot exactly at the bound is current",
			snapshotAt: neuralwattNow.Add(-neuralwattMaxSnapshotAge).Format(time.RFC3339),
		},
		{
			name:       "a snapshot just beyond the bound is stale",
			snapshotAt: neuralwattNow.Add(-neuralwattMaxSnapshotAge - time.Second).Format(time.RFC3339),
			wantErr:    true,
			wantStale:  true,
		},
		{
			name:        "a missing snapshot time is invalid",
			snapshotAt:  "",
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a null snapshot time is invalid",
			snapshotAt:  "null",
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a malformed snapshot time is invalid",
			snapshotAt:  "2026-01-15",
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a snapshot beyond the clock skew tolerance is invalid",
			snapshotAt:  neuralwattNow.Add(neuralwattFutureSkew + time.Second).Format(time.RFC3339),
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:       "a snapshot inside the clock skew tolerance is current",
			snapshotAt: neuralwattNow.Add(neuralwattFutureSkew - time.Second).Format(time.RFC3339),
		},
		{
			name:       "an old snapshot with a valid future billing end is stale",
			snapshotAt: neuralwattNow.Add(-2 * time.Hour).Format(time.RFC3339),
			periodEnd:  neuralwattNow.Add(15 * 24 * time.Hour).Format(time.RFC3339),
			wantErr:    true,
			wantStale:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			periodEndField := ""
			if tc.periodEnd != "" {
				periodEndField = fmt.Sprintf(`"current_period_end":%q,`, tc.periodEnd)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{%s"subscription":{%s"billing_interval":"month","kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
					neuralwattSnapshotField(tc.snapshotAt), periodEndField)
			}))
			defer srv.Close()
			p := newNeuralwattTestProvider(t, neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
			obs, err := p.Observe(context.Background())
			switch {
			case tc.wantErr && err == nil:
				t.Fatalf("Observe error = nil, want error (RemainingPercent %v)", obs.RemainingPercent)
			case !tc.wantErr && err != nil:
				t.Fatalf("Observe: %v", err)
			case tc.wantErr:
				if errors.Is(err, ErrInvalid) != tc.wantInvalid {
					t.Fatalf("errors.Is(err, ErrInvalid) = %v, want %v (err %v)", errors.Is(err, ErrInvalid), tc.wantInvalid, err)
				}
				if errors.Is(err, ErrStaleObservation) != tc.wantStale {
					t.Fatalf("errors.Is(err, ErrStaleObservation) = %v, want %v (err %v)", errors.Is(err, ErrStaleObservation), tc.wantStale, err)
				}
			default:
				if obs.RemainingPercent != 50 {
					t.Fatalf("RemainingPercent = %v, want 50", obs.RemainingPercent)
				}
			}
		})
	}
}

// TestNeuralwattStaleSnapshotCannotAdmitWork replays the reported
// reproduction: a successful HTTP 200 whose snapshot is an hour old, whose
// billing period is still open, and whose allowance reads 80% must fail
// closed as stale instead of reporting that allowance (#984).
func TestNeuralwattStaleSnapshotCannotAdmitWork(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"snapshot_at":"2026-12-23T11:00:00Z","subscription":{"status":"active","billing_interval":"month","current_period_end":"2027-01-15T00:00:00Z","kwh_included":20,"kwh_remaining":16,"in_overage":false},"key":{"name":"fixture","allowance":null}}`)
	}))
	defer srv.Close()
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	p.now = func() time.Time { return time.Date(2026, time.December, 23, 12, 0, 0, 0, time.UTC) }
	obs, err := p.Observe(context.Background())
	if err == nil || !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want a stale observation", err)
	}
	if obs.RemainingPercent != 0 {
		t.Fatalf("RemainingPercent = %v, want 0", obs.RemainingPercent)
	}
}

// TestNeuralwattSnapshotRespectsStricterMaxAge pins that a check whose
// maxAgeSeconds is stricter than Courier's snapshot policy lowers the bound
// on the document's own age.
func TestNeuralwattSnapshotRespectsStricterMaxAge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false}}`,
			neuralwattNow.Add(-45*time.Second).Format(time.RFC3339))
	}))
	defer srv.Close()
	cfg := neuralwattConfig(srv.URL)
	cfg.MaxAgeSeconds = 30
	p := newNeuralwattTestProvider(t, cfg, srv.Client(), staticToken("tok"))
	_, err := p.Observe(context.Background())
	if err == nil || !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want a stale observation", err)
	}
}

// TestNeuralwattObservationCarriesSnapshotExpiry pins that the observation
// carries the snapshot's effective expiry — the snapshot instant plus the age
// bound — so the registry can age the posture out at the provider freshness
// bound instead of only at its own staleness TTL (#984).
func TestNeuralwattObservationCarriesSnapshotExpiry(t *testing.T) {
	cases := []struct {
		name       string
		snapshotAt time.Time
		maxAge     int
		allowance  string
		want       time.Duration
		wantPct    float64
	}{
		{
			name:       "a fresh snapshot expires one policy bound ahead",
			snapshotAt: neuralwattNow,
			want:       neuralwattMaxSnapshotAge,
			wantPct:    50,
		},
		{
			name:       "an aged snapshot expires one bound ahead of the snapshot",
			snapshotAt: neuralwattNow.Add(-59 * time.Second),
			want:       neuralwattMaxSnapshotAge,
			wantPct:    50,
		},
		{
			name:       "a stricter maxAgeSeconds lowers the bound",
			snapshotAt: neuralwattNow,
			maxAge:     30,
			want:       30 * time.Second,
			wantPct:    50,
		},
		{
			name:       "the binding allowance return carries the same expiry",
			snapshotAt: neuralwattNow,
			allowance:  `{"limit_usd":100,"remaining_usd":10,"period":"daily","blocked":false}`,
			want:       neuralwattMaxSnapshotAge,
			wantPct:    10,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			allowance := tc.allowance
			if allowance == "" {
				allowance = "null"
			}
			body := `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":` + allowance + `}}`
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, body, tc.snapshotAt.Format(time.RFC3339))
			}))
			defer srv.Close()
			cfg := neuralwattConfig(srv.URL)
			cfg.MaxAgeSeconds = tc.maxAge
			p := newNeuralwattTestProvider(t, cfg, srv.Client(), staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.wantPct {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.wantPct)
			}
			if want := tc.snapshotAt.Add(tc.want); !obs.FreshUntil.Equal(want) {
				t.Fatalf("FreshUntil = %v, want %v", obs.FreshUntil, want)
			}
		})
	}

	// The zero-reading paths stamp the expiry too: a blocked key reports no
	// remaining allowance, but its reading ages out on the same bound.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"remaining_usd":80,"period":"monthly","blocked":true}}}`,
			neuralwattNow.Format(time.RFC3339))
	}))
	defer srv.Close()
	p := newNeuralwattTestProvider(t, neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 0 {
		t.Fatalf("blocked key: RemainingPercent = %v, want 0", obs.RemainingPercent)
	}
	if want := neuralwattNow.Add(neuralwattMaxSnapshotAge); !obs.FreshUntil.Equal(want) {
		t.Fatalf("blocked key: FreshUntil = %v, want %v", obs.FreshUntil, want)
	}
}

// TestNeuralwattBillingPeriodBoundsExpiry pins that the observation's expiry
// is the earlier of the snapshot-age bound and the billing period end plus its
// tolerance: a fresh snapshot whose period closed shortly before the fetch stops
// authorizing work at the period boundary, not a snapshot-age ahead (#984).
func TestNeuralwattBillingPeriodBoundsExpiry(t *testing.T) {
	cases := []struct {
		name      string
		periodEnd time.Time
		wantBound time.Duration // FreshUntil minus the snapshot instant
	}{
		{
			name:      "a period that closed within tolerance bounds the expiry",
			periodEnd: neuralwattNow.Add(-30 * time.Second),
			wantBound: 30 * time.Second,
		},
		{
			name:      "a period far ahead leaves the snapshot-age bound",
			periodEnd: neuralwattNow.Add(30 * 24 * time.Hour),
			wantBound: neuralwattMaxSnapshotAge,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"billing_interval":"month","current_period_end":%q,"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":null}}`,
					neuralwattNow.Format(time.RFC3339), tc.periodEnd.Format(time.RFC3339))
			}))
			defer srv.Close()
			p := newNeuralwattTestProvider(t, neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if want := neuralwattNow.Add(tc.wantBound); !obs.FreshUntil.Equal(want) {
				t.Fatalf("FreshUntil = %v, want %v", obs.FreshUntil, want)
			}
		})
	}
}

// TestNeuralwattRegistryAgesOutAcceptedSnapshot drives the real adapter
// through the registry: a snapshot accepted with little freshness left stops
// authorizing work once the snapshot crosses the age bound, well inside the
// registry's staleness TTL, and a fresh fetch restores the identity (#984).
func TestNeuralwattRegistryAgesOutAcceptedSnapshot(t *testing.T) {
	var mu sync.Mutex
	snapshotAge := 40 * time.Second
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":16,"in_overage":false},"key":{"allowance":null}}`,
			time.Now().UTC().Add(-snapshotAge).Format(time.RFC3339))
	}))
	defer srv.Close()

	// The adapter stamps the expiry against the wall clock, so the registry
	// clock starts at the wall clock and only moves forward.
	clock := &fakeClock{t: time.Now().UTC()}
	r, err := New([]CheckConfig{neuralwattConfig(srv.URL)}, Options{
		Now:         clock.Now,
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fetch := func() {
		t.Helper()
		if err := r.Fetch(context.Background()); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
	}
	posture := func() Posture {
		t.Helper()
		p, ok := r.Posture("pool")
		if !ok {
			t.Fatal("Posture(pool) ok = false, want true")
		}
		return p
	}

	fetch()
	if p := posture(); p.State != StateAvailable || p.Reason != ReasonWithinThreshold {
		t.Fatalf("accepted near-bound snapshot: posture = %+v, want available/%s", p, ReasonWithinThreshold)
	}

	// The snapshot expires twenty seconds after its own instant — well
	// inside the registry's TTL — so the posture fails closed as stale
	// without a fetch renewing it.
	clock.Advance(25 * time.Second)
	if p := posture(); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("past snapshot expiry: posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonStale)
	}

	// A fresh fetch restores the identity on its own expiry.
	mu.Lock()
	snapshotAge = 0
	mu.Unlock()
	fetch()
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("after fresh fetch: posture = %+v, want available", p)
	}
}

func TestNeuralwattOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"filler":"%s","subscription":{"kwh_included":20,"kwh_remaining":10}}`, strings.Repeat("a", maxNeuralwattResponseBytes))
	}))
	defer srv.Close()
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	if _, err := p.Observe(context.Background()); err == nil || errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized body error = %v, want plain error", err)
	}
}

func TestNeuralwattAuthorizationHeaderAndRotation(t *testing.T) {
	var mu sync.Mutex
	tokens := []string{"tok-1", "tok-2"}
	var gotAuth, gotAccept []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		gotAccept = append(gotAccept, r.Header.Get("Accept"))
		mu.Unlock()
		fmt.Fprint(w, neuralwattSuccessFixture())
	}))
	defer srv.Close()

	var tokenIndex int
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		return tokens[tokenIndex], nil
	}
	p := newNeuralwattTestProvider(t, neuralwattConfig(srv.URL), srv.Client(), lookup)
	for range 2 {
		if _, err := p.Observe(context.Background()); err != nil {
			t.Fatalf("Observe: %v", err)
		}
		mu.Lock()
		tokenIndex++
		mu.Unlock()
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"Bearer tok-1", "Bearer tok-2"}; gotAuth[0] != want[0] || gotAuth[1] != want[1] {
		t.Fatalf("Authorization headers = %v, want %v", gotAuth, want)
	}
	for _, accept := range gotAccept {
		if accept != "application/json" {
			t.Fatalf("Accept = %q, want application/json", accept)
		}
	}
}

func TestNeuralwattTokenFuncErrorNeverLeaksToken(t *testing.T) {
	secret := "sekrit-neuralwatt-key"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("provider called the endpoint after a failed token lookup")
	}))
	defer srv.Close()
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		return secret, errors.New("lookup failed")
	}
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want lookup error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked token value: %v", err)
	}
}

func TestNeuralwattRedirectRefused(t *testing.T) {
	var hit int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit++
		fmt.Fprint(w, neuralwattSuccessFixture())
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/leak?api-key=SENTINEL-key-value", http.StatusFound)
	}))
	defer srv.Close()
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want redirect refusal")
	}
	if !errors.Is(err, errRedirectRefused) {
		t.Fatalf("Observe error = %v, want errRedirectRefused", err)
	}
	if err.Error() != errRedirectRefused.Error() {
		t.Fatalf("Observe error = %q, want the fixed refusal text %q", err, errRedirectRefused)
	}
	if strings.Contains(err.Error(), "SENTINEL") {
		t.Fatalf("redirect refusal echoed the Location target: %v", err)
	}
	if hit != 0 {
		t.Fatalf("redirect target was fetched %d times; the API key must never follow a redirect", hit)
	}
}

// TestNeuralwattTransportErrorQuotesNoURL pins that a transport failure names
// the cause without repeating the request URL: an admin-set baseURL path can
// itself carry routing secrets. 127.0.0.1:9 (discard) refuses connections
// without hanging.
func TestNeuralwattTransportErrorQuotesNoURL(t *testing.T) {
	cfg := neuralwattConfig("http://127.0.0.1:9/secret-proxy-path")
	p, err := newNeuralwattProvider(cfg, NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want transport error")
	}
	// The bare dial cause naming host:port is fine; the url.Error quote of
	// the full request URL is what must go.
	if strings.Contains(err.Error(), "secret-proxy-path") || strings.Contains(err.Error(), "http") {
		t.Fatalf("transport error quoted the request URL: %v", err)
	}
}

func TestNewNeuralwattProviderRejectsModelName(t *testing.T) {
	cfg := neuralwattConfig("https://api.neuralwatt.com")
	cfg.ModelName = "nw-1"
	if _, err := newNeuralwattProvider(cfg, NewHTTPClient(), staticToken("tok")); err == nil {
		t.Fatal("newNeuralwattProvider(modelName) = nil error, want rejection")
	}
	cfg = neuralwattConfig("https://api.neuralwatt.com")
	if _, err := newNeuralwattProvider(cfg, NewHTTPClient(), nil); err == nil {
		t.Fatal("newNeuralwattProvider(no lookup) = nil error, want rejection")
	}
}

func TestNeuralwattEndpointPathAndRegistryIntegration(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		mu.Unlock()
		// A reading above the default resume threshold, so the posture
		// lands available rather than in the hysteresis band.
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":12,"in_overage":false},"key":{"allowance":{"limit_usd":100,"period":"monthly","remaining_usd":80,"blocked":false}}}`, neuralwattLiveSnapshot())
	}))
	defer srv.Close()

	cfg := neuralwattConfig(srv.URL)
	r, err := New([]CheckConfig{cfg}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotPath != neuralwattQuotaPath {
		t.Fatalf("request path = %q, want %q", gotPath, neuralwattQuotaPath)
	}
	p, ok := r.Posture("pool")
	if !ok || p.State != StateAvailable || p.RemainingPercent != 60 {
		t.Fatalf("posture = %+v ok=%v, want available/60", p, ok)
	}
}

// TestNeuralwattDepletedSubscriptionBlocksEndToEnd runs a depleted included
// energy over a high paid-credit balance through the full builtin pipeline and
// asserts the identity lands blocked: credits never stand in for the
// subscription.
func TestNeuralwattDepletedSubscriptionBlocksEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":0,"in_overage":true},"balance":{"credits_remaining_usd":99}}`, neuralwattLiveSnapshot())
	}))
	defer srv.Close()
	r, err := New([]CheckConfig{neuralwattConfig(srv.URL)}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	posture, ok := r.Posture("pool")
	if !ok || posture.State != StateBlocked || posture.Reason != ReasonBelowBlock || posture.RemainingPercent != 0 {
		t.Fatalf("posture = %+v ok=%v, want blocked/%s/0", posture, ok, ReasonBelowBlock)
	}
}

// TestNeuralwattRegistryThresholdsStaleAndRecovery drives the real adapter
// through the registry with an injected clock: an exhausted allowance blocks
// at or below blockAtPercent, a reading inside the hysteresis band keeps the
// blocked decision, only a reading at or above resumeAtPercent recovers the
// identity, and a reading older than maxAgeSeconds fails closed as stale
// until a fresh recovery reading arrives (#984).
func TestNeuralwattRegistryThresholdsStaleAndRecovery(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	remaining := 0.0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":%v,"in_overage":false},"key":{"allowance":null}}`, neuralwattLiveSnapshot(), remaining)
	}))
	defer srv.Close()
	setRemaining := func(v float64) {
		mu.Lock()
		defer mu.Unlock()
		remaining = v
	}

	clock := newFakeClock()
	cfg := neuralwattConfig(srv.URL)
	cfg.MaxAgeSeconds = 90
	r, err := New([]CheckConfig{cfg}, Options{
		Now:         clock.Now,
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fetch := func() {
		t.Helper()
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
	}
	posture := func() Posture {
		t.Helper()
		p, ok := r.Posture("pool")
		if !ok {
			t.Fatal("Posture(pool) ok = false, want true")
		}
		return p
	}

	// Exhausted included energy blocks below the block threshold.
	setRemaining(0)
	fetch()
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowBlock || p.RemainingPercent != 0 {
		t.Fatalf("exhausted: posture = %+v, want blocked/%s/0", p, ReasonBelowBlock)
	}
	// A reading inside the hysteresis band keeps the blocked decision.
	setRemaining(11) // 55%: above blockAt 50, below resumeAt 60
	fetch()
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowResume {
		t.Fatalf("in-band: posture = %+v, want blocked/%s", p, ReasonBelowResume)
	}
	// Only a reading at or above the resume threshold recovers the identity.
	setRemaining(13) // 65%
	fetch()
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("recovered: posture = %+v, want available", p)
	}
	// A reading exactly at the block threshold blocks.
	setRemaining(10) // 50% == default blockAtPercent
	fetch()
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowBlock {
		t.Fatalf("at block threshold: posture = %+v, want blocked/%s", p, ReasonBelowBlock)
	}
	// Past maxAgeSeconds without a fetch the identity fails closed as stale.
	clock.Advance(91 * time.Second)
	if p := posture(); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("stale: posture = %+v, want unknown/%s", p, ReasonStale)
	}
	// A fresh reading at or above the resume threshold recovers it.
	setRemaining(14) // 70%
	fetch()
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("after stale: posture = %+v, want available", p)
	}
}

// TestNeuralwattRegistryPostureCarriesReset drives the adapter through the
// registry and asserts the posture carries the binding limit's reset instant
// and cycle: the monthly included energy ends at the billing period end.
func TestNeuralwattRegistryPostureCarriesReset(t *testing.T) {
	// The adapter reads its own clock, so the period must end after it.
	periodEnd := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"billing_interval":"month","current_period_end":%q,"kwh_included":20,"kwh_remaining":15,"in_overage":false},"key":{"allowance":null}}`, neuralwattLiveSnapshot(), periodEnd.Format(time.RFC3339))
	}))
	defer srv.Close()
	r, err := New([]CheckConfig{neuralwattConfig(srv.URL)}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	p, ok := r.Posture("pool")
	if !ok || p.State != StateAvailable {
		t.Fatalf("posture = %+v ok=%v, want available", p, ok)
	}
	if !p.ResetAt.Equal(periodEnd) {
		t.Fatalf("ResetAt = %v, want %v", p.ResetAt, periodEnd)
	}
	if p.ResetCycle != ResetCycleMonthly {
		t.Fatalf("ResetCycle = %q, want %q", p.ResetCycle, ResetCycleMonthly)
	}
}

// TestNeuralwattRegistryRejectsStaleSnapshots drives the adapter through the
// registry across a stale document: a successful response that carries an old
// snapshot must not admit or resume work, must not renew the freshness window
// a previous reading opened, and must not stand in for the included energy
// when the paid credit balance is high (#984).
func TestNeuralwattRegistryRejectsStaleSnapshots(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	snapshotAge := time.Duration(0)
	remaining := 16.0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"snapshot_at":%q,"subscription":{"kwh_included":20,"kwh_remaining":%v,"in_overage":false},"balance":{"credits_remaining_usd":99},"daily_free_energy":{"kwh_remaining":999},"key":{"allowance":null}}`,
			time.Now().UTC().Add(-snapshotAge).Format(time.RFC3339), remaining)
	}))
	defer srv.Close()
	set := func(age time.Duration, remainingPercent float64) {
		mu.Lock()
		defer mu.Unlock()
		snapshotAge = age
		remaining = remainingPercent
	}

	r, err := New([]CheckConfig{neuralwattConfig(srv.URL)}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fetch := func() {
		t.Helper()
		_ = r.Fetch(ctx)
	}
	posture := func() Posture {
		t.Helper()
		p, ok := r.Posture("pool")
		if !ok {
			t.Fatal("Posture(pool) ok = false, want true")
		}
		return p
	}

	// A fresh reading above the resume threshold admits work.
	set(0, 16) // 80%
	fetch()
	fresh := posture()
	if fresh.State != StateAvailable || fresh.Reason != ReasonWithinThreshold || fresh.RemainingPercent != 80 {
		t.Fatalf("fresh: posture = %+v, want available/%s/80", fresh, ReasonWithinThreshold)
	}

	// A stale document fails the fetch closed: it cannot admit work, and it
	// cannot renew the freshness window the fresh reading opened.
	set(5*time.Minute, 16)
	for range 2 {
		fetch()
		p := posture()
		if p.State != StateUnknown || p.Reason != ReasonStale {
			t.Fatalf("stale: posture = %+v, want unknown/%s", p, ReasonStale)
		}
		if !p.ObservedAt.Equal(fresh.ObservedAt) {
			t.Fatalf("stale: ObservedAt = %v, want the last fresh observation %v", p.ObservedAt, fresh.ObservedAt)
		}
	}

	// A fresh exhausted reading still blocks, despite the high paid credit
	// balance and the daily promotional energy in the same document.
	set(0, 0)
	fetch()
	p := posture()
	if p.State != StateBlocked || p.Reason != ReasonBelowBlock || p.RemainingPercent != 0 {
		t.Fatalf("exhausted: posture = %+v, want blocked/%s/0", p, ReasonBelowBlock)
	}

	// A stale document cannot resume a blocked identity either.
	set(5*time.Minute, 16)
	fetch()
	if p := posture(); p.State == StateAvailable {
		t.Fatalf("stale resume: posture = %+v, want a non-available state", p)
	}

	// A genuinely fresh reading above the resume threshold restores it.
	set(0, 15) // 75%
	fetch()
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("recovered: posture = %+v, want available", p)
	}
}
