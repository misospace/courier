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

const promQuery = `sum(rate(x{job="p"}[5m]))`

func prometheusConfig(baseURL string) CheckConfig {
	return CheckConfig{
		CapacityID:          "prom-pool",
		ProviderName:        ProviderPrometheus,
		Query:               promQuery,
		MaxSampleAgeSeconds: 3600,
		BaseURL:             baseURL,
	}
}

func promVectorBody(ts int64, value string) string {
	return fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"p"},"value":[%d,"%s"]}]}}`, ts, value)
}

// newPrometheusTestProvider starts a test server and builds the adapter
// against it; mutate optionally adjusts the check (stale bound, credential).
func newPrometheusTestProvider(t *testing.T, handler http.HandlerFunc, mutate ...func(*CheckConfig)) (*prometheusProvider, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cfg := prometheusConfig(srv.URL)
	for _, fn := range mutate {
		fn(&cfg)
	}
	p, err := newPrometheusProvider(cfg, srv.Client(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newPrometheusProvider: %v", err)
	}
	return p, srv
}

func TestPrometheusFreshVector(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotQuery, gotAccept string
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath, gotQuery, gotAccept = r.URL.Path, r.URL.Query().Get("query"), r.Header.Get("Accept")
		mu.Unlock()
		fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
	})
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 80 {
		t.Fatalf("RemainingPercent = %v, want 80", obs.RemainingPercent)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/api/v1/query" {
		t.Fatalf("request path = %q, want /api/v1/query", gotPath)
	}
	if gotQuery != promQuery {
		t.Fatalf("query param = %q, want %q (exact round-trip)", gotQuery, promQuery)
	}
	if gotAccept != "application/json" {
		t.Fatalf("Accept = %q, want application/json", gotAccept)
	}
}

func TestPrometheusLowValueReturnedVerbatim(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, promVectorBody(time.Now().Unix(), "20"))
	})
	// Threshold folding is the Registry's job; the adapter returns the number.
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 20 {
		t.Fatalf("RemainingPercent = %v, want 20", obs.RemainingPercent)
	}
}

func TestPrometheusEmptyVectorIsInvalid(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	})
	_, err := p.Observe(context.Background())
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Observe error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusMultiSeriesIsInvalid(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[
			{"metric":{"job":"p"},"value":[1,"10"]},
			{"metric":{"job":"q"},"value":[1,"20"]}
		]}}`)
	})
	_, err := p.Observe(context.Background())
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Observe error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusSampleValueTable(t *testing.T) {
	for _, value := range []string{"NaN", "Inf", "+Inf", "-Inf", "-1", "150", "abc"} {
		t.Run(value, func(t *testing.T) {
			p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, promVectorBody(time.Now().Unix(), value))
			})
			_, err := p.Observe(context.Background())
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Observe(%q) error = %v, want ErrInvalid", value, err)
			}
		})
	}
}

func TestPrometheusScalarResult(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"scalar","result":[%d,"42.5"]}}`, time.Now().Unix())
	})
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 42.5 {
		t.Fatalf("RemainingPercent = %v, want 42.5", obs.RemainingPercent)
	}
}

func TestPrometheusUnsupportedResultType(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1,"10"]]}]}}`)
	})
	_, err := p.Observe(context.Background())
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Observe error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusQueryStatusError(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"error","data":{"resultType":"vector","result":[]}}`)
	})
	_, err := p.Observe(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want plain error", err)
	}
}

func TestPrometheusHTTPError(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"status":"error"}`)
	})
	_, err := p.Observe(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want plain error", err)
	}
}

func TestPrometheusMalformedBody(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "not json")
	})
	_, err := p.Observe(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want plain error", err)
	}
}

func TestPrometheusResultOlderThanBoundIsStale(t *testing.T) {
	p, _ := newPrometheusTestProvider(t,
		func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, promVectorBody(time.Now().Add(-time.Hour).Unix(), "80"))
		},
		func(cfg *CheckConfig) { cfg.MaxSampleAgeSeconds = 10 },
	)
	_, err := p.Observe(context.Background())
	if !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want ErrStaleObservation", err)
	}
}

func TestPrometheusResultTimestampPlausibility(t *testing.T) {
	for _, tc := range []struct {
		name      string
		timestamp string
		want      error
	}{
		{"epoch zero", "0", ErrInvalid},
		{"negative", "-1", ErrInvalid},
		{"beyond int64", "1e30", ErrInvalid},
		{"not a number", "null", ErrInvalid},
		{"hours ahead of this clock", fmt.Sprint(time.Now().Add(4 * time.Hour).Unix()), ErrInvalid},
		{"older than the bound", fmt.Sprint(time.Now().Add(-2 * time.Hour).Unix()), ErrStaleObservation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[%s,"80"]}]}}`, tc.timestamp)
			}, func(cfg *CheckConfig) { cfg.MaxSampleAgeSeconds = 90 })
			obs, err := p.Observe(context.Background())
			if !errors.Is(err, tc.want) {
				t.Fatalf("Observe error = %v, want %v", err, tc.want)
			}
			if obs.RemainingPercent != 0 {
				t.Fatalf("RemainingPercent = %v, want 0 alongside the error", obs.RemainingPercent)
			}
		})
	}
	t.Run("a little ahead of this clock is accepted", func(t *testing.T) {
		p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, promVectorBody(time.Now().Add(5*time.Second).Unix(), "80"))
		}, func(cfg *CheckConfig) { cfg.MaxSampleAgeSeconds = 90 })
		obs, err := p.Observe(context.Background())
		if err != nil || obs.RemainingPercent != 80 {
			t.Fatalf("RemainingPercent = %v, %v; endpoint clock skew within the bound is tolerated", obs.RemainingPercent, err)
		}
	})
}

// TestPrometheusResultTimestampIsEvaluationTime pins what the freshness bound
// can and cannot prove (#982 review). Prometheus stamps an instant-query result
// with the query's evaluation time, so a query that reads a stale source still
// answers with a reading stamped now: the response envelope never proves source
// freshness, and the adapter must not pretend otherwise. The query enforces
// source freshness itself, by dropping its output once its inputs age out, so
// the result goes empty and the single-series rule fails the identity closed.
func TestPrometheusResultTimestampIsEvaluationTime(t *testing.T) {
	// The source series behind the query last sampled 30 minutes ago, well past
	// the 90-second bound each subtest configures.
	promEvaluate := func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Query().Get("query"), "timestamp(") {
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			return
		}
		fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
	}
	t.Run("unguarded query reports a stale source as fresh", func(t *testing.T) {
		p, _ := newPrometheusTestProvider(t, promEvaluate, func(cfg *CheckConfig) { cfg.MaxSampleAgeSeconds = 90 })
		obs, err := p.Observe(context.Background())
		if err != nil || obs.RemainingPercent != 80 {
			t.Fatalf("RemainingPercent = %v, %v; the envelope timestamp is the evaluation time, so this reading is accepted", obs.RemainingPercent, err)
		}
	})
	t.Run("query timestamp guard fails the stale source closed", func(t *testing.T) {
		p, _ := newPrometheusTestProvider(t, promEvaluate, func(cfg *CheckConfig) {
			cfg.MaxSampleAgeSeconds = 90
			cfg.Query = promQuery + " and on() (time() - min(timestamp(pool_usable_slots)) < 90)"
		})
		_, err := p.Observe(context.Background())
		if !errors.Is(err, ErrInvalid) {
			t.Fatalf("Observe error = %v, want ErrInvalid from the empty guarded result", err)
		}
	})
}

func TestPrometheusContextDeadline(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := p.Observe(ctx)
	if err == nil {
		t.Fatal("Observe error = nil, want context deadline error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want plain context error", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Observe error = %v, want context.DeadlineExceeded", err)
	}
}

func TestPrometheusAuthorizationHeader(t *testing.T) {
	t.Run("credential sends bearer token", func(t *testing.T) {
		var mu sync.Mutex
		var gotAuth string
		p, _ := newPrometheusTestProvider(t,
			func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				gotAuth = r.Header.Get("Authorization")
				mu.Unlock()
				fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
			},
			func(cfg *CheckConfig) {
				cfg.CredentialSecretName = "s"
				cfg.CredentialSecretKey = "k"
			},
		)
		if _, err := p.Observe(context.Background()); err != nil {
			t.Fatalf("Observe: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if gotAuth != "Bearer tok" {
			t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer tok")
		}
	})
	t.Run("no credential sends no Authorization header", func(t *testing.T) {
		var mu sync.Mutex
		var gotAuth string
		p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			gotAuth = r.Header.Get("Authorization")
			mu.Unlock()
			fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
		})
		if _, err := p.Observe(context.Background()); err != nil {
			t.Fatalf("Observe: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if gotAuth != "" {
			t.Fatalf("Authorization = %q, want none", gotAuth)
		}
	})
}

// TestPrometheusRedirectRefused pins the credential rule on this adapter: a
// poisoned Location never carries the bearer to a second origin, and the refusal
// never quotes it.
func TestPrometheusRedirectRefused(t *testing.T) {
	var hit int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit++
		fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/leak?token=SENTINEL-bearer-value", http.StatusFound)
	}))
	defer srv.Close()
	cfg := prometheusConfig(srv.URL)
	cfg.CredentialSecretName = "s"
	cfg.CredentialSecretKey = "k"
	p, err := newPrometheusProvider(cfg, NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newPrometheusProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if !errors.Is(err, errRedirectRefused) {
		t.Fatalf("Observe error = %v, want errRedirectRefused", err)
	}
	if strings.Contains(err.Error(), "SENTINEL") {
		t.Fatalf("redirect refusal echoed the Location target: %v", err)
	}
	if hit != 0 {
		t.Fatalf("redirect target was fetched %d times; the bearer must never follow a redirect", hit)
	}
}

func TestPrometheusOversizedBody(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[%d,"80"]}],"filler":"%s"}}`,
			time.Now().Unix(), strings.Repeat("a", maxPrometheusResponseBytes))
	})
	_, err := p.Observe(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("oversized body error = %v, want plain error", err)
	}
}

func promSlotBody(ts int64, active, queued string) string {
	return fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"kind":"active"},"value":[%d,"%s"]},{"metric":{"kind":"queued"},"value":[%d,"%s"]}]}}`, ts, active, ts, queued)
}

func TestPrometheusObserveSlots(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, promSlotBody(time.Now().Unix(), "3", "1"))
	}, func(cfg *CheckConfig) {
		cfg.SlotQuery = "slot-q"
	})
	sample, err := p.ObserveSlots(context.Background())
	if err != nil {
		t.Fatalf("ObserveSlots: %v", err)
	}
	if sample.Active != 3 || sample.Queued != 1 {
		t.Fatalf("sample counts = %+v, want active 3 queued 1", sample)
	}
	if sample.ID == "" || sample.ObservedAt.IsZero() {
		t.Fatalf("sample identity = %+v, want a non-empty ID and timestamp", sample)
	}
}

func TestPrometheusObserveSlotsFractionalCountIsInvalid(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, promSlotBody(time.Now().Unix(), "2.5", "0"))
	}, func(cfg *CheckConfig) {
		cfg.SlotQuery = "slot-q"
	})
	if _, err := p.ObserveSlots(context.Background()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ObserveSlots error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusObserveSlotsMissingKindIsInvalid(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"kind":"active"},"value":[%d,"3"]}]}}`, time.Now().Unix())
	}, func(cfg *CheckConfig) {
		cfg.SlotQuery = "slot-q"
	})
	if _, err := p.ObserveSlots(context.Background()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ObserveSlots error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusObserveSlotsStaleReading(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, promSlotBody(time.Now().Add(-2*time.Hour).Unix(), "1", "0"))
	}, func(cfg *CheckConfig) {
		cfg.SlotQuery = "slot-q"
	})
	if _, err := p.ObserveSlots(context.Background()); !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("ObserveSlots error = %v, want ErrStaleObservation", err)
	}
}

func TestPrometheusObserveCapacity(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		want    int
		wantErr bool
	}{
		{"max_num_seqs", `{"max_num_seqs": 6}`, 6, false},
		{"parallel fallback", `{"parallel": 4}`, 4, false},
		{"total_slots fallback", `{"total_slots": 8}`, 8, false},
		{"no capacity field", `{"n_ctx": 524288}`, 0, true},
		{"fractional capacity", `{"max_num_seqs": 2.5}`, 0, true},
		{"zero capacity", `{"max_num_seqs": 0}`, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, srv := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, tc.body)
			})
			p.cfg.SlotCapacityURL = srv.URL + "/props"
			got, err := p.ObserveCapacity(context.Background())
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ObserveCapacity error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("ObserveCapacity: %v", err)
			}
			if got != tc.want {
				t.Fatalf("capacity = %d, want %d", got, tc.want)
			}
		})
	}
}
