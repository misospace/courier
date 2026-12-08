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
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 80 {
		t.Fatalf("Remaining = %v, want 80", got)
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
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 20 {
		t.Fatalf("Remaining = %v, want 20", got)
	}
}

func TestPrometheusEmptyVectorIsInvalid(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	})
	_, err := p.Remaining(context.Background())
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Remaining error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusMultiSeriesIsInvalid(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[
			{"metric":{"job":"p"},"value":[1,"10"]},
			{"metric":{"job":"q"},"value":[1,"20"]}
		]}}`)
	})
	_, err := p.Remaining(context.Background())
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Remaining error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusSampleValueTable(t *testing.T) {
	for _, value := range []string{"NaN", "Inf", "+Inf", "-Inf", "-1", "150", "abc"} {
		t.Run(value, func(t *testing.T) {
			p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, promVectorBody(time.Now().Unix(), value))
			})
			_, err := p.Remaining(context.Background())
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Remaining(%q) error = %v, want ErrInvalid", value, err)
			}
		})
	}
}

func TestPrometheusScalarResult(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"scalar","result":[%d,"42.5"]}}`, time.Now().Unix())
	})
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 42.5 {
		t.Fatalf("Remaining = %v, want 42.5", got)
	}
}

func TestPrometheusUnsupportedResultType(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1,"10"]]}]}}`)
	})
	_, err := p.Remaining(context.Background())
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("Remaining error = %v, want ErrInvalid", err)
	}
}

func TestPrometheusQueryStatusError(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"error","data":{"resultType":"vector","result":[]}}`)
	})
	_, err := p.Remaining(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain error", err)
	}
}

func TestPrometheusHTTPError(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"status":"error"}`)
	})
	_, err := p.Remaining(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain error", err)
	}
}

func TestPrometheusMalformedBody(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "not json")
	})
	_, err := p.Remaining(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain error", err)
	}
}

func TestPrometheusStaleSample(t *testing.T) {
	p, _ := newPrometheusTestProvider(t,
		func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, promVectorBody(time.Now().Add(-time.Hour).Unix(), "80"))
		},
		func(cfg *CheckConfig) { cfg.MaxSampleAgeSeconds = 10 },
	)
	_, err := p.Remaining(context.Background())
	if !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want ErrStaleObservation", err)
	}
}

func TestPrometheusFutureSampleIsFresh(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, promVectorBody(time.Now().Add(time.Hour).Unix(), "80"))
	})
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 80 {
		t.Fatalf("Remaining = %v, want 80", got)
	}
}

func TestPrometheusContextDeadline(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		fmt.Fprint(w, promVectorBody(time.Now().Unix(), "80"))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := p.Remaining(ctx)
	if err == nil {
		t.Fatal("Remaining error = nil, want context deadline error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain context error", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Remaining error = %v, want context.DeadlineExceeded", err)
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
		if _, err := p.Remaining(context.Background()); err != nil {
			t.Fatalf("Remaining: %v", err)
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
		if _, err := p.Remaining(context.Background()); err != nil {
			t.Fatalf("Remaining: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if gotAuth != "" {
			t.Fatalf("Authorization = %q, want none", gotAuth)
		}
	})
}

func TestPrometheusOversizedBody(t *testing.T) {
	p, _ := newPrometheusTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[%d,"80"]}],"filler":"%s"}}`,
			time.Now().Unix(), strings.Repeat("a", maxPrometheusResponseBytes))
	})
	_, err := p.Remaining(context.Background())
	if err == nil || errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("oversized body error = %v, want plain error", err)
	}
}
