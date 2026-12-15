package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
)

// ProviderZai names the builtin Z.ai adapter (#983). It observes the remaining
// allowance of a Z.ai Coding Plan subscription.
const ProviderZai = "zai"

const (
	// zaiDefaultBaseURL is the global Z.ai origin. A China-region account
	// reaches its own host through the check's baseURL override.
	zaiDefaultBaseURL     = "https://api.z.ai"
	zaiQuotaPath          = "/api/monitor/usage/quota/limit"
	maxZaiResponseBytes   = 1 << 20
	zaiRequestContentType = "application/json"
	// zaiSuccessCode is the business code the quota endpoint reports for a
	// successful read. A business failure arrives as HTTP 200 with another
	// code.
	zaiSuccessCode = 200
)

// The limit types the quota endpoint reports. TOKENS_LIMIT names the
// individual prompt pool; the team backend reports that pool as CREDIT_LIMIT,
// and a team-shaped response fails closed. TIME_LIMIT is a separate pool of
// monthly tool calls that never gates admission.
const (
	zaiLimitTypeTokens = "TOKENS_LIMIT"
	zaiLimitTypeCredit = "CREDIT_LIMIT"
	zaiLimitTypeTime   = "TIME_LIMIT"
)

// The prompt windows that gate admission. The unit is the time unit: 3 is an
// hour and 6 is a week. The 5-hour window is named by its unit and count; the
// weekly window is named by its unit alone, as the upstream client matches it.
const (
	zaiWindowFiveHourUnit   = 3
	zaiWindowFiveHourNumber = 5
	zaiWindowWeeklyUnit     = 6
)

// The monthly tool-call pool that never gates admission is reported as unit 5
// (a month) with a count of 1.
const (
	zaiMonthlyToolUnit   = 5
	zaiMonthlyToolNumber = 1
)

// zaiWindow names one metered prompt window.
type zaiWindow int

const (
	zaiWindowNone zaiWindow = iota
	zaiWindowFiveHour
	zaiWindowWeekly
)

// zaiProvider reads the Coding Plan quota endpoint. The API key is resolved
// per call so a rotated Secret is picked up without a restart, and it never
// enters an error string or log line.
type zaiProvider struct {
	cfg    CheckConfig
	client *http.Client
	lookup TokenFunc
}

func newZaiProvider(cfg CheckConfig, client *http.Client, lookup TokenFunc) (*zaiProvider, error) {
	// The coding-plan prompt pool is shared across models, so a model name
	// names nothing the endpoint meters.
	if cfg.ModelName != "" {
		return nil, fmt.Errorf("check %q: provider %q has no model dimension; modelName %q is not supported", cfg.CapacityID, cfg.ProviderName, cfg.ModelName)
	}
	if lookup == nil {
		return nil, fmt.Errorf("check %q: provider %q requires a token lookup function", cfg.CapacityID, cfg.ProviderName)
	}
	if client == nil {
		client = NewHTTPClient()
	}
	return &zaiProvider{cfg: cfg, client: client, lookup: lookup}, nil
}

// zaiQuotaResponse is the quota envelope. The code reports the business
// result and the data carries the window list. The message field is localized,
// so it is never read or matched.
type zaiQuotaResponse struct {
	Code    *int          `json:"code"`
	Success *bool         `json:"success"`
	Data    *zaiQuotaData `json:"data"`
}

// zaiQuotaData holds the metered window list. The plan tier is not read: it
// does not change the allowance the windows carry.
type zaiQuotaData struct {
	Limits []zaiQuotaLimit `json:"limits"`
}

// zaiQuotaLimit is one metered window. The percentage is the percent already
// used, so the remaining percent is 100 minus that value. The reset time is
// epoch milliseconds and is not read: the seam bounds freshness on its own.
type zaiQuotaLimit struct {
	Type       string   `json:"type"`
	Unit       *int     `json:"unit"`
	Number     *int     `json:"number"`
	Percentage *float64 `json:"percentage"`
}

// Remaining fetches the quota endpoint and returns the remaining percent of
// the coding-plan prompt pool. The 5-hour window and the weekly window both
// gate admission, so the reading is the lower of the two and a missing window
// fails closed.
func (p *zaiProvider) Remaining(ctx context.Context) (float64, error) {
	token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
	if err != nil {
		return 0, fmt.Errorf("zai: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
	}
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + zaiQuotaPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("zai: build request: %w", err)
	}
	// The endpoint takes the Coding Plan key verbatim. A Bearer prefix makes
	// it refuse the request.
	req.Header.Set("authorization", token)
	req.Header.Set("Accept", zaiRequestContentType)

	resp, err := p.client.Do(req)
	if err != nil {
		// Fixed-text refusal or the bare transport cause: both the
		// redirect wrapper and url.Error quote a URL, and an admin-set
		// baseURL path or a poisoned Location can carry the API key.
		if errors.Is(err, errRedirectRefused) {
			return 0, errRedirectRefused
		}
		var targetErr *url.Error
		if errors.As(err, &targetErr) {
			return 0, fmt.Errorf("zai: request failed: %w", targetErr.Err)
		}
		return 0, fmt.Errorf("zai: request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxZaiResponseBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("zai: unexpected HTTP status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxZaiResponseBytes+1))
	if err != nil {
		return 0, fmt.Errorf("zai: read response: %w", err)
	}
	if len(body) > maxZaiResponseBytes {
		return 0, fmt.Errorf("zai: response exceeds %d bytes", maxZaiResponseBytes)
	}
	var document zaiQuotaResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return 0, fmt.Errorf("zai: decode response: %w", err)
	}
	// A business failure arrives as HTTP 200 with another code, so the code
	// decides whether the document is a reading at all.
	if document.Code == nil || *document.Code != zaiSuccessCode {
		code := -1
		if document.Code != nil {
			code = *document.Code
		}
		return 0, fmt.Errorf("zai: provider returned code %d", code)
	}
	if document.Success != nil && !*document.Success {
		return 0, errors.New("zai: provider reported a failed response")
	}
	if document.Data == nil {
		return 0, fmt.Errorf("%w: the quota document carries no window list", ErrInvalid)
	}
	return zaiRemaining(document.Data.Limits)
}

// zaiRemaining folds the limit rows into one remaining percent. Both prompt
// windows gate admission, so a missing window is an unknown allowance and
// fails closed, and the lower remaining percent wins so a fresh 5-hour window
// never hides a depleted weekly window.
func zaiRemaining(limits []zaiQuotaLimit) (float64, error) {
	windows := make(map[zaiWindow]float64, 2)
	for _, limit := range limits {
		switch limit.Type {
		case zaiLimitTypeTime:
			// Only the known monthly tool shape is skipped; any other
			// TIME_LIMIT shape fails closed.
			if limit.Unit == nil || limit.Number == nil ||
				*limit.Unit != zaiMonthlyToolUnit || *limit.Number != zaiMonthlyToolNumber {
				return 0, fmt.Errorf("%w: a tool limit entry has an unrecognized window", ErrInvalid)
			}
			continue
		case zaiLimitTypeTokens:
			// The individual prompt pool.
		case zaiLimitTypeCredit:
			// The team backend names the prompt pool CREDIT_LIMIT, and
			// this adapter covers individual plans only.
			return 0, fmt.Errorf("%w: a team plan limit entry is not supported", ErrInvalid)
		default:
			return 0, fmt.Errorf("%w: a limit entry has an unknown type", ErrInvalid)
		}
		window, ok := zaiWindowOf(limit)
		if !ok {
			return 0, fmt.Errorf("%w: a prompt limit entry has an unrecognized window", ErrInvalid)
		}
		if limit.Percentage == nil {
			return 0, fmt.Errorf("%w: a limit entry is missing its used percentage", ErrInvalid)
		}
		used := *limit.Percentage
		if math.IsNaN(used) || math.IsInf(used, 0) || used < 0 || used > 100 {
			return 0, fmt.Errorf("%w: used percentage %v is outside [0,100]", ErrInvalid, used)
		}
		if _, seen := windows[window]; seen {
			return 0, fmt.Errorf("%w: two limit entries describe the same window", ErrInvalid)
		}
		windows[window] = 100 - used
	}
	fiveHour, ok := windows[zaiWindowFiveHour]
	if !ok {
		return 0, fmt.Errorf("%w: the 5-hour prompt window is missing", ErrInvalid)
	}
	weekly, ok := windows[zaiWindowWeekly]
	if !ok {
		return 0, fmt.Errorf("%w: the weekly prompt window is missing", ErrInvalid)
	}
	return math.Min(fiveHour, weekly), nil
}

// zaiWindowOf names the window a prompt limit row meters. The 5-hour window
// is named by its unit and count; the weekly window by its unit alone, as the
// upstream client matches it. A row that names no known window is invalid
// rather than ignored, because an ignored window can be the depleted one.
func zaiWindowOf(limit zaiQuotaLimit) (zaiWindow, bool) {
	if limit.Unit == nil {
		return zaiWindowNone, false
	}
	switch *limit.Unit {
	case zaiWindowFiveHourUnit:
		if limit.Number != nil && *limit.Number == zaiWindowFiveHourNumber {
			return zaiWindowFiveHour, true
		}
	case zaiWindowWeeklyUnit:
		return zaiWindowWeekly, true
	}
	return zaiWindowNone, false
}
