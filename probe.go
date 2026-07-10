package lamvmgr

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
)

// probeStatus is a MicroVM's self-reported busy/idle state, per the
// AgentCore Runtime /ping contract:
// https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-http-protocol-contract.html
type probeStatus string

const (
	probeStatusHealthy     probeStatus = "Healthy"
	probeStatusHealthyBusy probeStatus = "HealthyBusy"
)

// probeResponse is callProbe's decoded result. TimeOfLastUpdate is set only
// when the MicroVM's status just changed, per the /ping contract above; a
// nil value means "no change since the last probe".
type probeResponse struct {
	Status           probeStatus `json:"status"`
	TimeOfLastUpdate *int64      `json:"time_of_last_update"`
}

// callProbe issues a GET on cfg.Probe against microvmID's endpoint, using a
// freshly issued auth token, and decodes the response per the /ping
// contract above. Returns an error if the decoded Status isn't one of
// probeStatusHealthy/probeStatusHealthyBusy, rather than letting an
// unrecognized value be treated as idle by updateIdleState.
func (a *App) callProbe(ctx context.Context, microvmID, endpoint string, cfg *LifecycleConfig) (probeResponse, error) {
	token, err := a.createAuthToken(ctx, microvmID, cfg)
	if err != nil {
		return probeResponse{}, fmt.Errorf("create auth token for probe: %w", err)
	}

	target, err := parseMicrovmEndpoint(endpoint)
	if err != nil {
		return probeResponse{}, fmt.Errorf("invalid microvm endpoint %q: %w", endpoint, err)
	}
	target.Path = *cfg.Probe

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return probeResponse{}, fmt.Errorf("build probe request: %w", err)
	}
	req.Header.Set(headerProxyAuth, token)

	client := &http.Client{Transport: a.transport}
	resp, err := client.Do(req)
	if err != nil {
		return probeResponse{}, fmt.Errorf("probe %s: %w", microvmID, err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			slog.WarnContext(ctx, "close probe response body", "microvm_id", microvmID, "error", err)
		}
	}()

	if resp.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1024))
		if readErr != nil {
			return probeResponse{}, fmt.Errorf("probe %s: unexpected status %d (failed to read body: %w)", microvmID, resp.StatusCode, readErr)
		}
		return probeResponse{}, fmt.Errorf("probe %s: unexpected status %d: %s", microvmID, resp.StatusCode, body)
	}

	var out probeResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return probeResponse{}, fmt.Errorf("decode probe response for %s: %w", microvmID, err)
	}
	switch out.Status {
	case probeStatusHealthy, probeStatusHealthyBusy:
	default:
		return probeResponse{}, fmt.Errorf("probe %s: unexpected probe status %q", microvmID, out.Status)
	}
	return out, nil
}
