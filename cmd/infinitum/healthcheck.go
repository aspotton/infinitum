package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// The container has no shell or curl. Probe only the local process and
// never follow a redirect or accept an unrelated service's HTTP 200.
func healthcheck(ctx context.Context, port int) error {
	client := http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/health", port), nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	var h struct{ Status, Runtime string }
	if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(&h) != nil || h.Status != "ok" || h.Runtime != "go" {
		return errors.New("local Infinitum Go service is unhealthy")
	}
	return nil
}
