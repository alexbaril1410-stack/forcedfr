package main

import (
 "context"
 "fmt"
 "io"
 "net/http"
 "net/url"
 "strings"
 "time"
)

type holyArrsClient struct {
 baseURL string
 token string
 http *http.Client
}

func newHolyArrsClient(baseURL, token string) (*holyArrsClient, error) {
 baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
 token = strings.TrimSpace(token)
 u, err := url.Parse(baseURL)
 if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
  return nil, fmt.Errorf("invalid HolyArrs API target")
 }
 if token == "" { return nil, fmt.Errorf("HolyArrs plugin token is missing") }
 return &holyArrsClient{baseURL: baseURL, token: token, http: &http.Client{Timeout: 15 * time.Second}}, nil
}

func (c *holyArrsClient) get(ctx context.Context, apiPath string) ([]byte, error) {
 if c == nil { return nil, fmt.Errorf("HolyArrs API client is not configured") }
 if !strings.HasPrefix(apiPath, "/api/v1/") || strings.Contains(apiPath, "://") {
  return nil, fmt.Errorf("refusing non-API HolyArrs path")
 }
 req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+apiPath, nil)
 if err != nil { return nil, fmt.Errorf("build HolyArrs request: %w", err) }
 req.Header.Set("Authorization", "Bearer "+c.token)
 req.Header.Set("Accept", "application/json")
 resp, err := c.http.Do(req)
 if err != nil { return nil, fmt.Errorf("call HolyArrs API: %w", err) }
 defer resp.Body.Close()
 body, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
 if err != nil { return nil, fmt.Errorf("read HolyArrs response: %w", err) }
 if len(body) > 8<<20 { return nil, fmt.Errorf("HolyArrs response exceeds 8 MiB") }
 if resp.StatusCode < 200 || resp.StatusCode >= 300 { return nil, fmt.Errorf("HolyArrs API returned HTTP %d", resp.StatusCode) }
 return body, nil
}

func (c *holyArrsClient) downloadsView(ctx context.Context) ([]byte, error) {
 return c.get(ctx, "/api/v1/downloads/view")
}
