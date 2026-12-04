package main

import (
 "context"
 "net/http"
 "net/http/httptest"
 "strings"
 "testing"
)

func TestHolyArrsClientDownloadsViewUsesInjectedBearerToken(t *testing.T) {
 srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  if r.URL.Path != "/api/v1/downloads/view" { t.Fatalf("path = %q", r.URL.Path) }
  if got := r.Header.Get("Authorization"); got != "Bearer hap_test-token" { t.Fatalf("authorization = %q", got) }
  w.Header().Set("Content-Type", "application/json")
  _, _ = w.Write([]byte(`{"rows":[]}`))
 }))
 defer srv.Close()
 client, err := newHolyArrsClient(srv.URL, "hap_test-token")
 if err != nil { t.Fatal(err) }
 body, err := client.downloadsView(context.Background())
 if err != nil { t.Fatal(err) }
 if string(body) != `{"rows":[]}` { t.Fatalf("body = %s", body) }
}

func TestHolyArrsClientRejectsUnsafeTargetsAndPaths(t *testing.T) {
 if _, err := newHolyArrsClient("https://example.com", "hap_token"); err == nil { t.Fatal("expected HTTPS target to be rejected") }
 if _, err := newHolyArrsClient("http://localhost", ""); err == nil { t.Fatal("expected missing token to be rejected") }
 client, err := newHolyArrsClient("http://127.0.0.1:8080", "hap_token")
 if err != nil { t.Fatal(err) }
 if _, err := client.get(context.Background(), "http://evil.example/"); err == nil || !strings.Contains(err.Error(), "non-API") { t.Fatalf("unsafe path error = %v", err) }
}
