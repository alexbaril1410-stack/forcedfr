package main

import (\n\t"encoding/json"\n\t"strings"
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


func TestHolyArrsNotificationUsesPluginTokenAndPlainText(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/plugin-hooks/notify" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer plugin-secret" {
			t.Errorf("authorization header was not set")
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type = %q", r.Header.Get("Content-Type"))
		}
		var got map[string]string
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		if got["subject"] != "Forced Detect : vérification nécessaire" || got["text"] != "Dune : piste forcée à vérifier." {
			t.Errorf("notification payload = %+v", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	client, err := newHolyArrsClient(srv.URL, "plugin-secret")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.notify(context.Background(), "Forced Detect : vérification nécessaire", "Dune : piste forcée à vérifier."); err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("notification endpoint was not called")
	}
}

func TestHolyArrsNotificationRejectsMarkupAndOversizedText(t *testing.T) {
	client, err := newHolyArrsClient("http://127.0.0.1:8080", "plugin-secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ subject, text string }{
		{"<b>unsafe</b>", "text"},
		{"subject", strings.Repeat("x", 1001)},
	} {
		if err := client.notify(context.Background(), tc.subject, tc.text); err == nil {
			t.Errorf("expected invalid notification to be rejected: %+v", tc)
		}
	}
}
