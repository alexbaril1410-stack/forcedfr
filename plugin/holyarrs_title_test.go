package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHolyArrsTitleMetadataReturnsContextForDecision(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/titles/123" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Errorf("authorization header = %q", r.Header.Get("Authorization"))
		}
		_, _ = w.Write([]byte(`{"id":123,"kind":"movie","name":"Example","year":2024,"overview":"A bilingual story","original_language":"en","genres":["Drama"],"runtime_minutes":110}`))
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	title, err := client.titleMetadata(context.Background(), 123)
	if err != nil {
		t.Fatal(err)
	}
	if title.ID != 123 || title.Name != "Example" || title.OriginalLanguage == nil || *title.OriginalLanguage != "en" || title.RuntimeMinutes != 110 {
		t.Fatalf("title metadata = %+v", title)
	}
}

func TestHolyArrsTitleMetadataRejectsMismatchedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"id":999,"name":"Other"}`))
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.titleMetadata(context.Background(), 123); err == nil {
		t.Fatal("mismatched title response unexpectedly accepted")
	}
}
