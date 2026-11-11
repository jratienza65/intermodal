package railway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestBodyOverCapFailsWithoutRetry(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Write([]byte(`{"data":{"x":"` + strings.Repeat("a", 200) + `"}}`))
	}))
	defer srv.Close()
	c := New(Options{HTTPEndpoints: []string{srv.URL}, RPS: 1000, Burst: 1000, MaxResponseBytes: 100})

	err := c.Execute(context.Background(), Request{OpName: "op", Query: "q"}, nil)
	var be *BodyError
	if !errors.As(err, &be) || !be.TooLarge || be.Read != 101 || be.Op != "op" {
		t.Fatalf("err = %v, want a TooLarge BodyError", err)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("%d requests, want 1: an oversized body is not retried", n)
	}
	if !strings.Contains(err.Error(), "over the 100-byte cap") {
		t.Fatalf("message %q", err)
	}
}

func TestBodyCutShortIsReported(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		// Announce 100 bytes, send 10, then drop the connection.
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n" + `{"data":{"`))
	}))
	defer srv.Close()
	c := New(Options{HTTPEndpoints: []string{srv.URL}, RPS: 1000, Burst: 1000, MaxRetries: 1})

	err := c.Execute(context.Background(), Request{OpName: "op", Query: "q"}, nil)
	var be *BodyError
	if !errors.As(err, &be) || be.TooLarge || be.ContentLength != 100 || be.Read != 10 {
		t.Fatalf("err = %v, want a cut-short BodyError", err)
	}
	if n := hits.Load(); n != 2 {
		t.Fatalf("%d requests, want 2: a cut-off body is retried", n)
	}
	if !strings.Contains(err.Error(), "cut short") {
		t.Fatalf("message %q", err)
	}
}

func TestInvalidJSONIsBodyError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"data":{"x":`))
	}))
	defer srv.Close()
	c := fastClient(Auth{}, srv.URL)

	err := c.Execute(context.Background(), Request{OpName: "op", Query: "q"}, nil)
	var be *BodyError
	if !errors.As(err, &be) || be.Status != 200 || be.Op != "op" || be.Read != 13 {
		t.Fatalf("err = %v, want a decode BodyError", err)
	}
	if !strings.Contains(err.Error(), "unexpected end of JSON input") {
		t.Fatalf("message %q", err)
	}
}
