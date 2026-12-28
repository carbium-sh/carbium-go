package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetWaitsOutABusyHostAndStopsAtAMissingFile(t *testing.T) {
	asked := map[string]int{}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked[r.URL.Path]++
		switch {
		case r.URL.Path == "/missing":
			w.WriteHeader(404)
		case asked[r.URL.Path] == 1:
			w.WriteHeader(503)
		default:
			w.Write([]byte("proto"))
		}
	}))
	defer s.Close()
	if b, err := get(s.URL + "/busy"); err != nil || string(b) != "proto" || asked["/busy"] != 2 {
		t.Errorf("a host busy once: %q, %v, asked %d times", b, err, asked["/busy"])
	}
	if _, err := get(s.URL + "/missing"); err == nil || err.Error() != "HTTP 404" || asked["/missing"] != 1 {
		t.Errorf("a missing file: %v, asked %d times", err, asked["/missing"])
	}
}
