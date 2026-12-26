package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The busiest second's time was published as a string and stays one, though the description now says it may be null.
func TestTheGeneratorKeepsAPublishedTypeAndSaysWhenItsFieldIsGone(t *testing.T) {
	spec, err := os.ReadFile("../../spec/account-openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	make := func(spec []byte) (string, error) {
		path := filepath.Join(t.TempDir(), "openapi.json")
		if err := os.WriteFile(path, spec, 0o600); err != nil {
			t.Fatal(err)
		}
		src, err := run(path)
		return string(src), err
	}
	src, err := make(spec)
	if err != nil || !strings.Contains(strings.Join(strings.Fields(src), " "), "At string `json:\"at\"`") {
		t.Fatalf("At is no longer a string: %v", err)
	}
	gone := bytes.Replace(spec, []byte(`"at"`), []byte(`"when"`), 1)
	if bytes.Equal(gone, spec) {
		t.Fatal("nothing was renamed")
	}
	if _, err := make(gone); err == nil || !strings.Contains(err.Error(), "kept names no field usage.QuotePeak.at") {
		t.Fatalf("a kept field that is gone must stop the generator: %v", err)
	}
}
