package opensearch

import (
	"io"
	"strings"
	"testing"
)

func TestParseErrorMessage(t *testing.T) {
	// 回归测试：nil body 不应 panic
	if _, err := ParseErrorMessage(nil); err != ErrUnmarshalResponse {
		t.Fatalf("nil body err = %v, want ErrUnmarshalResponse", err)
	}

	// invalid JSON
	if _, err := ParseErrorMessage(io.NopCloser(strings.NewReader("{bad"))); err != ErrUnmarshalResponse {
		t.Fatalf("invalid json err = %v, want ErrUnmarshalResponse", err)
	}

	// valid JSON
	resp, err := ParseErrorMessage(io.NopCloser(strings.NewReader(`{"status":400,"error":{"type":"parsing_exception","reason":"bad query"}}`)))
	if err != nil {
		t.Fatalf("valid json err: %v", err)
	}
	if resp.Status != 400 || resp.Error.Type != "parsing_exception" {
		t.Fatalf("unexpected ErrorResponse: %+v", resp)
	}
}

func TestMergeOptions_Extra(t *testing.T) {
	// empty both
	got, err := MergeOptions("", "")
	if err != nil || got != "{}" {
		t.Fatalf("empty MergeOptions = (%q, %v), want ({}, nil)", got, err)
	}

	// wrapped mapping + unwrapped settings
	got, err = MergeOptions(
		`{"mappings":{"properties":{"title":{"type":"text"}}}}`,
		`{"number_of_shards":1}`,
	)
	if err != nil {
		t.Fatalf("wrapped MergeOptions err: %v", err)
	}
	if !strings.Contains(got, `"mappings"`) || !strings.Contains(got, `"settings"`) || !strings.Contains(got, `"number_of_shards"`) {
		t.Fatalf("unexpected merged body: %s", got)
	}

	// unwrapped mapping + wrapped settings
	got, err = MergeOptions(
		`{"properties":{"id":{"type":"keyword"}}}`,
		`{"settings":{"index":{"knn":true}}}`,
	)
	if err != nil {
		t.Fatalf("unwrapped MergeOptions err: %v", err)
	}
	if !strings.Contains(got, `"mappings"`) || !strings.Contains(got, `"knn":true`) {
		t.Fatalf("unexpected merged body: %s", got)
	}

	// invalid JSON
	if _, err := MergeOptions("{bad", ""); err == nil {
		t.Fatal("expected error for invalid mapping JSON")
	}
	if _, err := MergeOptions("", "{bad"); err == nil {
		t.Fatal("expected error for invalid settings JSON")
	}
}
