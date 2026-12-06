package redact

import (
	"strings"
	"testing"
)

func TestScrubStringAndSanitizeAttributes(t *testing.T) {
	raw := "Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9 and hf_1234567890abcdef and sk-abcdefghijkl123456"
	scrubbed := ScrubString(raw)
	if strings.Contains(scrubbed, "eyJhbGci") || strings.Contains(scrubbed, "hf_12345") || strings.Contains(scrubbed, "sk-abcdef") {
		t.Fatalf("expected secrets to be redacted, got: %s", scrubbed)
	}

	attrs := map[string]any{
		"gen_ai.prompt":                    "secret prompt",
		"prompt_tokens":                    42,
		"llm_d.epp.token_producer.backend": "hf_tokenizer",
		"authorization":                    "Bearer secret",
	}
	clean := SanitizeAttributes(attrs, true)
	if clean["gen_ai.prompt"] != "[REDACTED]" {
		t.Fatalf("expected gen_ai.prompt to be redacted")
	}
	if clean["prompt_tokens"] != 42 {
		t.Fatalf("expected prompt_tokens to be preserved")
	}
	if clean["authorization"] != "[REDACTED]" {
		t.Fatalf("expected authorization to be redacted")
	}
}

func TestSanitizeAttributesRecursive(t *testing.T) {
	attrs := map[string]any{
		"nested": map[string]any{
			"prompt": "sensitive user text",
			"header": "Bearer supersecrettoken12345",
		},
		"list": []any{
			"sk-1234567890abcdef",
			map[string]any{"secret_key": "top-secret"},
		},
		"tags": []string{"ok", "hf_abcdefghijkl1234"},
	}
	clean := SanitizeAttributes(attrs, true)
	nested := clean["nested"].(map[string]any)
	if nested["prompt"] != "[REDACTED]" {
		t.Fatalf("expected nested prompt to be redacted, got %v", nested["prompt"])
	}
	if strings.Contains(nested["header"].(string), "supersecrettoken") {
		t.Fatalf("expected nested bearer token to be scrubbed, got %v", nested["header"])
	}
	list := clean["list"].([]any)
	if strings.Contains(list[0].(string), "1234567890") {
		t.Fatalf("expected slice sk- token to be scrubbed, got %v", list[0])
	}
	nestedInList := list[1].(map[string]any)
	if nestedInList["secret_key"] != "[REDACTED]" {
		t.Fatalf("expected map inside slice secret_key to be redacted, got %v", nestedInList["secret_key"])
	}
	tags := clean["tags"].([]string)
	if strings.Contains(tags[1], "abcdefghijkl") {
		t.Fatalf("expected []string hf_ token to be scrubbed, got %v", tags[1])
	}
}
