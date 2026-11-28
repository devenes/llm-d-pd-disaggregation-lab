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
