package config

import (
	"testing"
)

func TestDefaultConfigValidates(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected Default() config to validate cleanly, got: %v", err)
	}
	if !cfg.IsModelAllowed("Qwen/Qwen2.5-0.5B-Instruct") {
		t.Fatalf("expected Qwen/Qwen2.5-0.5B-Instruct to be allowed")
	}
	if cfg.IsModelAllowed("Evil/ArbitraryModel") {
		t.Fatalf("expected arbitrary model to be rejected")
	}
}

func TestValidateUpstreamURLBlocksSSRF(t *testing.T) {
	cfg := Default()
	if err := cfg.ValidateUpstreamURL("http://169.254.169.254/latest/meta-data/"); err == nil {
		t.Fatalf("expected SSRF metadata IP to be rejected by allowlist")
	}
	if err := cfg.ValidateUpstreamURL("file:///etc/passwd"); err == nil {
		t.Fatalf("expected file:// scheme to be rejected")
	}
	if err := cfg.ValidateUpstreamURL("http://llm-d-router-epp.llm-d-pd-lab.svc.cluster.local:80"); err != nil {
		t.Fatalf("expected allowlisted in-cluster router URL to succeed: %v", err)
	}
}

func TestValidateRejectsDisallowedDefaultModel(t *testing.T) {
	cfg := Default()
	cfg.DefaultModel = "Evil/NotInAllowlist"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected Validate() to fail when DefaultModel is not in AllowedModels")
	}
}

func TestLoadFromEnvDisaggregatedSetFallback(t *testing.T) {
	t.Setenv("OBSERVER_DISAGGREGATEDSET_NAME", "")
	t.Setenv("OBSERVER_DISAGGREGATED_SET_NAME", "custom-pd-set")
	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv failed: %v", err)
	}
	if cfg.DisaggregatedSetName != "custom-pd-set" {
		t.Fatalf("expected DisaggregatedSetName=custom-pd-set, got %q", cfg.DisaggregatedSetName)
	}
}
