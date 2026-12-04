package config

import "testing"

func TestTokenKeyMatchesPythonExactly(t *testing.T) {
	// Ensures exact parity with the legacy Python proxy's token cache key:
	// sha256(abspath(folder) + "|" + model)[:16]
	cases := []struct {
		folder string
		model  string
		want   string
	}{
		{"/root", "pixis-opus", "314c6b2dd4b60e89"},
		{"/root", "pixis-sol", "59c96de329e0a995"},
		{"/root", "pixis", "2cace59e84ea7ed7"},
	}
	for _, tc := range cases {
		if got := TokenKey(tc.folder, tc.model); got != tc.want {
			t.Errorf("TokenKey(%q, %q) = %q, want %q (Python compatibility mismatch)", tc.folder, tc.model, got, tc.want)
		}
	}
}

func TestModelValidation(t *testing.T) {
	for _, m := range []string{"pixis", "pixis-opus", "pixis-sol", "ml-ai-forge", "mlai-code"} {
		if !IsValidModel(m) {
			t.Errorf("expected %q to be valid", m)
		}
	}
	if IsFreeModel("mlai-code") {
		t.Errorf("mlai-code must not be treated as a free plan model (wire alias only)")
	}
	if _, ok := IsFrontierModel("claude-sonnet-5.5"); !ok {
		t.Errorf("expected claude-sonnet-5.5 to be classified as a frontier model")
	}
}
