package tts

import (
	"os"
	"strings"
	"testing"
)

func TestSidecarRuntimeImageCopiesImportedModulesAndTests(t *testing.T) {
	data, err := os.ReadFile("../../services/tts-server/Dockerfile")
	if err != nil {
		t.Fatalf("read sidecar Dockerfile: %v", err)
	}
	dockerfile := string(data)

	for _, want := range []string{
		"COPY services/tts-server/log_diagnostics.py /app/log_diagnostics.py",
		"COPY services/tts-server/test_log_diagnostics.py /app/test_log_diagnostics.py",
		"COPY services/tts-server/test_log_diagnostics_auth_redaction.py /app/test_log_diagnostics_auth_redaction.py",
		"COPY services/tts-server/test_log_diagnostics_redaction.py /app/test_log_diagnostics_redaction.py",
	} {
		if !strings.Contains(dockerfile, want) {
			t.Fatalf("sidecar Dockerfile missing %q", want)
		}
	}
}

func TestDockerQARunsSidecarLogDiagnosticsTests(t *testing.T) {
	data, err := os.ReadFile("../../Makefile")
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	if !strings.Contains(string(data), "test_log_diagnostics*.py") {
		t.Fatal("make docker-qa must run sidecar log diagnostics tests")
	}
}

func TestCIDocsRunSidecarLogDiagnosticsTests(t *testing.T) {
	paths := []string{
		"../../.github/workflows/ci.yml",
		"../../README.md",
		"../../services/tts-server/AGENTS.md",
	}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			if !strings.Contains(string(data), "test_log_diagnostics*.py") {
				t.Fatalf("%s must include sidecar log diagnostics tests", path)
			}
		})
	}
}
