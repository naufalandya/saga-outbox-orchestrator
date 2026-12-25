package sim

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestRunAllAndWriteReports(t *testing.T) {
	ctx := context.Background()
	rep, err := RunAll(ctx)
	if err != nil {
		t.Fatalf("RunAll failed: %v", err)
	}
	if rep.TotalScenarios != 8 {
		t.Fatalf("expected 8 scenarios, got %d", rep.TotalScenarios)
	}
	if rep.FailedCount != 0 || rep.PassedCount != 8 {
		for _, s := range rep.Scenarios {
			if !s.Passed {
				t.Errorf("scenario %d (%s) failed: %s", s.ID, s.Slug, s.Error)
			}
		}
		t.Fatalf("expected 8/8 passed, got %d/%d", rep.PassedCount, rep.TotalScenarios)
	}

	outDir := t.TempDir()
	jsonPath, mdPath, err := WriteReports(rep, outDir)
	if err != nil {
		t.Fatalf("WriteReports failed: %v", err)
	}

	jsonBytes, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json report: %v", err)
	}
	var decoded Report
	if err := json.Unmarshal(jsonBytes, &decoded); err != nil {
		t.Fatalf("unmarshal json report: %v", err)
	}
	if decoded.PassedCount != 8 {
		t.Fatalf("decoded json report passed_count=%d, want 8", decoded.PassedCount)
	}

	mdBytes, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("read markdown report: %v", err)
	}
	if !strings.Contains(string(mdBytes), "8 / 8 passed") {
		t.Fatalf("markdown report missing pass summary:\n%s", string(mdBytes))
	}
}
