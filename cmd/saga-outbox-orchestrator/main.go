package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"runtime"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/sim"
)

const appVersion = "v1.0.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "simulate":
		runSimulate(os.Args[2:])
	case "version", "-v", "--version":
		fmt.Printf("saga-outbox-orchestrator %s (%s %s/%s)\n",
			appVersion, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}
}

func runSimulate(args []string) {
	fs := flag.NewFlagSet("simulate", flag.ExitOnError)
	outDir := fs.String("out-dir", "reports", "directory for generated Markdown and JSON reports")
	quiet := fs.Bool("quiet", false, "suppress per-scenario stdout summary")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	ctx := context.Background()
	rep, err := sim.RunAll(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "simulation error: %v\n", err)
		os.Exit(1)
	}

	jsonPath, mdPath, err := sim.WriteReports(rep, *outDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to write reports: %v\n", err)
		os.Exit(1)
	}

	if !*quiet {
		fmt.Printf("saga-outbox-orchestrator %s — Distributed Transaction Chaos Suite\n", appVersion)
		fmt.Printf("Runtime: %s (%s/%s, %d CPUs)\n\n", rep.GoVersion, rep.GOOS, rep.GOARCH, rep.NumCPU)
		for _, s := range rep.Scenarios {
			badge := "PASS"
			if !s.Passed {
				badge = "FAIL"
			}
			fmt.Printf("[%s] #%d %-48s (%6.2f ms)  %s\n", badge, s.ID, s.Name, s.DurationMS, s.Summary)
			if s.Error != "" {
				fmt.Printf("       error: %s\n", s.Error)
			}
		}
		fmt.Printf("\nSummary: %d/%d passed in %.2f ms\n", rep.PassedCount, rep.TotalScenarios, rep.TotalDurationMS)
		fmt.Printf("Reports:\n  - %s\n  - %s\n", mdPath, jsonPath)
	}

	if rep.FailedCount > 0 {
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`saga-outbox-orchestrator — Transactional Outbox Relay, Distributed Saga Compensator & Fencing-Token Coordinator

Usage:
  saga-outbox-orchestrator <command> [flags]

Commands:
  simulate   Run all 8 distributed transaction chaos & throughput scenarios and write reports
  version    Print version and Go runtime information`)
}
