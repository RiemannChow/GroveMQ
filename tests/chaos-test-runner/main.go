// Command chaos-test-runner runs the broker's deterministic MQTT transport
// scenarios from a source checkout and writes the CI artifact.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"time"
)

func main() {
	scenario := flag.String("scenario", "baseline", "baseline, network-delay or network-loss")
	seconds := flag.Int("duration", 30, "seconds to exercise the transport")
	flag.Parse()
	switch *scenario {
	case "baseline", "network-delay", "network-loss":
	default:
		fmt.Fprintln(os.Stderr, "unsupported scenario:", *scenario)
		os.Exit(2)
	}
	if *seconds < 1 || *seconds > 3600 {
		fmt.Fprintln(os.Stderr, "duration must be 1..3600 seconds")
		os.Exit(2)
	}
	timeout := time.Duration(*seconds)*time.Second + time.Minute
	cmd := exec.Command("go", "test", "-count=1", "-timeout="+timeout.String(), "-run", "^TestQuickDeliveryChaos$", "./pkg/broker")
	cmd.Env = append(os.Environ(), "GROVEMQ_CHAOS_SCENARIO="+*scenario, fmt.Sprintf("GROVEMQ_CHAOS_SECONDS=%d", *seconds))
	output, err := cmd.CombinedOutput()
	fmt.Print(string(output))
	report := fmt.Sprintf("# MQTT delivery · %s\n\nDuration %d seconds\n\n```\n%s\n```\n", *scenario, *seconds, output)
	if writeErr := os.WriteFile("chaos-test-report-"+*scenario+".md", []byte(report), 0644); writeErr != nil {
		fmt.Fprintln(os.Stderr, writeErr)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
