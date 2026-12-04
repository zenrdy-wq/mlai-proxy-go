package main

import "testing"

func TestParseArgsBeforeAndAfterSubcommand(t *testing.T) {
	// Exact pm2 command line currently running in production:
	a1, err := parseArgs([]string{"run", "--host", "127.0.0.1", "--port", "8899"})
	if err != nil {
		t.Fatal(err)
	}
	if a1.command != "run" || a1.host != "127.0.0.1" || a1.port != 8899 {
		t.Fatalf("unexpected parse result: %+v", a1)
	}

	// Flags before subcommand and with = syntax:
	a2, err := parseArgs([]string{"--port=9988", "--strategy", "spread", "--max-concurrency", "128", "run"})
	if err != nil {
		t.Fatal(err)
	}
	if a2.command != "run" || a2.port != 9988 || a2.strategy != "spread" || a2.maxConcurrency != 128 {
		t.Fatalf("unexpected parse result: %+v", a2)
	}

	// Default command with only flags:
	a3, err := parseArgs([]string{"--host", "0.0.0.0", "--port", "9000", "--model", "pixis"})
	if err != nil {
		t.Fatal(err)
	}
	if a3.command != "run" || a3.host != "0.0.0.0" || a3.port != 9000 || a3.model != "pixis" {
		t.Fatalf("unexpected parse result: %+v", a3)
	}

	// Doctor / status / key:
	for _, cmd := range []string{"doctor", "status", "key", "newkey", "models", "url", "config"} {
		a, err := parseArgs([]string{cmd})
		if err != nil || a.command != cmd {
			t.Fatalf("cmd=%s failed: a=%+v err=%v", cmd, a, err)
		}
	}
}
