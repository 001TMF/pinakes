package main

import (
	"io"
	"os"
	"strings"
	"testing"
)

// captureStdout runs fn with os.Stdout redirected to a pipe and returns what it
// wrote. The config handlers write to os.Stdout directly, so this is how a test
// observes their output.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	orig := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	done := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	fn()
	_ = w.Close()
	os.Stdout = orig
	return <-done
}

// sandboxConfig points the key store at a temp XDG dir and clears the NCBI env
// vars so a test starts from a clean slate.
func sandboxConfig(t *testing.T) {
	t.Helper()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("PINAKES_NCBI_API_KEY", "")
	t.Setenv("PINAKES_NCBI_PROTEIN_API_KEY", "")
	t.Setenv("PINAKES_NCBI_VIRUS_API_KEY", "")
}

// TestConfigGetRedactsByDefault proves `config get <source>` never prints the full
// key, while `--reveal` does.
func TestConfigGetRedactsByDefault(t *testing.T) {
	sandboxConfig(t)
	const secret = "supersecretkey1234"

	// Set the key via the same stdin path the CLI uses.
	if code := configSetKey([]string{"ncbi"}, strings.NewReader(secret+"\n")); code != 0 {
		t.Fatalf("configSetKey exit = %d", code)
	}

	redacted := captureStdout(t, func() {
		if code := configGet([]string{"ncbi"}); code != 0 {
			t.Fatalf("configGet exit = %d", code)
		}
	})
	if strings.Contains(redacted, secret) {
		t.Fatalf("config get leaked the full key by default:\n%s", redacted)
	}
	if !strings.Contains(redacted, "1234") {
		t.Fatalf("config get should show the redacted last4, got:\n%s", redacted)
	}

	revealed := captureStdout(t, func() {
		if code := configGet([]string{"ncbi", "--reveal"}); code != 0 {
			t.Fatalf("configGet --reveal exit = %d", code)
		}
	})
	if !strings.Contains(revealed, secret) {
		t.Fatalf("config get --reveal should print the full key, got:\n%s", revealed)
	}
}

// TestConfigListNeverPrintsValue proves `config list` shows which sources have a
// key but NEVER the value (not even redacted).
func TestConfigListNeverPrintsValue(t *testing.T) {
	sandboxConfig(t)
	const secret = "listsecretvalue9999"
	if code := configSetKey([]string{"ncbi"}, strings.NewReader(secret+"\n")); code != 0 {
		t.Fatalf("configSetKey exit = %d", code)
	}

	out := captureStdout(t, func() {
		if code := configList(nil); code != 0 {
			t.Fatalf("configList exit = %d", code)
		}
	})
	if strings.Contains(out, secret) {
		t.Fatalf("config list leaked the key value:\n%s", out)
	}
	if strings.Contains(out, "9999") {
		t.Fatalf("config list leaked even the redacted last4:\n%s", out)
	}
	// It must report the keyed sources as having a key.
	if !strings.Contains(out, "ncbi-protein") || !strings.Contains(out, "ncbi-virus") {
		t.Fatalf("config list should list both NCBI sources:\n%s", out)
	}
	if !strings.Contains(out, "yes") {
		t.Fatalf("config list should mark a resolved key as yes:\n%s", out)
	}
}

// TestConfigSetKeyRejectsUnknownSource proves a non-keyed / unknown target is
// rejected before any write.
func TestConfigSetKeyRejectsUnknownSource(t *testing.T) {
	sandboxConfig(t)
	if code := configSetKey([]string{"pdb"}, strings.NewReader("x\n")); code == 0 {
		t.Fatal("config set-key pdb (auth:none) should be rejected")
	}
	if code := configSetKey([]string{"bogus"}, strings.NewReader("x\n")); code == 0 {
		t.Fatal("config set-key bogus should be rejected")
	}
}

// TestConfigSetKeyReadsFromStdinNotArgv proves the key comes from stdin: passing
// it as a second argv is a usage error (and would never be stored).
func TestConfigSetKeyReadsFromStdinNotArgv(t *testing.T) {
	sandboxConfig(t)
	// Two args -> usage error (the key must not be an argv arg).
	if code := configSetKey([]string{"ncbi", "would-be-key"}, strings.NewReader("")); code == 0 {
		t.Fatal("config set-key with a key argv arg should be a usage error")
	}
}
