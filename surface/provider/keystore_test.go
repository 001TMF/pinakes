package provider

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// TestLoadFileKeysRefusesWorldReadable proves a config file with group/world bits
// is refused (its keys dropped, a warning returned) so a leaked-permission secrets
// file is never honored.
func TestLoadFileKeysRefusesWorldReadable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mode bits not meaningful on windows")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("keys:\n  ncbi: SECRET\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	keys, warn, err := loadFileKeys(path)
	if err != nil {
		t.Fatalf("loadFileKeys: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("world-readable file should yield no keys, got %v", keys)
	}
	if warn == "" {
		t.Fatal("expected a permission warning for a world-readable file")
	}

	// Tightening to 0600 makes it honored.
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	keys, warn, err = loadFileKeys(path)
	if err != nil {
		t.Fatalf("loadFileKeys (0600): %v", err)
	}
	if warn != "" {
		t.Fatalf("0600 file should not warn, got %q", warn)
	}
	if keys["ncbi"] != "SECRET" {
		t.Fatalf("0600 file should yield the key, got %v", keys)
	}
}

// TestLoadFileKeysMissingFileIsNotError proves a missing config file is the
// normal no-key case, not an error.
func TestLoadFileKeysMissingFileIsNotError(t *testing.T) {
	keys, warn, err := loadFileKeys(filepath.Join(t.TempDir(), "nope.yaml"))
	if err != nil {
		t.Fatalf("missing file should not error: %v", err)
	}
	if warn != "" || len(keys) != 0 {
		t.Fatalf("missing file should yield ({}, \"\"): keys=%v warn=%q", keys, warn)
	}
}

// TestWriteKeyCreates0600 proves WriteKey creates the file at 0600 and the dir at
// 0700, and that DeleteKey removes it. Uses XDG_CONFIG_HOME to sandbox the path.
func TestWriteKeyCreates0600(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix mode bits not meaningful on windows")
	}
	tmp := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", tmp)

	if err := WriteKey("ncbi", "SECRET-KEY-1234"); err != nil {
		t.Fatalf("WriteKey: %v", err)
	}
	path := filepath.Join(tmp, "pinakes", "config.yaml")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat written config: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("config mode = %#o, want 0600", perm)
	}
	dirInfo, err := os.Stat(filepath.Join(tmp, "pinakes"))
	if err != nil {
		t.Fatalf("stat config dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("config dir mode = %#o, want 0700", perm)
	}

	// Read back through the resolver (env empty inside the sandbox).
	t.Setenv("PINAKES_NCBI_API_KEY", "")
	res, err := ResolveKeyFor("ncbi")
	if err != nil {
		t.Fatalf("ResolveKeyFor: %v", err)
	}
	if res.Key != "SECRET-KEY-1234" {
		t.Fatalf("resolved key = %q, want SECRET-KEY-1234", res.Key)
	}
	if res.Source != keyFromFile {
		t.Fatalf("resolved source = %q, want file", res.Source)
	}

	// A second WriteKey for a per-source override preserves the alias key.
	if err := WriteKey("ncbi-protein", "OVERRIDE-9999"); err != nil {
		t.Fatalf("WriteKey override: %v", err)
	}
	keys, _, err := loadFileKeys(path)
	if err != nil {
		t.Fatalf("loadFileKeys after override: %v", err)
	}
	if keys["ncbi"] != "SECRET-KEY-1234" || keys["ncbi-protein"] != "OVERRIDE-9999" {
		t.Fatalf("override clobbered the alias key: %v", keys)
	}

	// DeleteKey removes only the named key.
	removed, err := DeleteKey("ncbi-protein")
	if err != nil {
		t.Fatalf("DeleteKey: %v", err)
	}
	if !removed {
		t.Fatal("DeleteKey reported nothing removed")
	}
	keys, _, _ = loadFileKeys(path)
	if _, ok := keys["ncbi-protein"]; ok {
		t.Fatal("ncbi-protein key was not removed")
	}
	if keys["ncbi"] != "SECRET-KEY-1234" {
		t.Fatal("DeleteKey removed the wrong key")
	}

	// DeleteKey of a missing key is a no-op, not an error.
	removed, err = DeleteKey("ncbi-virus")
	if err != nil {
		t.Fatalf("DeleteKey missing: %v", err)
	}
	if removed {
		t.Fatal("DeleteKey reported a removal for a missing key")
	}
}

// TestEnvOutranksFileViaResolveKeyFor proves the env var overrides the on-disk
// file through the exported resolver.
func TestEnvOutranksFileViaResolveKeyFor(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", tmp)
	if err := WriteKey("ncbi", "FILE-VAL"); err != nil {
		t.Fatalf("WriteKey: %v", err)
	}
	t.Setenv("PINAKES_NCBI_API_KEY", "ENV-VAL")

	res, err := ResolveKeyFor("ncbi")
	if err != nil {
		t.Fatalf("ResolveKeyFor: %v", err)
	}
	if res.Key != "ENV-VAL" {
		t.Fatalf("env should outrank file: got %q", res.Key)
	}
	if res.Source != keyFromEnv {
		t.Fatalf("source = %q, want env", res.Source)
	}
}

// TestIsKeyTarget proves the CLI target validator accepts keyed sources + the ncbi
// alias and rejects unknown / non-keyed targets.
func TestIsKeyTarget(t *testing.T) {
	keyed := map[string]bool{"ncbi-protein": true, "ncbi-virus": true}
	cases := []struct {
		name string
		want bool
	}{
		{"ncbi-protein", true},
		{"ncbi-virus", true},
		{"ncbi", true},   // alias whose members are all keyed
		{"pdb", false},   // a real source but auth:none
		{"bogus", false}, // not a source
		{"", false},
	}
	for _, c := range cases {
		if got := isKnownKeyTarget(c.name, keyed); got != c.want {
			t.Errorf("isKnownKeyTarget(%q) = %v, want %v", c.name, got, c.want)
		}
	}
}
