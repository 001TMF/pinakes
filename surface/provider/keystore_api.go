package provider

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"gopkg.in/yaml.v3"
)

// This file is the exported, CLI-facing surface over the (unexported) key
// resolver and storage in keystore.go. Everything here is CLI-ONLY plumbing —
// none of it is reachable from the idl registry, so it is NOT an MCP tool or a
// REST verb. A key never crosses into the engine's hash path through any of it.

// ConfigFilePath returns the on-disk config.yaml path
// (${XDG_CONFIG_HOME:-~/.config}/pinakes/config.yaml). It creates nothing.
func ConfigFilePath() (string, error) { return configPath() }

// RedactKey renders a key for display as "…last4" (or dots if too short). It is
// the only rendering used unless the user explicitly passes --reveal.
func RedactKey(key string) string { return redactKey(key) }

// KeyResolution is the resolved key for a single source, with its origin layer
// and any non-fatal warnings (e.g. a config file skipped for loose permissions).
type KeyResolution struct {
	// SourceID is the concrete source the key resolves to (never the alias).
	SourceID string
	// Key is the resolved value (empty when no layer supplied one).
	Key string
	// Source is which layer supplied the key: "explicit", "env", "file", or "".
	Source keySource
	// Warnings carries non-fatal advisories surfaced to stderr by the caller.
	Warnings []string
}

// KeyRow is one row of `pinakes config list`: a keyed source and whether a key is
// resolved for it, plus the origin layer. It NEVER carries the value.
type KeyRow struct {
	SourceID string
	HasKey   bool
	Source   keySource
}

// IsKeyTarget reports whether name is a writable key target (a keyed source id or
// the ncbi alias). It returns (ok, validTargets, error): validTargets is the
// sorted list of acceptable targets, for a helpful error message.
func IsKeyTarget(name string) (bool, []string, error) {
	specs, err := LoadSpecs()
	if err != nil {
		return false, nil, err
	}
	keyed := keyedSourceIDs(specs)
	valid := make([]string, 0, len(keyed)+len(aliasMembers))
	for id := range keyed {
		valid = append(valid, id)
	}
	for alias := range aliasMembers {
		valid = append(valid, alias)
	}
	sort.Strings(valid)
	return isKnownKeyTarget(name, keyed), valid, nil
}

// ResolveKeyFor resolves the winning key for a single source id or alias, applying
// the full precedence (explicit is empty here — the CLI never passes explicit
// flags; env > file). For an alias it resolves the alias's members and returns the
// first member that has a key (they share the account key, so any member's
// resolution is representative); per-member the per-source precedence still holds.
func ResolveKeyFor(target string) (KeyResolution, error) {
	specs, err := LoadSpecs()
	if err != nil {
		return KeyResolution{}, err
	}
	path, err := configPath()
	if err != nil {
		return KeyResolution{}, err
	}
	fileKeys, warn, err := loadFileKeys(path)
	if err != nil {
		return KeyResolution{}, err
	}
	var warnings []string
	if warn != "" {
		warnings = append(warnings, warn)
	}

	// Map an alias target onto a representative concrete source for resolution.
	src := target
	if members, ok := aliasMembers[target]; ok && len(members) > 0 {
		src = members[0]
	}

	resolved := resolveKeys(specs, nil, fileKeys, os.Getenv)
	origin := resolvedKeySource(src, nil, fileKeys, os.Getenv)
	return KeyResolution{
		SourceID: src,
		Key:      resolved[src],
		Source:   origin,
		Warnings: warnings,
	}, nil
}

// ListResolvedKeys returns one KeyRow per keyed source (sorted by id), reporting
// whether a key resolves and from which layer — NEVER the value. The second return
// is any non-fatal warnings (e.g. a loose-permission config file).
func ListResolvedKeys() ([]KeyRow, []string, error) {
	specs, err := LoadSpecs()
	if err != nil {
		return nil, nil, err
	}
	path, err := configPath()
	if err != nil {
		return nil, nil, err
	}
	fileKeys, warn, err := loadFileKeys(path)
	if err != nil {
		return nil, nil, err
	}
	var warnings []string
	if warn != "" {
		warnings = append(warnings, warn)
	}

	keyed := keyedSourceIDs(specs)
	ids := make([]string, 0, len(keyed))
	for id := range keyed {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	resolved := resolveKeys(specs, nil, fileKeys, os.Getenv)
	rows := make([]KeyRow, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, KeyRow{
			SourceID: id,
			HasKey:   resolved[id] != "",
			Source:   resolvedKeySource(id, nil, fileKeys, os.Getenv),
		})
	}
	return rows, warnings, nil
}

// WriteKey stores key for target (a keyed source id or the ncbi alias) in the
// config.yaml, creating ~/.config/pinakes 0700 and the file 0600. It rewrites the
// whole file preserving any other keys, and re-asserts 0600 on the result so a
// pre-existing loose file is tightened. It does NOT validate target — the CLL
// validates via IsKeyTarget before calling.
func WriteKey(target, key string) error {
	dir, err := configDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, configDirMode); err != nil {
		return fmt.Errorf("provider: create config dir %q: %w", dir, err)
	}
	path := filepath.Join(dir, "config.yaml")

	keys, err := readKeysPreservePerms(path)
	if err != nil {
		return err
	}
	keys[target] = key

	if err := writeKeysFile(path, keys); err != nil {
		return err
	}
	return nil
}

// DeleteKey removes target's key from the config file. It returns (removed, error):
// removed is false when there was no such key (a no-op, not an error).
func DeleteKey(target string) (bool, error) {
	path, err := configPath()
	if err != nil {
		return false, err
	}
	keys, err := readKeysPreservePerms(path)
	if err != nil {
		return false, err
	}
	if _, ok := keys[target]; !ok {
		return false, nil
	}
	delete(keys, target)
	if err := writeKeysFile(path, keys); err != nil {
		return false, err
	}
	return true, nil
}

// readKeysPreservePerms reads the existing key map for a rewrite. Unlike
// loadFileKeys (which REFUSES a loose-permission file at resolve time), a write
// path must still read a loose file so it can tighten it — but it fails on a
// malformed file rather than clobbering it. A missing file yields an empty map.
func readKeysPreservePerms(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]string{}, nil
		}
		return nil, fmt.Errorf("provider: read config %q: %w", path, err)
	}
	var fc fileConfig
	if err := yaml.Unmarshal(b, &fc); err != nil {
		return nil, fmt.Errorf("provider: parse config %q: %w", path, err)
	}
	if fc.Keys == nil {
		fc.Keys = map[string]string{}
	}
	return fc.Keys, nil
}

// writeKeysFile writes the key map to path as config.yaml at mode 0600. It writes
// to a temp file in the same dir and renames, so a crash never leaves a truncated
// secrets file, and it chmods the result to 0600 even if the umask would loosen it.
func writeKeysFile(path string, keys map[string]string) error {
	out, err := yaml.Marshal(fileConfig{Keys: keys})
	if err != nil {
		return fmt.Errorf("provider: marshal config: %w", err)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".config-*.yaml")
	if err != nil {
		return fmt.Errorf("provider: create temp config: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename

	if err := tmp.Chmod(configFileMode); err != nil {
		tmp.Close()
		return fmt.Errorf("provider: chmod temp config: %w", err)
	}
	if _, err := tmp.Write(out); err != nil {
		tmp.Close()
		return fmt.Errorf("provider: write temp config: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("provider: close temp config: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("provider: install config %q: %w", path, err)
	}
	// Re-assert the mode on the final path (rename preserves the temp's mode, but a
	// pre-existing path with looser perms could survive on some platforms).
	if err := os.Chmod(path, configFileMode); err != nil {
		return fmt.Errorf("provider: chmod config %q: %w", path, err)
	}
	return nil
}
