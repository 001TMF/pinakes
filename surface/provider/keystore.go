package provider

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/pinakes/pinakes/connectors"
)

// ncbiAlias is the shared account alias both NCBI sources honor. A single NCBI
// account key raises the rate limit on BOTH E-utilities (ncbi-protein) and the
// Datasets v2 API (ncbi-virus), so the user sets ONE "ncbi" key and it resolves
// to both — unless a per-source override is present, which wins for that source.
const ncbiAlias = "ncbi"

// aliasMembers maps a shared account alias to the source ids it covers. Only the
// "ncbi" alias exists today (the two NCBI sources share one account). The resolver
// expands an alias key onto each member that lacks a per-source override.
var aliasMembers = map[string][]string{
	ncbiAlias: {"ncbi-protein", "ncbi-virus"},
}

// configFileMode is the required mode for the on-disk key file. Like an SSH
// private key, the file must be owner-read/write only (0600); a group- or
// world-readable file is refused (or warned about) because it would leak the key.
const configFileMode = 0o600

// configDirMode is the mode the ~/.config/pinakes directory is created with
// (owner rwx only).
const configDirMode = 0o700

// fileConfig is the on-disk config.yaml shape (yaml.v3). Only the keys block is
// read today; an unknown future block is ignored by yaml's default decoding.
//
//	keys:
//	  ncbi: "..."          # shared NCBI account key (both NCBI sources)
//	  ncbi-protein: "..."  # optional per-source override
type fileConfig struct {
	Keys map[string]string `yaml:"keys"`
}

// keySource enumerates where a key was found, for `pinakes config list`.
type keySource string

const (
	keyFromExplicit keySource = "explicit"
	keyFromEnv      keySource = "env"
	keyFromFile     keySource = "file"
	keyFromNone     keySource = ""
)

// configPath returns the path to the pinakes config.yaml under
// ${XDG_CONFIG_HOME:-~/.config}/pinakes/config.yaml. It does NOT create anything.
func configPath() (string, error) {
	dir, err := configDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "config.yaml"), nil
}

// configDir returns ${XDG_CONFIG_HOME:-~/.config}/pinakes.
func configDir() (string, error) {
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		return filepath.Join(xdg, "pinakes"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("provider: locate home dir for config: %w", err)
	}
	return filepath.Join(home, ".config", "pinakes"), nil
}

// envKeyFor returns the per-source environment variable name for a source id or
// alias: PINAKES_<ID>_API_KEY, with hyphens mapped to underscores and uppercased
// (e.g. "ncbi-protein" -> PINAKES_NCBI_PROTEIN_API_KEY, "ncbi" ->
// PINAKES_NCBI_API_KEY).
func envKeyFor(id string) string {
	up := strings.ToUpper(strings.ReplaceAll(id, "-", "_"))
	return "PINAKES_" + up + "_API_KEY"
}

// loadFileKeys reads and parses the config.yaml key map, enforcing the 0600
// permission requirement. It returns (keys, warning, error):
//   - a missing file is NOT an error: ({}, "", nil).
//   - a file with group/world bits set is REFUSED: its keys are dropped and a
//     warning is returned so the resolver can fall back to env/explicit while the
//     caller surfaces the advisory. (On Windows, where Unix mode bits are not
//     meaningful, the check is skipped.)
//   - a malformed file IS an error (fail loud — the user asked for a key).
func loadFileKeys(path string) (map[string]string, string, error) {
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]string{}, "", nil
		}
		return nil, "", fmt.Errorf("provider: stat config %q: %w", path, err)
	}
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			return map[string]string{}, fmt.Sprintf(
				"pinakes: ignoring %s — its mode %#o is group/world-accessible; run: chmod 600 %s",
				path, perm, path), nil
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("provider: read config %q: %w", path, err)
	}
	var fc fileConfig
	if err := yaml.Unmarshal(b, &fc); err != nil {
		return nil, "", fmt.Errorf("provider: parse config %q: %w", path, err)
	}
	if fc.Keys == nil {
		fc.Keys = map[string]string{}
	}
	return fc.Keys, "", nil
}

// keyedSourceIDs returns the set of source ids whose spec declares auth=="api_key".
// Only these sources can carry a key; the resolver and the CLI validate against it.
func keyedSourceIDs(specs []connectors.Spec) map[string]bool {
	out := make(map[string]bool)
	for _, s := range specs {
		if s.Auth == "api_key" {
			out[s.ID] = true
		}
	}
	return out
}

// resolveKeys computes the winning per-source key for every keyed source by
// precedence: explicit (the in-process Config.APIKeys map a flag/CLI sets) > env
// (the shared "ncbi" alias env AND the per-source env) > config file. The "ncbi"
// alias resolves onto BOTH NCBI sources unless a per-source value (at a
// higher-or-equal precedence layer) overrides it.
//
// For each keyed source the lookup order is, highest first:
//  1. explicit[source]              (per-source explicit)
//  2. explicit[alias]               (alias explicit, for an aliased source)
//  3. env PINAKES_<SOURCE>_API_KEY  (per-source env)
//  4. env PINAKES_<ALIAS>_API_KEY   (alias env, for an aliased source)
//  5. file keys[source]             (per-source file)
//  6. file keys[alias]              (alias file, for an aliased source)
//
// explicit and file are passed in (file via loadFileKeys) so this function does no
// I/O and is unit-testable. A source with no key at any layer is simply absent
// from the resolved map.
func resolveKeys(specs []connectors.Spec, explicit, fileKeys map[string]string, getenv func(string) string) map[string]string {
	if getenv == nil {
		getenv = os.Getenv
	}
	out := make(map[string]string)
	keyed := keyedSourceIDs(specs)
	for src := range keyed {
		alias := aliasFor(src)
		candidates := []string{
			explicit[src],
		}
		if alias != "" {
			candidates = append(candidates, explicit[alias])
		}
		candidates = append(candidates, getenv(envKeyFor(src)))
		if alias != "" {
			candidates = append(candidates, getenv(envKeyFor(alias)))
		}
		candidates = append(candidates, fileKeys[src])
		if alias != "" {
			candidates = append(candidates, fileKeys[alias])
		}
		for _, c := range candidates {
			if c != "" {
				out[src] = c
				break
			}
		}
	}
	return out
}

// resolvedKeySource reports, for one source, WHICH layer supplied its key (for
// `pinakes config list`/`get`). It mirrors resolveKeys' precedence but returns the
// origin rather than the value. It returns keyFromNone when no layer has a key.
func resolvedKeySource(src string, explicit, fileKeys map[string]string, getenv func(string) string) keySource {
	if getenv == nil {
		getenv = os.Getenv
	}
	alias := aliasFor(src)
	if explicit[src] != "" || (alias != "" && explicit[alias] != "") {
		return keyFromExplicit
	}
	if getenv(envKeyFor(src)) != "" || (alias != "" && getenv(envKeyFor(alias)) != "") {
		return keyFromEnv
	}
	if fileKeys[src] != "" || (alias != "" && fileKeys[alias] != "") {
		return keyFromFile
	}
	return keyFromNone
}

// aliasFor returns the shared account alias a source belongs to, or "" if the
// source has no alias. Today only the two NCBI sources alias to "ncbi".
func aliasFor(src string) string {
	for alias, members := range aliasMembers {
		for _, m := range members {
			if m == src {
				return alias
			}
		}
	}
	return ""
}

// isKnownKeyTarget reports whether name is a writable key target for the CLI: a
// keyed source id, or an alias whose members are all keyed sources. The CLI
// validates against this before writing so a typo can never silently create a
// dead key.
func isKnownKeyTarget(name string, keyed map[string]bool) bool {
	if keyed[name] {
		return true
	}
	if members, ok := aliasMembers[name]; ok {
		for _, m := range members {
			if !keyed[m] {
				return false
			}
		}
		return true
	}
	return false
}
