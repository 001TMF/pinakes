package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/pinakes/pinakes/surface/provider"
)

// runConfig implements `pinakes config <subcommand>`. It is a CLI-ONLY surface:
// it never appears in the frozen idl registry, so it is NOT an MCP tool and NOT a
// REST verb — the model can neither invoke it nor read a key through it. It runs
// BEFORE the engine is built (it needs no snapshot store and no network); it only
// reads the loaded connector specs to validate that a target is a real, keyed
// source.
//
// It deliberately takes the key ONLY from STDIN, never from argv, so a key never
// lands in the shell history or the process argument list (which is world-readable
// in /proc). args is os.Args[2:] (everything after "config"). It returns the
// process exit code.
func runConfig(args []string) int {
	if len(args) < 1 {
		configUsage(os.Stderr)
		return 2
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "set-key":
		return configSetKey(rest, os.Stdin)
	case "get":
		return configGet(rest)
	case "list":
		return configList(rest)
	case "unset":
		return configUnset(rest)
	case "-h", "--help", "help":
		configUsage(os.Stdout)
		return 0
	default:
		fmt.Fprintf(os.Stderr, "pinakes config: unknown subcommand %q\n\n", sub)
		configUsage(os.Stderr)
		return 2
	}
}

// configUsage prints the `pinakes config` subcommand help.
func configUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: pinakes config <subcommand>")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "manage optional upstream api keys (rate-limit only; never affects results)")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "subcommands:")
	fmt.Fprintln(w, "  set-key <source>      read a key from STDIN and store it (chmod 600)")
	fmt.Fprintln(w, "  get <source> [--reveal]  show the resolved key for a source (redacted)")
	fmt.Fprintln(w, "  list                  show which sources have a key resolved (never the value)")
	fmt.Fprintln(w, "  unset <source>        remove a stored key from the config file")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "<source> is a keyed source id (ncbi-protein, ncbi-virus) or the shared")
	fmt.Fprintln(w, "\"ncbi\" alias, which both NCBI sources honor. The key is read from STDIN")
	fmt.Fprintln(w, "ONLY — never passed as an argument. It raises your upstream rate limit and")
	fmt.Fprintln(w, "nothing else: results stay byte-identical and fully reproducible.")
}

// configSetKey handles `config set-key <source>`. It validates the target is a
// known keyed source (or the ncbi alias), reads the key from in (NOT argv), and
// writes it to the 0600 config.yaml, creating ~/.config/pinakes 0700.
func configSetKey(args []string, in io.Reader) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: pinakes config set-key <source>")
		return 2
	}
	target := args[0]
	if code := requireKeyTarget(target); code != 0 {
		return code
	}

	key, err := readKeyFromStdin(in)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pinakes config:", err)
		return 1
	}
	if key == "" {
		fmt.Fprintln(os.Stderr, "pinakes config: no key read from stdin (nothing written)")
		return 1
	}

	if err := provider.WriteKey(target, key); err != nil {
		fmt.Fprintln(os.Stderr, "pinakes config:", err)
		return 1
	}
	path, _ := provider.ConfigFilePath()
	fmt.Fprintf(os.Stdout, "stored key for %q in %s (mode 0600)\n", target, path)
	return 0
}

// configGet handles `config get <source> [--reveal]`. By default it prints the
// resolved key REDACTED ("…last4"); --reveal prints the full value (the only path
// that ever prints the secret, and only on explicit human request).
func configGet(args []string) int {
	reveal := false
	var target string
	for _, a := range args {
		switch a {
		case "--reveal":
			reveal = true
		default:
			if target != "" {
				fmt.Fprintln(os.Stderr, "usage: pinakes config get <source> [--reveal]")
				return 2
			}
			target = a
		}
	}
	if target == "" {
		fmt.Fprintln(os.Stderr, "usage: pinakes config get <source> [--reveal]")
		return 2
	}

	res, err := provider.ResolveKeyFor(target)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pinakes config:", err)
		return 1
	}
	for _, w := range res.Warnings {
		fmt.Fprintln(os.Stderr, w)
	}
	if res.Key == "" {
		fmt.Fprintf(os.Stdout, "%s: (no key resolved)\n", target)
		return 0
	}
	if reveal {
		fmt.Fprintf(os.Stdout, "%s: %s (from %s)\n", target, res.Key, res.Source)
		return 0
	}
	fmt.Fprintf(os.Stdout, "%s: %s (from %s)\n", target, provider.RedactKey(res.Key), res.Source)
	return 0
}

// configList handles `config list`. It prints every keyed source and whether a
// key is resolved for it, plus the origin layer — NEVER the value (not even
// redacted, to keep list output safe to paste).
func configList(args []string) int {
	if len(args) != 0 {
		fmt.Fprintln(os.Stderr, "usage: pinakes config list")
		return 2
	}
	rows, warnings, err := provider.ListResolvedKeys()
	if err != nil {
		fmt.Fprintln(os.Stderr, "pinakes config:", err)
		return 1
	}
	for _, w := range warnings {
		fmt.Fprintln(os.Stderr, w)
	}
	fmt.Fprintf(os.Stdout, "%-16s %-10s %s\n", "SOURCE", "KEY", "FROM")
	for _, r := range rows {
		status := "no"
		from := "-"
		if r.HasKey {
			status = "yes"
			from = string(r.Source)
		}
		fmt.Fprintf(os.Stdout, "%-16s %-10s %s\n", r.SourceID, status, from)
	}
	return 0
}

// configUnset handles `config unset <source>`. It removes the stored key for the
// target from the config file (env/explicit keys are not the file's to remove).
func configUnset(args []string) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: pinakes config unset <source>")
		return 2
	}
	target := args[0]
	if code := requireKeyTarget(target); code != 0 {
		return code
	}
	removed, err := provider.DeleteKey(target)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pinakes config:", err)
		return 1
	}
	if !removed {
		fmt.Fprintf(os.Stdout, "no stored key for %q in the config file\n", target)
		return 0
	}
	fmt.Fprintf(os.Stdout, "removed stored key for %q\n", target)
	return 0
}

// requireKeyTarget validates target is a writable key target (a keyed source id or
// the ncbi alias). It returns 0 when valid, else prints a helpful error and
// returns the exit code to use.
func requireKeyTarget(target string) int {
	ok, valid, err := provider.IsKeyTarget(target)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pinakes config:", err)
		return 1
	}
	if !ok {
		fmt.Fprintf(os.Stderr, "pinakes config: %q is not a key-capable source.\n", target)
		fmt.Fprintf(os.Stderr, "valid targets: %s\n", strings.Join(valid, ", "))
		return 2
	}
	return 0
}

// readKeyFromStdin reads a single key from in. When in is a terminal the prompt
// is printed to stderr; the key is read as one line. Echo-off is NOT used (no
// golang.org/x/term dependency): instead the key is read line-wise and the user is
// instructed to pipe it (`pinakes config set-key ncbi < keyfile` or via a here-
// string) to keep it off the screen and shell history. The trailing newline is
// trimmed; surrounding whitespace is stripped.
func readKeyFromStdin(in io.Reader) (string, error) {
	if f, ok := in.(*os.File); ok {
		if fileIsTerminal(f) {
			fmt.Fprintln(os.Stderr, "Paste the api key and press Enter (input is read from stdin):")
			fmt.Fprintln(os.Stderr, "(tip: pipe it instead — `pinakes config set-key ncbi < keyfile` — to keep it off-screen)")
		}
	}
	r := bufio.NewReader(in)
	line, err := r.ReadString('\n')
	if err != nil && err != io.EOF {
		return "", fmt.Errorf("read key from stdin: %w", err)
	}
	return strings.TrimSpace(line), nil
}
