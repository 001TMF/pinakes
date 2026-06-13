package main

import "os"

// fileIsTerminal reports whether f is an interactive terminal (character device),
// using only the standard library — no golang.org/x/term dependency. It is used
// purely to decide whether to print a "paste the key" prompt; the key itself is
// always read line-wise from stdin regardless. A non-terminal stdin (a pipe or a
// redirected file) reads silently, which is the recommended way to set a key.
func fileIsTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}
