package cli

import (
	"context"
	"fmt"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
)

// Run is the CLI surface entry point: a thin client over the ONE shared core
// handler (surface/core). args[0] is the verb — a CLIName from the generated flag
// table (gen_flags.go) — and args[1:] are its flags. Run executes the five-step
// pattern's surface half (idl/seam.go): PARSE the flags into the verb's idl request
// struct, hand it to the matching core handler method (which owns
// validate/coerce/resolve/translate), then RENDER the idl response — indented JSON
// on success, "<CODE>: <message>" on stderr on a refusal.
//
// The return value is the process exit code: 0 on success, nonzero on any failure
// (unknown verb, parse error, or a response carrying resp.Error). core never drifts
// between surfaces, so the Code printed here is identical to the one MCP and REST
// would render for the same condition; only the envelope differs.
func Run(ctx context.Context, h *core.Handler, args []string) int {
	if len(args) == 0 {
		return fail(fmt.Errorf("usage: pinakes <verb> [flags]; verbs: %s", verbList()))
	}
	verb := args[0]
	specs, ok := flagSpecs[verb]
	if !ok {
		return fail(fmt.Errorf("unknown verb %q; verbs: %s", verb, verbList()))
	}

	fs, bf, err := buildFlagSet(verb, specs)
	if err != nil {
		return fail(err)
	}
	fs.SetOutput(stderr)
	if err := fs.Parse(args[1:]); err != nil {
		// flag already printed the error and usage to stderr; just signal failure.
		return exitUsage
	}
	// The CLI verbs take flags only — no positional operands. Any token left after
	// the flag tail (e.g. `search --source-id mock junk`) is a malformed invocation;
	// refusing it here, before core, keeps a typo from being silently dropped and is
	// consistent with the other local parse failures (exitUsage). MCP/REST have no
	// positional tail, so this is a surface-local usage guard, not a parity divergence.
	if fs.NArg() > 0 {
		return fail(fmt.Errorf("verb %q takes no positional arguments; unexpected: %v", verb, fs.Args()))
	}
	if missing := requiredMissing(specs, bf); len(missing) > 0 {
		return fail(fmt.Errorf("verb %q is missing required flag(s): --%s", verb, joinFlags(missing)))
	}

	return dispatch(ctx, h, verb, bf)
}

// dispatch routes a parsed verb to its core handler method, building the verb's
// hand-written idl request from the bound flags (the per-field mapping in
// requests.go) and rendering the response. It is an explicit switch — reflection-
// free request handling, per the repo idiom — over the eight CLINames the generated
// flag table defines, so a verb in flagSpecs without a case here cannot compile away
// silently (the default guards it).
func dispatch(ctx context.Context, h *core.Handler, verb string, bf *boundFlags) int {
	switch verb {
	case "catalog":
		resp, err := h.Catalog(ctx, &idl.CatalogRequest{
			SourceID: bf.str("source-id"),
		})
		return render(resp, resp.Error, err)
	case "search":
		resp, err := h.Search(ctx, &idl.SearchRequest{
			SourceID:          bf.str("source-id"),
			Filters:           bf.flt("filters"),
			SnapshotVersion:   bf.str("snapshot-version"),
			RequestedAssembly: bf.str("requested-assembly"),
			Limit:             bf.integer("limit"),
			Cursor:            bf.str("cursor"),
		})
		return render(resp, resp.Error, err)
	case "get":
		resp, err := h.Get(ctx, &idl.GetRequest{
			SourceID:          bf.str("source-id"),
			IDs:               bf.strSlice("ids"),
			AsOfSnapshot:      bf.boolean("as-of-snapshot"),
			SnapshotVersion:   bf.str("snapshot-version"),
			RequestedAssembly: bf.str("requested-assembly"),
		})
		return render(resp, resp.Error, err)
	case "resolve":
		resp, err := h.Resolve(ctx, &idl.ResolveRequest{
			SourceID:        bf.str("source-id"),
			IDs:             bf.strSlice("ids"),
			ResolveTo:       bf.str("resolve-to"),
			AsOfSnapshot:    bf.boolean("as-of-snapshot"),
			SnapshotVersion: bf.str("snapshot-version"),
		})
		return render(resp, resp.Error, err)
	case "estimate":
		resp, err := h.Estimate(ctx, &idl.EstimateRequest{
			SourceID:        bf.str("source-id"),
			Filters:         bf.flt("filters"),
			SnapshotVersion: bf.str("snapshot-version"),
		})
		return render(resp, resp.Error, err)
	case "export":
		resp, err := h.Export(ctx, &idl.ExportRequest{
			SourceID:          bf.str("source-id"),
			Filters:           bf.flt("filters"),
			IDs:               bf.strSlice("ids"),
			OutputFormat:      bf.str("output-format"),
			SnapshotVersion:   bf.str("snapshot-version"),
			RequestedAssembly: bf.str("requested-assembly"),
		})
		return render(resp, resp.Error, err)
	case "jobs":
		resp, err := h.Jobs(ctx, &idl.JobsRequest{
			JobID:  bf.str("job-id"),
			Cancel: bf.boolean("cancel"),
		})
		return render(resp, resp.Error, err)
	case "verify":
		resp, err := h.Verify(ctx, &idl.VerifyRequest{
			Manifest: bf.byteSlice("manifest"),
		})
		return render(resp, resp.Error, err)
	default:
		// Unreachable: verb is a flagSpecs key (Run guards that) and the cases above
		// cover every key. Kept so an added verb without a case fails loudly.
		return fail(fmt.Errorf("verb %q has no handler", verb))
	}
}

// verbList returns the registered CLINames in the frozen registry's verb order, for
// usage messages. It reads idl.NewRegistry() (the single source of truth) rather
// than ranging the flagSpecs map, whose iteration order is nondeterministic.
func verbList() string {
	reg := idl.NewRegistry()
	order := []idl.Verb{
		idl.VerbCatalog, idl.VerbSearch, idl.VerbGet, idl.VerbResolve,
		idl.VerbEstimate, idl.VerbExport, idl.VerbJobs, idl.VerbVerify,
	}
	names := make([]string, 0, len(order))
	for _, v := range order {
		if s := reg.Spec(v); s != nil {
			names = append(names, s.CLIName)
		}
	}
	return joinFlags(names)
}

// joinFlags joins names with ", " without pulling in strings for a one-liner
// elsewhere; kept local so root.go has no extra import surface.
func joinFlags(names []string) string {
	out := ""
	for i, n := range names {
		if i > 0 {
			out += ", "
		}
		out += n
	}
	return out
}
