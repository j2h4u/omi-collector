# Agent Rules

## Architecture and code design

Apply Stratified Design throughout new development and refactoring, including
tests and automation. Keep operations at a consistent semantic level and hide
representation details behind small, meaningful interfaces. Separate calculations
from effects where this creates a useful boundary; do not add forwarding wrappers
or layers solely for structure. Preserve business invariants, effect order,
transactions, and cancellation behavior. Test observable behavior at these
boundaries. Use the `stratified-design` skill when available.

## Template parity

`python-docker-service-template` is the reference for tooling names and checks. Last
compared on 2026-12-29 against template `81b022f`. Deliberate divergences: Tach
uses an explicit per-module graph. The template uses layers and a public interface
pattern. The classifier skips heavy CI jobs for documentation-only changes. The
template uses `paths-ignore`. The template's OSV scanner is an optional additional
audit. The collector requires `gate-deps-vuln` with `pip-audit`. Mutation testing
is the project's own campaign outside `just gate-full`. Docker QA uses Python 3.15.
On the host, `.python-version` selects Python 3.14.
The independent Radon complexity ceiling remains an open
operator decision (OMIC-264). OMIC-32, triage of retained mutation evidence and
a bounded follow-up, is deferred by the operator's 2026-11-01 decision: preserve
the evidence and await an explicit choice before triage or a new campaign.

## Verification

This project uses hard gates. Do not weaken, skip, or locally suppress them to
make a change pass.

- `just gate-static` is the static gate: Ruff, preview complexity/refactor checks,
  production print guard, lock sync, types, imports, workflow lint, dependency
  hygiene, supply-chain pin checks, suppression budget, clone review, compile,
  dead-code checks, and packaging smoke must pass.
- Ruff complexity and unused-argument rules are blocking. Preview complexity
  rules that are not covered by Ruff prefixes are checked explicitly, but
  Ruff complexity is only an auxiliary lint signal.
- `just gate-crap` is the authoritative radon-backed CRAP threshold gate for
  every function. Coverage influences acceptance only through this CRAP score;
  there is no separate coverage floor.
- `just check-unit` is the targeted fast behavior lane; full verification already
  includes the complete suite through `just gate-crap`.
- `just gate-static` includes clone detection for maintained Python under `src/` and
  `scripts/`; review individual dispositions as described in
  [CODE_CLONES.md](docs/CODE_CLONES.md).
- `just gate-runtime-smoke` must pass for Docker runtime changes.
- `just gate-full` is the full local gate: `gate-static`, `gate-crap` (the complete
  pytest suite, coverage input, and CRAP threshold), `gate-deps-vuln`, and
  `gate-runtime-smoke` (Dockerfile and Compose validation, image build, and runtime
  checks). Do not rerun `check-unit` or `docker-build` separately as part of full
  verification; use them for focused checks.
- Iterate with targeted local checks. Push the change and open a PR. Merge to
  protected main once all required automated gates pass. After merge, pin a
  release containing the merged changes when available. Otherwise pin the
  exact merged commit. Verify it with the
  relevant `just gate-full` checks before installation. Reuse prior results
  only for byte-identical relevant inputs, with targeted checks covering any
  isolated later change.
  Install it through a reviewed transactional entry point that preserves
  service stop, migration, rollback, and storage-integrity checks. Record
  installation and service verification separately from CI results and pendant
  acceptance. Track pendant acceptance at the next offload. If it has not
  happened, keep it pending and follow up outside the PR, merge, and release
  path. See [edge.md](edge.md) for the workflow sequence.
- Use `uv` only. Keep `uv.lock` current and use hardlink mode outside Docker.
- Bound direct `uv run pytest` commands with `timeout --signal=TERM --kill-after=5s 600s`. The
  complete suite runs through the Justfile recipes with `full_suite_timeout` (1800 s): at idle
  priority it takes about 270-290 s on a quiet host and exceeded 600 s on a loaded one, while
  the 120 s per-test timeout stays the hang detector.
  If a tool returns a running session, poll it to completion or terminate it before moving on.
- The canonical full-project mutation campaign is the sole exception: run it
  through `just mutation` with one finite 24-hour GNU timeout and a five-second
  KILL grace. Keep the 120-second test timeout, 150-second targeted-mutant
  timeout, independent 600-second coverage scan, 60-second integration
  canary, and two workers. Declaration-time mutants and any mutant whose
  actual selection is the complete suite use a separate 600-second timeout:
  a retained clean baseline collected 2,298 tests (2,296
  passed, 2 skipped) in 287.25 seconds at nice 19/idle I/O; doubling that
  measured duration for two workers leaves about 25 seconds of margin. This
  diagnostic baseline is not a native mutation result. Earlier serial g082
  benchmarks took 103.67–104.88 seconds with different diagnostic flags; the
  cause of the timing difference is unconfirmed. A native two-worker attempt
  timed out at 150.57 seconds after pytest ran 148.85 seconds. Selecting
  `tests/` instead of all 2,294 IDs saved only 1.21 seconds in that older run.
  Default resume
  requires a matching clean committed campaign receipt; use `just mutation
  fresh` only after preserving prior evidence. Any incomplete campaign remains
  incomplete and must be inspected before resuming.
- Keep stable QA and runtime practices in `docs/BEST_PRACTICES.md`; keep this
  file compact.

Fix code until the gates pass. If a gate is wrong, change the gate deliberately
and explain why in the same change.

## GitHub maintenance during ongoing work

On the first substantive project work of each local day, run the full existing
GitHub Sweep for `j2h4u/omi-collector`. At coherent work-cluster boundaries,
check the latest sweep receipt in the conversation or handoff; if its date is
unknown or stale, run a fresh sweep. Use the sweep as the complete baseline and
query GitHub further only for a concrete coverage gap or actionable finding.

Treat safe Dependabot and other open PRs as active maintenance: review their
changes and current gates, resolve issues, and merge when safe without routine
approval. Record actionable failures in WorkGraph and resolve or delegate them;
do not merely list them. After push or PR/merge completion, and before claiming
there is no work, reconcile current GitHub PRs, security findings and comments
with WorkGraph, the checkout and applicable gates. Include the sweep check time
and unresolved actionable items in the handoff. A daily check alone does not
require the full test suite; real changes follow the existing verification gates.
