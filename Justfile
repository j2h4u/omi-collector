set shell := ["bash", "-uc"]
export UV_LINK_MODE := "hardlink"

# Wall-clock budget for one run of the complete test suite. At idle priority the suite takes about
# 270-290 s on a quiet host and needed more than 600 s on a loaded one. A hung test is caught by the
# 120 s per-test timeout; this bound only ends a run that will never finish.
full_suite_timeout := "1800"

# Show available repo commands.
default:
    @just --list

# Compile Python sources for syntax errors.
[group("Gates")]
gate-compile:
    uv run python -m compileall -q src scripts tests

# Verify uv.lock is synchronized with pyproject.toml.
[group("Gates")]
gate-lock:
    uv lock --check

# Lint with ruff across the whole repo.
[group("Gates")]
gate-lint:
    uv run ruff check src scripts tests

# Check formatting without writing.
[group("Gates")]
gate-format:
    uv run ruff format --no-preview --check src scripts tests

# Check import-layer architecture contracts.
[group("Gates")]
gate-import-contracts:
    uv run lint-imports

# Check declared module dependencies; import-contracts owns named architecture bans.
[group("Gates")]
gate-module-boundaries:
    uv run tach check

# Validate GitHub Actions workflow syntax and expressions.
[group("Gates")]
gate-workflows:
    uv run actionlint

# Guard obvious supply-chain drift in workflows and container image references.
[group("Gates")]
gate-supply-chain-pins:
    uv run python scripts/check_supply_chain_pins.py

# Keep inline suppression counts within their initial historical ceilings.
[group("Gates")]
gate-suppression-budget:
    uv run python scripts/check_suppression_budget.py

# Extended clone report; accepts --include-tests or explicit semantic/API options.
[group("Reports")]
report-clones *args:
    uv run --locked python -m scripts.clone_audit {{args}}

# Write optional design and maintainability reports for production code.
[group("Reports")]
report-fitness:
    @command -v jq >/dev/null || { printf '%s\n' 'report-fitness requires jq.' >&2; exit 1; }
    mkdir -p reports
    rm -f -- reports/fitness-pyscn.tmp.json reports/fitness-smellcheck.tmp.json
    uv run --locked pyscn analyze --select complexity,deadcode,cbo,lcom,deps,communities --min-complexity 0 --min-severity info --min-cbo 0 --json --output - src > reports/fitness-pyscn.tmp.json
    # Ruff already blocks bare or swallowed exceptions and mutable defaults.
    uv run --locked --group fitness smellcheck src --ignore SC602,SC701 --min-severity info --no-cache --fail-on error --format json > reports/fitness-smellcheck.tmp.json
    @jq -r 'if length == 0 then "Smellcheck: no findings." else group_by([.file, .pattern])[] | "\(.[0].file) · \(.[0].pattern): \(length) finding(s) [\(map(.line) | unique | map(tostring) | join(", "))]" end' reports/fitness-smellcheck.tmp.json
    @printf 'Fitness reports: %s\n' reports/fitness-pyscn.tmp.json reports/fitness-smellcheck.tmp.json

# Run an isolated, opt-in Hoglint experiment.
[group("Experiments")]
[positional-arguments]
experiment-hoglint *args="--help":
    uvx --isolated --python 3.14 --from hoglint==0.3.4 hoglint "$@"

# Scan production Python and scripts for source clones under the reviewed policy.
[group("Gates")]
gate-clones:
    uv run --locked python -m scripts.check_clones

# Audit locked registry dependencies; the exact pinned fork is checked by the source guard.
[group("Gates")]
gate-deps-vuln: gate-supply-chain-pins
    #!/usr/bin/env bash
    set -euo pipefail
    requirements="$(mktemp)"
    trap 'rm -f "$requirements"' EXIT
    uv export --locked --all-groups \
        --no-emit-project --no-emit-workspace --no-emit-local \
        --no-emit-package pytest-gremlins \
        --no-header --no-annotate --no-editable > "$requirements"
    uv run pip-audit -r "$requirements" --strict --no-deps --disable-pip

# Check declared Python dependencies against imports.
[group("Gates")]
gate-deps-usage:
    # Production cannot import dev tools; the full-tree pass also checks unused dependencies.
    uv run deptry src --ignore DEP002
    uv run deptry src scripts tests --per-rule-ignores 'DEP004=coverage|radon'

# Run the canonical static type checker on production code.
[group("Gates")]
gate-types:
    uv run basedpyright src/omi_collector scripts

# Type-check tests separately so production and fixture issues stay easy to read.
[group("Gates")]
gate-types-tests:
    uv run basedpyright tests --warnings

# Scan for dead code with vulture.
[group("Gates")]
gate-dead-code:
    uv run vulture

# Build and install the wheel in an isolated environment, then smoke the CLI.
[group("Gates")]
gate-package-smoke:
    uv run python scripts/check_packaging_smoke.py

# Auto-fix Ruff findings with safe fixes only, then format.
[group("Operations")]
fix:
    uv run ruff check --preview --fix src scripts tests
    uv run ruff format --no-preview src scripts tests

# Static quality gate.
[group("Gates")]
gate-static: gate-format gate-lint gate-lock gate-types gate-types-tests gate-import-contracts gate-module-boundaries gate-workflows gate-supply-chain-pins gate-suppression-budget gate-clones gate-deps-usage gate-compile gate-dead-code gate-package-smoke

# Unit tests.
[group("Checks on demand")]
check-unit:
    chrt --idle 0 nice -n 19 ionice -c 3 timeout --signal=TERM --kill-after=5s 600s uv run pytest -q -n auto -m "not slow"

# Create or resume the one frozen, durable full-project audit job.
[group("Checks on demand")]
[positional-arguments]
mutation mode='resume' *launch_args:
    #!/usr/bin/env bash
    set -euo pipefail
    mode="$1"
    shift
    case "$mode" in
        fresh|resume) ;;
        *) printf 'mutation mode must be resume or fresh.\n' >&2; exit 2 ;;
    esac
    chrt --idle 0 ionice -c 3 nice -n 19 uv run --frozen --no-sync python -m scripts.mutation_campaign launch --mode "$mode" "$@"

# Private child recipe; the job owner controls its lifetime and environment.
[private]
mutation-internal mode='resume':
    #!/usr/bin/env bash
    set -uo pipefail
    mkdir -p .gremlins_cache || exit 1
    exec 9>.gremlins_cache/full-audit.lock || exit 1
    if ! flock --nonblock 9; then
        printf 'Another full mutation audit is running.\n' >&2
        exit 1
    fi
    unset COVERAGE_FILE COVERAGE_PROCESS_START COVERAGE_RCFILE PYTHONHOME PYTHONOPTIMIZE PYTHONPATH PYTEST_DISABLE_PLUGIN_AUTOLOAD PYTEST_PLUGINS PYTEST_TIMEOUT
    export PYTEST_ADDOPTS='' COVERAGE_CORE=ctrace UV_LINK_MODE=hardlink LC_ALL=C.UTF-8 TZ=UTC
    declare -a cache_flags=() prepare_flags=()
    case "{{mode}}" in
        resume) ;;
        fresh)
            cache_flags=(--gremlin-clear-cache)
            prepare_flags=(--fresh)
            ;;
        *)
            printf 'mutation mode must be resume or fresh.\n' >&2
            exit 2
            ;;
    esac
    run_id="$(uv run --frozen --no-sync python -m scripts.mutation_campaign prepare --launcher-pid "$$" "${prepare_flags[@]}")" || exit 1
    log_file=".gremlins_cache/mutation-${run_id}.log"
    # pytest-gremlins keeps the 150s timeout for targeted mutants and applies
    # the separate 600s budget only to mutations that require the full suite.
    timeout --verbose --signal=TERM --kill-after=5s 24h uv run --frozen --no-sync pytest --gremlins "${cache_flags[@]}" tests |& tee "$log_file"
    statuses=("${PIPESTATUS[@]}")
    status="${statuses[0]}"
    if (( ${statuses[1]:-1} != 0 )); then
        printf 'Could not retain the mutation log.\n' >&2
        if (( status == 0 )); then status=1; fi
    fi
    finish_status=0
    uv run --frozen --no-sync python -m scripts.mutation_campaign finish --status "$status" || finish_status=$?
    if (( finish_status != 0 && finish_status != 3 )); then exit 1; fi
    if (( status == 0 && finish_status == 3 )); then status=3; fi
    exit "$status"

# Launch the full audit in a dedicated, controllable user scope.
[group("Operations")]
mutation-start:
    just mutation resume

# Launch a fresh audit in its dedicated user scope, preserving prior jobs.
[group("Operations")]
mutation-fresh-start:
    just mutation fresh

# Checkpoint-stop, resume, or inspect the sole managed mutation job.
[group("Operations")]
mutation-pause:
    uv run --frozen --no-sync python -m scripts.mutation_scope pause

[group("Operations")]
mutation-resume:
    uv run --frozen --no-sync python -m scripts.mutation_scope resume

[group("Operations")]
mutation-status:
    uv run --frozen --no-sync python -m scripts.mutation_scope status

# Test coverage report.
[group("Reports")]
report-coverage:
    chrt --idle 0 nice -n 19 ionice -c 3 timeout --signal=TERM --kill-after=5s {{full_suite_timeout}}s uv run pytest -n auto --cov=src/omi_collector --cov-report=term-missing

# Human CRAP report over the full suite.
[group("Reports")]
report-crap:
    chrt --idle 0 nice -n 19 ionice -c 3 timeout --signal=TERM --kill-after=5s {{full_suite_timeout}}s uv run pytest -n auto --cov=src/omi_collector --cov-report=term-missing --crap --crap-threshold=30 --crap-top-n=30

# Hard CRAP gate: every function must stay at or below CRAP 30.
[group("Gates")]
gate-crap:
    coverage_dir="$(mktemp -d /tmp/omi-collector-crap.XXXXXX)" || exit 1; \
    coverage_file="$coverage_dir/coverage.json"; \
    coverage_data_file="$coverage_dir/.coverage"; \
    trap 'rm -rf "$coverage_dir"' EXIT; \
    COVERAGE_FILE="$coverage_data_file" chrt --idle 0 nice -n 19 ionice -c 3 timeout --signal=TERM --kill-after=5s {{full_suite_timeout}}s uv run pytest -n auto --cov=src/omi_collector --cov-report=json:"$coverage_file"; pytest_status=$?; \
    if (( pytest_status != 0 )); then exit "$pytest_status"; fi; \
    chrt --idle 0 nice -n 19 ionice -c 3 uv run python -m scripts.crap_gate --coverage "$coverage_file" --src src/omi_collector --threshold 30

# Validate the collector package image and Compose file without running a service.
[group("Gates")]
gate-docker-config:
    timeout --signal=TERM --kill-after=5s 30s docker compose config --quiet
    timeout --signal=TERM --kill-after=5s 120s docker build --check .

# Build the collector package image.
[group("Operations")]
docker-build: gate-docker-config
    docker build --build-arg "SOURCE_REVISION=$(git rev-parse --verify 'HEAD^{commit}')" -t omi-collector:local .

# Recreate the local Docker service.
[group("Operations")]
docker-up:
    OMI_COLLECTOR_SOURCE_REVISION="$(git rev-parse --verify 'HEAD^{commit}')" docker compose up -d --force-recreate --remove-orphans --wait --wait-timeout 90

# CI-safe runtime smoke: build, start, wait for health, exercise the installed CLI, and clean up.
[group("Gates")]
gate-runtime-smoke: gate-docker-config
    #!/usr/bin/env bash
    set -euo pipefail
    export OMI_COLLECTOR_SOURCE_REVISION="$(git rev-parse --verify 'HEAD^{commit}')"
    project="omi-collector-qa-$$-$RANDOM"
    export OMI_COLLECTOR_IMAGE="omi-collector:$project"
    override=''
    cleanup() {
        status="$1"
        trap - EXIT INT TERM
        if [ -z "$override" ]; then
            exit "$status"
        fi
        if [ "$status" -ne 0 ]; then
            timeout --signal=TERM --kill-after=5s 30s docker compose -f docker-compose.yml -f "$override" -p "$project" ps || true
            timeout --signal=TERM --kill-after=5s 30s docker compose -f docker-compose.yml -f "$override" -p "$project" logs --no-color --timestamps --tail=200 || true
        fi
        if ! timeout --signal=TERM --kill-after=5s 120s docker compose -f docker-compose.yml -f "$override" -p "$project" down -v --remove-orphans; then
            printf 'Failed to clean up Docker project %s.\n' "$project" >&2
            if [ "$status" -eq 0 ]; then
                status=1
            fi
        fi
        if ! image_id="$(timeout --signal=TERM --kill-after=5s 30s docker image ls --quiet --filter "reference=$OMI_COLLECTOR_IMAGE")" || \
            { [ -n "$image_id" ] && ! timeout --signal=TERM --kill-after=5s 120s docker image rm "$OMI_COLLECTOR_IMAGE"; }; then
            printf 'Failed to clean up Docker image %s.\n' "$OMI_COLLECTOR_IMAGE" >&2
            if [ "$status" -eq 0 ]; then
                status=1
            fi
        fi
        if ! rm -f "$override"; then
            printf 'Failed to clean up Compose override %s.\n' "$override" >&2
            if [ "$status" -eq 0 ]; then
                status=1
            fi
        fi
        exit "$status"
    }
    trap 'cleanup "$?"' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    override="$(mktemp)"
    printf 'services:\n  omi-collector-qa:\n    image: %s\n' "$OMI_COLLECTOR_IMAGE" > "$override"
    timeout --signal=TERM --kill-after=5s 600s docker build --build-arg "SOURCE_REVISION=$OMI_COLLECTOR_SOURCE_REVISION" -t "$OMI_COLLECTOR_IMAGE" .
    timeout --signal=TERM --kill-after=5s 600s docker compose -f docker-compose.yml -f "$override" -p "$project" up -d --no-build --force-recreate --remove-orphans --wait --wait-timeout 90
    timeout --signal=TERM --kill-after=5s 30s docker compose -f docker-compose.yml -f "$override" -p "$project" exec -T --user 1000:1000 omi-collector-qa omi-collector health
    timeout --signal=TERM --kill-after=5s 30s docker compose -f docker-compose.yml -f "$override" -p "$project" exec -T --user 1000:1000 \
        -e "OMI_COLLECTOR_SOURCE_REVISION=$OMI_COLLECTOR_SOURCE_REVISION" \
        omi-collector-qa python - < scripts/check_docker_qa_state.py
    container_id="$(timeout --signal=TERM --kill-after=5s 30s docker compose -f docker-compose.yml -f "$override" -p "$project" ps --quiet omi-collector-qa)"
    state="$(timeout --signal=TERM --kill-after=5s 30s docker inspect --format='{{"{{.State.Running}} {{.State.Health.Status}}"}}' "$container_id")"
    if [[ "$state" != 'true healthy' ]]; then
        printf 'Docker project %s is not running and healthy: %s\n' "$project" "$state" >&2
        exit 1
    fi

# Full local gate: static checks, full-suite CRAP, locked dependency audit, and Docker runtime smoke.
[group("Gates")]
gate-full: gate-static gate-crap gate-deps-vuln gate-runtime-smoke

# Everything the PR and release metadata owe release-please before CI has to say no.
[group("Checks on demand")]
check-release-metadata title="" body="":
    #!/usr/bin/env bash
    set -euo pipefail
    base="$(git merge-base origin/main HEAD)"
    count="$(git rev-list --no-merges --count "${base}..HEAD")"
    title="{{title}}"
    if [ -z "${title}" ]; then
        title="$(git log -1 --format=%s HEAD)"
    fi
    head="$(git rev-parse HEAD)"
    uv run python scripts/validate_release_config.py
    uv run python scripts/validate_pr_title.py --title "${title}"
    uv run python -m scripts.validate_pr_commits --base-sha "${base}" --head-sha "${head}" --title-only-squash
    if [ -n "{{body}}" ]; then
        uv run python -m scripts.validate_release_notes --body-file "{{body}}" --commit-count "${count}" --base-sha "${base}" --head-sha "${head}"
    else
        printf '' | uv run python -m scripts.validate_release_notes --body-file - --commit-count "${count}" --base-sha "${base}" --head-sha "${head}"
    fi
