# Merge, release, and device follow-up

Use targeted tests and linters during short development iterations. Before a
post-merge installation, the relevant `just gate-full` checks must pass. Reuse
prior results only for byte-identical relevant inputs, with targeted checks for
any isolated later change. Do not rerun the standalone unit or Docker build
recipes when `gate-crap` and `gate-runtime-smoke` already covered them.

Push the change and open a PR. Merge to protected main once all required
automated gates pass. Release from the merged code through the existing
release process.

After merge, pin a release containing the merged changes when available.
Otherwise pin the exact merged commit. Verify it with the relevant
`just gate-full` checks before installation. Install it through a reviewed
transactional entry point that retains service-stop, migration, rollback, and
storage-integrity checks. Record installation and service verification
separately from CI results and pendant acceptance.

Track pendant acceptance at the next offload. Keep it pending and follow up
outside the PR, merge, and release path if the offload has not happened.
