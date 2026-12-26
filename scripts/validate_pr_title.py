"""Validate that a pull request title can drive release-please."""

from __future__ import annotations

import argparse
import re
import sys
from typing import cast

RELEASABLE_TYPES = frozenset(
    {
        "build",
        "chore",
        "ci",
        "docs",
        "feat",
        "fix",
        "perf",
        "refactor",
        "revert",
        "style",
        "test",
    }
)

TITLE_PATTERN = re.compile(
    r"^(?P<type>[a-z]+)"
    r"(?:\([a-z0-9][a-z0-9._/-]*\))?"
    r"(?P<breaking>!)?"
    r"(?:\([a-z0-9][a-z0-9._/-]*\))?"
    r": (?P<description>\S.*)$"
)

_MAX_TITLE_LEN = 72


def validate_pr_title(title: str, *, allow_long_title: bool = False) -> tuple[bool, str]:
    normalized = title.strip()
    if not normalized:
        return False, "PR title is empty."

    if not allow_long_title and len(normalized) > _MAX_TITLE_LEN:
        return False, f"PR title longer than {_MAX_TITLE_LEN} characters ({len(normalized)})."

    match = TITLE_PATTERN.fullmatch(normalized)
    if match is None:
        return (
            False,
            (
                "PR title must look like 'fix: short description', 'feat(scope): short description', "
                "or 'feat(scope)!: breaking description'."
            ),
        )

    commit_type = match.group("type")
    if commit_type not in RELEASABLE_TYPES:
        allowed = ", ".join(sorted(RELEASABLE_TYPES))
        return False, f"Unsupported Conventional Commit type '{commit_type}'. Allowed types: {allowed}."

    return True, "PR title is releasable."


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--title", required=True, help="Pull request title to validate.")
    parser.add_argument("--allow-long-title", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    ok, message = validate_pr_title(cast("str", args.title), allow_long_title=cast("bool", args.allow_long_title))
    print(message, file=sys.stdout if ok else sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
