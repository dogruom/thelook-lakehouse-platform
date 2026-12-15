#!/usr/bin/env python3
"""Publish guard for the results dashboard: ``site/data/showcase.json`` must be a real snapshot.

Usage: ``python scripts/check_showcase.py [--path site/data/showcase.json]``. Exit 0 = publishable,
1 = refused (missing, unreadable, ``"sample": true``, or not a snapshot document). Used by
``.github/workflows/pages.yml`` so a sample or empty page can never be deployed.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


DEFAULT_PATH = Path("site/data/showcase.json")
REQUIRED_KEYS = ("schema_version", "generated_at", "kpis", "layers", "reconcile")


def check(path: Path) -> str | None:
    """``None`` when ``path`` is a publishable snapshot, else the reason it is refused."""
    if not path.is_file():
        return f"{path} is missing (run fetch_showcase.py after the final run)"
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return f"{path} is not readable JSON ({type(exc).__name__})"
    if not isinstance(document, dict):
        return f"{path} is not a JSON object"
    if document.get("sample") is True:
        return f"{path} is marked sample: true; sample data is never published"
    missing = [k for k in REQUIRED_KEYS if k not in document]
    if missing:
        return f"{path} lacks required keys: {', '.join(missing)}"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--path", type=Path, default=DEFAULT_PATH)
    args = parser.parse_args(argv)
    reason = check(args.path)
    if reason:
        sys.stderr.write(f"check_showcase: {reason}\n")
        return 1
    sys.stdout.write(f"check_showcase: {args.path} ok\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
