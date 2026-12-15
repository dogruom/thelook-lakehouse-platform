"""check_showcase: the publish guard refuses missing, sample and malformed snapshots."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

from .conftest import load_script


if TYPE_CHECKING:
    import pytest

mod = load_script("check_showcase")
GOOD = {"schema_version": 1, "generated_at": "x", "kpis": {}, "layers": {}, "reconcile": []}
REPO = Path(__file__).resolve().parents[3]


def _write(path: Path, doc: object) -> Path:
    path.write_text(json.dumps(doc), encoding="utf-8")
    return path


def test_real_snapshot_passes(tmp_path: Path) -> None:
    assert mod.check(_write(tmp_path / "s.json", GOOD)) is None


def test_missing_file_is_refused(tmp_path: Path) -> None:
    assert "missing" in mod.check(tmp_path / "nope.json")


def test_sample_is_refused(tmp_path: Path) -> None:
    assert "sample" in mod.check(_write(tmp_path / "s.json", {**GOOD, "sample": True}))


def test_malformed_and_incomplete_are_refused(tmp_path: Path) -> None:
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    assert "not readable" in mod.check(bad)
    assert "not a JSON object" in mod.check(_write(tmp_path / "l.json", []))
    assert "lacks" in mod.check(_write(tmp_path / "i.json", {"schema_version": 1}))


def test_main_exit_codes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    ok = _write(tmp_path / "ok.json", GOOD)
    sample = _write(tmp_path / "sample.json", {**GOOD, "sample": True})
    assert mod.main(["--path", str(ok)]) == 0
    assert mod.main(["--path", str(sample)]) == 1
    assert "sample" in capsys.readouterr().err


def test_committed_sample_file_is_refused_by_the_guard() -> None:
    sample = REPO / "site" / "data" / "showcase.sample.json"
    doc = json.loads(sample.read_text(encoding="utf-8"))
    assert doc["sample"] is True
    assert mod.check(sample) is not None


def test_workflow_guards_and_excludes_sample() -> None:
    text = (REPO / ".github" / "workflows" / "pages.yml").read_text(encoding="utf-8")
    assert "workflow_dispatch" in text
    assert "scripts/check_showcase.py" in text
    assert "rm -f _site/data/showcase.sample.json" in text
    assert "group: pages" in text
    for action in ("configure-pages", "upload-pages-artifact", "deploy-pages"):
        line = next(ln for ln in text.splitlines() if f"actions/{action}@" in ln)
        sha = line.split("@")[1].split()[0]
        assert len(sha) == 40 and set(sha) <= set("0123456789abcdef")
        assert "# v" in line
