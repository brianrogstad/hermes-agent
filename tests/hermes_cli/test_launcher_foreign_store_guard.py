"""A scratch home must never repoint the checkout's live launcher at its own Python."""
import json
from pathlib import Path

import pytest

from hermes_cli import _launchers
from tests.hermes_cli.test_source_launcher_publication import fixture_tree


def _live_launcher(out, python):
    out.mkdir(parents=True, exist_ok=True)
    target = out / "hermes"
    target.write_text(f"#!/bin/sh\nexec {python} -I -c 'pass' \"$@\"\n", encoding="utf-8")
    target.chmod(0o755)
    return target


@pytest.mark.platforms("posix")
def test_scratch_home_cannot_repoint_the_live_checkout_launcher(tmp_path, monkeypatch):
    # 2026-11-30: HERMES_HOME named a fake home with its own tools store while
    # repo_root was the real checkout, so stage_launcher bound the fake home's
    # Python into the real launcher; the home was deleted and three crons died.
    repo, fake_home, interpreter = fixture_tree(tmp_path, monkeypatch)
    fake_python = fake_home / "tools" / "python-fake" / "bin" / "python3"
    fake_python.parent.mkdir(parents=True)
    fake_python.symlink_to(interpreter)
    (fake_home / "tools" / "facts.json").write_text(
        json.dumps({"packages": {"python": {"entry": "python-fake"}}}), encoding="utf-8")
    real_python = tmp_path / "realhome" / "tools" / "python-real" / "bin" / "python3"
    real_python.parent.mkdir(parents=True)
    real_python.symlink_to(interpreter)
    launcher = _live_launcher(repo / ".hermes" / "bin", real_python)
    before = launcher.read_bytes()

    assert _launchers.stage_launcher("hermes", repo, repo / ".hermes" / "bin") is None
    assert launcher.read_bytes() == before
    assert str(fake_python) not in launcher.read_text(encoding="utf-8")


@pytest.mark.platforms("posix")
def test_owning_home_may_still_repin_and_same_store_repins(tmp_path, monkeypatch):
    repo, home, interpreter = fixture_tree(tmp_path, monkeypatch)
    store = home / "tools"
    for version in ("python-A", "python-B"):
        python = store / version / "bin" / "python3"
        python.parent.mkdir(parents=True)
        python.symlink_to(interpreter)
    out = repo / ".hermes" / "bin"
    (store / "facts.json").write_text(json.dumps({"packages": {"python": {"entry": "python-B"}}}), encoding="utf-8")
    launcher = _live_launcher(out, store / "python-A" / "bin" / "python3")
    assert _launchers.stage_launcher("hermes", repo, out) == launcher  # same store: repin
    assert "python-B" in launcher.read_text(encoding="utf-8")

    elsewhere = tmp_path / "elsewhere" / "python3"
    elsewhere.parent.mkdir()
    elsewhere.symlink_to(interpreter)
    _live_launcher(out, elsewhere)
    assert _launchers.stage_launcher("hermes", repo, out) is None
    assert _launchers.stage_launcher("hermes", repo, out, repin=True) == launcher  # owner heals


@pytest.mark.platforms("posix")
def test_borrowed_home_symlink_publishes_the_real_store_path(tmp_path, monkeypatch):
    # 2026-12-09: a worker ran with HOME=<scratch>/home, whose .hermes was a symlink to the
    # real one. Every ownership check resolved it and agreed it was the real home, but the
    # launcher was written with the symlink's path and died when the scratch was deleted.
    repo, home, interpreter = fixture_tree(tmp_path, monkeypatch)
    python = home / "tools" / "python-real" / "bin" / "python3"
    python.parent.mkdir(parents=True)
    python.symlink_to(interpreter)
    (home / "tools" / "facts.json").write_text(
        json.dumps({"packages": {"python": {"entry": "python-real"}}}), encoding="utf-8")
    borrowed = tmp_path / "scratch" / ".hermes"
    borrowed.parent.mkdir()
    borrowed.symlink_to(home)
    monkeypatch.setattr(_launchers, "store_root", lambda *a, **k: borrowed / "tools")

    out = repo / ".hermes" / "bin"
    out.mkdir(parents=True)
    for repin in (True, False):
        launcher = _launchers.stage_launcher("hermes", repo, out, repin=repin)
        text = launcher.read_text(encoding="utf-8")
        assert str(borrowed) not in text
        assert str(python.parent.resolve() / python.name) in text
