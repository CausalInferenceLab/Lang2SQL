import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

from bench.sqlite_benchmark import versioning


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def checkout(root, files):
    root.mkdir()
    git(root, "init", "-q")
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    git(root, "add", ".")
    git(
        root,
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "-qm",
        "fixture",
    )
    return git(root, "rev-parse", "HEAD")


@pytest.fixture
def suite(tmp_path, monkeypatch):
    runtime = versioning._runtime()
    runtime["dependencies"] = {name: "1" for name in runtime["dependencies"]}
    monkeypatch.setattr(versioning, "_runtime", lambda: runtime)
    manifest = {
        "evaluation": {
            "runtime": {
                name: runtime[name] for name in ("python", "sqlite", "dependencies")
            }
        },
        "bird_dev_sqlite": {"revision": "bird-ref"},
        "spider2_lite_sqlite": {
            "upstream_commit": "spider-ref",
            "evaluator_sha256": "scorer-hash",
        },
    }
    product = tmp_path / "product"
    commit = checkout(
        product,
        {
            "src/lang2sql/__init__.py": "",
            "uv.lock": "product lock",
            "pyproject.toml": "",
        },
    )
    evaluator = tmp_path / "evaluator"
    checkout(
        evaluator,
        {
            "bench/__init__.py": "",
            "bench/sqlite_benchmark/runner.py": "answer = 1",
            "bench/manifest.json": json.dumps(manifest),
            "uv.lock": "evaluator lock",
            "pyproject.toml": "",
        },
    )
    monkeypatch.setattr(versioning, "EVALUATOR_ROOT", evaluator)
    return evaluator / "bench/manifest.json", manifest, product, commit


def test_replay_uses_only_evaluator_checkout(suite):
    path, _, product, commit = suite
    settings = versioning.build_settings(*suite)
    assert settings["product_commit"] == commit
    assert settings["evaluator_commit"] == git(path.parents[1], "rev-parse", "HEAD")
    assert settings["product_lock_sha256"] != settings["evaluator_lock_sha256"]
    assert settings["datasets"]["bird_dev_sqlite_revision"] == "bird-ref"
    product.rename(product.with_name("unmounted"))
    versioning.verify_rescore(settings, path)
    different = json.loads(json.dumps(settings))
    different["runtime"]["dependencies"]["pandas"] = "saved-version"
    with pytest.raises(ValueError, match="different pandas"):
        versioning.verify_rescore(different, path)


@pytest.mark.parametrize("commit", ["HEAD", "0" * 40])
def test_even_offline_check_requires_exact_product_head(suite, commit):
    with pytest.raises(ValueError, match="full commit"):
        versioning.build_settings(*suite[:3], commit, require_clean=False)


@pytest.mark.parametrize(
    ("root", "file"),
    [
        ("product", "src/lang2sql/untracked.py"),
        ("product", "pyproject.toml"),
        ("evaluator", "bench/sqlite_benchmark/untracked.py"),
        ("evaluator", "uv.lock"),
    ],
)
def test_formal_run_refuses_dirty_inputs(suite, root, file):
    path, _, product, _ = suite
    checkout_root = product if root == "product" else path.parents[1]
    (checkout_root / file).write_text("changed")
    with pytest.raises(ValueError, match="uncommitted changes"):
        versioning.build_settings(*suite)
    versioning.build_settings(*suite, require_clean=False)


def test_rescore_detects_committed_evaluator_change(suite):
    settings = versioning.build_settings(*suite)
    path = suite[0]
    root = path.parents[1]
    (root / "bench/sqlite_benchmark/runner.py").write_text("answer = 2")
    git(
        root,
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "-qam",
        "change",
    )
    with pytest.raises(ValueError, match="different evaluator_commit"):
        versioning.verify_rescore(settings, path)


def test_formal_run_requires_pinned_runtime(suite):
    path, manifest, product, commit = suite
    manifest["evaluation"]["runtime"]["sqlite"] = "wrong"
    path.write_text(json.dumps(manifest))
    root = path.parents[1]
    git(
        root,
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "-qam",
        "change runtime",
    )
    with pytest.raises(ValueError, match="Expected sqlite"):
        versioning.build_settings(path, manifest, product, commit)


def test_formal_run_requires_pinned_model_client(suite, monkeypatch):
    runtime = json.loads(json.dumps(versioning._runtime()))
    runtime["dependencies"]["aiohttp"] = "2"
    monkeypatch.setattr(versioning, "_runtime", lambda: runtime)
    with pytest.raises(ValueError, match="Expected aiohttp 1, found 2"):
        versioning.build_settings(*suite)


def test_product_binding_rejects_existing_imports_from_another_checkout(
    suite, monkeypatch
):
    product = suite[2]
    monkeypatch.setattr(sys, "path", list(sys.path))
    for name in tuple(sys.modules):
        if name == "lang2sql" or name.startswith("lang2sql."):
            monkeypatch.delitem(sys.modules, name)
    versioning.bind_product(product)
    assert Path(sys.path[0]) == product / "src"
    other_module = ModuleType("lang2sql.leaked")
    other_module.__file__ = __file__
    monkeypatch.setitem(sys.modules, other_module.__name__, other_module)
    with pytest.raises(ValueError, match="already loaded from another checkout"):
        versioning.bind_product(product)
