"""Record the benchmark and product revisions used in a SQLite evaluation."""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import importlib.util
import json
import platform
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

EVALUATOR_ROOT = Path(__file__).resolve().parents[2]
RUNNER = Path("bench/sqlite_benchmark")
PROJECT_FILES = ("pyproject.toml", "uv.lock")


def _git(root: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(root), *args], capture_output=True, text=True
    )
    if proc.returncode:
        raise ValueError(proc.stderr.strip() or f"Git command failed in {root}")
    return proc.stdout.rstrip("\n")


def _head(root: Path) -> str:
    if Path(_git(root, "rev-parse", "--show-toplevel")).resolve() != root:
        raise ValueError(f"Expected the root of a Git checkout: {root}")
    return _git(root, "rev-parse", "--verify", "HEAD")


def _require_clean(root: Path, paths: list[str]) -> None:
    _git(root, "ls-files", "--error-unmatch", "--", *paths)
    changes = _git(
        root, "status", "--porcelain=v1", "--untracked-files=all", "--", *paths
    )
    if changes:
        raise ValueError(
            f"Benchmark inputs have uncommitted changes in {root}:\n{changes}"
        )


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _evaluator(manifest_path: Path, require_clean: bool) -> dict:
    root = EVALUATOR_ROOT
    commit = _head(root)
    manifest_path = manifest_path.resolve()
    runner_files = [root / "bench/__init__.py", *sorted((root / RUNNER).rglob("*.py"))]
    if require_clean:
        if not manifest_path.is_relative_to(root):
            raise ValueError(
                "A formal run requires a manifest committed in the evaluator checkout"
            )
        _require_clean(
            root,
            [
                str(RUNNER),
                "bench/__init__.py",
                str(manifest_path.relative_to(root)),
                *PROJECT_FILES,
            ],
        )
    digest = hashlib.sha256()
    for path in runner_files:
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        digest.update(bytes.fromhex(_sha256(path)))
    return {
        "evaluator_commit": commit,
        "evaluator_lock_sha256": _sha256(root / "uv.lock"),
        "runner_sha256": digest.hexdigest(),
        "manifest_sha256": _sha256(manifest_path),
    }


def _runtime() -> dict:
    dependencies = {}
    for name in ("pandas", "numpy", "sqlalchemy", "aiohttp"):
        try:
            dependencies[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            dependencies[name] = None
    return {
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "sqlite": sqlite3.sqlite_version,
        "platform": sys.platform,
        "machine": platform.machine(),
        "flags": {
            name: getattr(sys.flags, name)
            for name in ("optimize", "isolated", "utf8_mode", "hash_randomization")
        },
        "dependencies": dependencies,
    }


def _require_runtime(runtime: dict, manifest: dict, dependencies) -> None:
    pinned = manifest["evaluation"]["runtime"]
    for name in ("python", "sqlite"):
        if pinned[name] != runtime[name]:
            raise ValueError(f"Expected {name} {pinned[name]}, found {runtime[name]}")
    for name in dependencies:
        installed = runtime["dependencies"][name]
        expected = pinned["dependencies"][name]
        if installed != expected:
            raise ValueError(f"Expected {name} {expected}, found {installed}")


def build_settings(
    manifest_path: Path,
    manifest: dict,
    product_root: Path,
    product_commit: str,
    *,
    require_clean: bool = True,
) -> dict:
    """Identify the inputs before the first model request. Offline checks may inspect drafts."""
    product_root = product_root.resolve()
    head = _head(product_root)
    if not re.fullmatch(r"[0-9a-f]{40}", product_commit) or head != product_commit:
        raise ValueError(
            f"Expected product checkout at full commit {product_commit}, found {head}"
        )
    if manifest != json.loads(manifest_path.read_bytes()):
        raise ValueError("Loaded manifest differs from the file on disk")
    evaluator = _evaluator(manifest_path, require_clean)
    runtime = _runtime()
    if require_clean:
        _require_clean(product_root, ["src", *PROJECT_FILES])
        _require_runtime(runtime, manifest, runtime["dependencies"])
    return {
        **evaluator,
        "product_commit": head,
        "product_lock_sha256": _sha256(product_root / "uv.lock"),
        "runtime": runtime,
        "evaluation": manifest["evaluation"],
        "datasets": {
            "bird_dev_sqlite_revision": manifest["bird_dev_sqlite"]["revision"],
            "spider2_lite_sqlite_commit": manifest["spider2_lite_sqlite"][
                "upstream_commit"
            ],
            "spider2_lite_evaluator_sha256": manifest["spider2_lite_sqlite"][
                "evaluator_sha256"
            ],
        },
    }


def verify_rescore(settings: dict, manifest_path: Path) -> None:
    """Require the original evaluator, dataset manifest and scoring environment for replay."""
    for key, value in _evaluator(manifest_path, True).items():
        if settings.get(key) != value:
            raise ValueError(f"Saved run has different {key}")
    runtime = _runtime()
    scoring_dependencies = ("pandas", "numpy")
    _require_runtime(
        runtime, json.loads(manifest_path.read_bytes()), scoring_dependencies
    )
    saved = settings["runtime"]
    for name in ("python", "implementation", "sqlite"):
        if runtime[name] != saved.get(name):
            raise ValueError(f"Saved run has different {name}")
    for name in scoring_dependencies:
        if runtime["dependencies"][name] != saved["dependencies"].get(name):
            raise ValueError(f"Saved run has different {name}")


def bind_product(product_root: Path) -> None:
    """Select the product source before importing any Lang2SQL implementation."""
    src = product_root.resolve() / "src"
    package = src / "lang2sql"
    init = package / "__init__.py"
    if not init.is_file():
        raise ValueError(f"Missing product package: {init}")
    for name, module in tuple(sys.modules.items()):
        if name == "lang2sql" or name.startswith("lang2sql."):
            origin = getattr(module, "__file__", None)
            if not origin or not Path(origin).resolve().is_relative_to(package):
                raise ValueError(
                    f"{name} was already loaded from another checkout: {origin}"
                )
    sys.path.insert(0, str(src))
    importlib.invalidate_caches()
    spec = importlib.util.find_spec("lang2sql")
    if not spec or not spec.origin or Path(spec.origin).resolve() != init:
        sys.path.pop(0)
        raise ValueError(f"Python could not bind Lang2SQL to {package}")
