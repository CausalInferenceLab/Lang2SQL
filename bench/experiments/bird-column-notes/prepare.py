"""Prepare the evaluator checkout and BIRD-only manifest for issue 377."""

import argparse
import json
import shutil
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
EVALUATOR = "99d0bda27590cd1bd8660dc218844d0cc491baa8"
PRODUCT = "9047b954761bd9fd0ccbba1e063e9d886e7d0a3f"
CSV_DIGEST = "abaddbf440d0d87f9b6c6fc547e7f29f695254d7b8c0b0734ad93803ede8d99a"


def prepare(root):
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True)
    if head.strip() != EVALUATOR:
        raise ValueError(f"Expected evaluator checkout at {EVALUATOR}")
    manifest = json.loads((root / "bench/sqlite-comparison-50x2.json").read_bytes())
    manifest["name"] = "BIRD Dev 50 with official column descriptions"
    manifest.pop("protocol_review")
    manifest.pop("offline_verification")
    manifest["baseline"] = {
        "repository": "https://github.com/jhpark324/Lang2SQL",
        "commit": PRODUCT,
    }
    manifest["case_count"] = 50
    spider = manifest["spider2_lite_sqlite"]
    spider.update(cases=[], database_sha256={}, gold_sha256={})
    evaluation = manifest["evaluation"]
    evaluation["bird_description_csv_sha256"] = CSV_DIGEST
    evaluation["api_call_budget"]["total"] = 400
    evaluation["scoring"]["denominator"].update(spider2_lite_sqlite=0, overall=50)
    subprocess.run(["git", "apply", str(HERE / "worker.patch")], cwd=root, check=True)
    shutil.copyfile(
        HERE / "bird_notes.py", root / "bench/sqlite_benchmark/bird_notes.py"
    )
    (root / "bench/bird-column-notes.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evaluator", type=Path)
    prepare(parser.parse_args().evaluator.resolve())
