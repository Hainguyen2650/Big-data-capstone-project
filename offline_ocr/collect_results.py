"""Collect returned worker JSONL files into one Spark-readable directory."""
import argparse
import json
import shutil
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("results", nargs="+", type=Path, help="Worker result folders or extracted ZIP folders")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    seen = set()
    copied = 0
    errors = []
    for root in args.results:
        error_file = root / "errors.json"
        if error_file.exists():
            errors.extend(json.loads(error_file.read_text(encoding="utf-8")))
        for source in root.glob("**/*.jsonl"):
            if source.name in {"manifest.jsonl"}:
                continue
            if source.name in seen:
                raise ValueError(f"Duplicate document result filename: {source.name}")
            seen.add(source.name)
            shutil.copy2(source, args.out / source.name)
            copied += 1
    (args.out / "errors.json").write_text(json.dumps(errors, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"documents_returned": copied, "document_errors": len(errors), "output": str(args.out)}))
    if errors:
        raise SystemExit("Some worker documents failed; resolve/re-run them before ingest.")


if __name__ == "__main__":
    main()
