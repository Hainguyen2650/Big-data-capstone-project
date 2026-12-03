"""Create four offline worker archives from a local manifest and PDF directory."""
from __future__ import annotations

import argparse
import hashlib
import json
import zipfile
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True, help="UTF-8 JSONL with PDF metadata and local_path")
    parser.add_argument("--pdf-dir", type=Path, required=True, help="Root directory containing downloaded PDFs")
    parser.add_argument("--out", type=Path, default=Path("worker_packages"))
    parser.add_argument("--parts", type=int, default=4)
    args = parser.parse_args()
    if args.parts < 1:
        parser.error("--parts must be >= 1")

    docs = []
    for line_no, line in enumerate(args.manifest.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        doc = json.loads(line)
        for field in ("disclosure_id", "source_uri", "local_path"):
            if not doc.get(field):
                raise ValueError(f"manifest line {line_no}: missing {field}")
        path = (args.pdf_dir / doc["local_path"]).resolve()
        if not path.is_relative_to(args.pdf_dir.resolve()):
            raise ValueError(f"PDF path escapes --pdf-dir: {doc['local_path']}")
        if not path.is_file():
            raise FileNotFoundError(path)
        doc["_expected_sha256"] = (doc.get("file_sha256") or "").lower()
        doc["local_path"] = path.relative_to(args.pdf_dir.resolve()).as_posix()
        doc["_bytes"] = path.stat().st_size
        docs.append(doc)

    # Greedy size balancing keeps all four packages close in total bytes.
    bins: list[list[dict]] = [[] for _ in range(args.parts)]
    sizes = [0] * args.parts
    for doc in sorted(docs, key=lambda item: item["_bytes"], reverse=True):
        slot = min(range(args.parts), key=lambda idx: sizes[idx])
        bins[slot].append(doc)
        sizes[slot] += doc["_bytes"]

    args.out.mkdir(parents=True, exist_ok=True)
    for idx, group in enumerate(bins, 1):
        archive = args.out / f"ocr_worker_{idx:02d}_of_{args.parts:02d}.zip"
        partial = archive.with_suffix(".zip.partial")
        manifest_lines = []
        try:
            # PDF files are already compressed internally. ZIP_STORED avoids spending
            # CPU recompressing 20+ GiB and hashes each PDF during this single read.
            with zipfile.ZipFile(partial, "w", compression=zipfile.ZIP_STORED) as zf:
                package_dir = Path(__file__).resolve().parent
                for name in ("worker.py", "requirements.txt", "README.md"):
                    zf.write(package_dir / name, f"offline_ocr/{name}")
                for doc in group:
                    source = args.pdf_dir / doc["local_path"]
                    digest = hashlib.sha256()
                    info = zipfile.ZipInfo(f"input/{doc['local_path']}")
                    info.compress_type = zipfile.ZIP_STORED
                    with source.open("rb") as src, zf.open(info, "w") as dst:
                        for chunk in iter(lambda: src.read(4 * 1024 * 1024), b""):
                            digest.update(chunk)
                            dst.write(chunk)
                    sha = digest.hexdigest()
                    if doc["_expected_sha256"] and doc["_expected_sha256"] != sha:
                        raise ValueError(f"SHA-256 mismatch for {source}")
                    doc["file_sha256"] = sha
                    clean = {k: v for k, v in doc.items() if not k.startswith("_")}
                    manifest_lines.append(json.dumps(clean, ensure_ascii=False))
                zf.writestr("manifest.jsonl", "\n".join(manifest_lines) + "\n")
                zf.writestr("README.txt", "Giai nen; cai dat theo offline_ocr/README.md; chay: python offline_ocr/worker.py --input input --manifest manifest.jsonl --out output\n")
            partial.replace(archive)
        except Exception:
            partial.unlink(missing_ok=True)
            raise
        print(json.dumps({"archive": str(archive), "documents": len(group), "raw_bytes": sizes[idx - 1]}))


if __name__ == "__main__":
    main()
