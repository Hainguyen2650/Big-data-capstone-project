"""Offline PDF-to-Bronze-page JSONL worker. No MinIO, DB, Spark, or Docker access."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import fitz

EXTRACTOR_VERSION = "bronze-pdf-v2"
OCR_VERSION = "PaddleOCR-PP-Structure-2.7.3"


class TableParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows, self.row, self.cell = [], [], []
        self.in_row = self.in_cell = False

    def handle_starttag(self, tag, _attrs):
        if tag.lower() == "tr":
            self.in_row, self.row = True, []
        elif tag.lower() in {"td", "th"} and self.in_row:
            self.in_cell, self.cell = True, []

    def handle_data(self, data):
        if self.in_cell:
            self.cell.append(data)

    def handle_endtag(self, tag):
        tag = tag.lower()
        if tag in {"td", "th"} and self.in_cell:
            self.row.append(" ".join("".join(self.cell).split()))
            self.in_cell = False
        elif tag == "tr" and self.in_row:
            if self.row:
                self.rows.append(self.row)
            self.in_row = False


def jsonable(value: Any) -> Any:
    if hasattr(value, "tolist"):
        return value.tolist()
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [jsonable(v) for v in value]
    if hasattr(value, "item"):
        return value.item()
    return value


def extract(doc: dict, pdf_path: Path, run_id: str, dpi: int, page_indices: list[int] | None = None) -> list[dict]:
    digest = hashlib.sha256()
    with pdf_path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    file_sha = digest.hexdigest()
    if doc.get("file_sha256") and doc["file_sha256"].lower() != file_sha:
        raise ValueError(f"SHA-256 mismatch: {pdf_path}")
    pdf = fitz.open(pdf_path)
    ocr, structure = None, None
    use_gpu = os.getenv("OFFLINE_OCR_USE_GPU", "0").strip().lower() in {"1", "true", "yes"}
    rows = []
    try:
        for page_index in (page_indices if page_indices is not None else range(pdf.page_count)):
            page = pdf.load_page(page_index)
            native = page.get_text("text").strip()
            blocks, tables, table_status = [], [], "no_table_detected"
            if len(native) >= 50:
                method, text, engine = "pymupdf_text_layer", native, "PyMuPDF"
                sequence = 0
                for raw in page.get_text("dict").get("blocks", []):
                    if raw.get("type") != 0:
                        continue
                    for line in raw.get("lines", []):
                        for span in line.get("spans", []):
                            value = span.get("text", "").strip()
                            if value:
                                blocks.append({"sequence": sequence, "text": value, "confidence": None,
                                               "bbox_pdf_points": [round(float(n), 2) for n in span["bbox"]]})
                                sequence += 1
                try:
                    finder = page.find_tables()
                    for ix, table in enumerate(finder.tables if finder else []):
                        tables.append({"table_index": ix, "html": None,
                                       "rows": [[str(c or "") for c in r] for r in (table.extract() or [])],
                                       "confidence_mean": None})
                    if tables:
                        table_status = "native_tables_extracted"
                except Exception:
                    table_status = "native_table_detection_failed"
                engine_version = f"PyMuPDF-{fitz.VersionBind}"
            else:
                if ocr is None:
                    os.environ.setdefault("PADDLE_PDX_ENABLE_MKLDNN_BYDEFAULT", "False")
                    from paddleocr import PaddleOCR, PPStructure
                    ocr = PaddleOCR(lang="vi", show_log=False, use_gpu=use_gpu)
                    structure = PPStructure(lang="en", show_log=False, use_gpu=use_gpu)
                scale = dpi / 72
                pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale), alpha=False)
                with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as temp:
                    image = temp.name
                try:
                    pix.save(image)
                    prediction = jsonable(ocr.ocr(image, cls=True) or [])
                    struct_pred = jsonable(structure(image) or [])
                finally:
                    Path(image).unlink(missing_ok=True)
                texts = []
                for item in (prediction[0] if prediction else []) or []:
                    try:
                        polygon, recognized = item
                        value, confidence = recognized
                    except (TypeError, ValueError):
                        continue
                    if not value:
                        continue
                    texts.append(str(value))
                    points = [[round(float(x) / scale, 2), round(float(y) / scale, 2)] for x, y in polygon]
                    box = ([min(p[0] for p in points), min(p[1] for p in points),
                            max(p[0] for p in points), max(p[1] for p in points)] if points else [])
                    blocks.append({"sequence": len(blocks), "text": str(value),
                                   "confidence": round(float(confidence), 6) if confidence is not None else None,
                                   "bbox_pdf_points": box})
                for region in struct_pred:
                    if region.get("type") != "Table":
                        continue
                    result = region.get("res", {}) or {}
                    html = result.get("html") if isinstance(result, dict) else None
                    parser = TableParser()
                    if html:
                        parser.feed(html)
                    tables.append({"table_index": len(tables), "html": html,
                                   "rows": parser.rows, "confidence_mean": None})
                table_status = "pp_structure_tables_extracted" if tables else "pp_structure_no_table_detected"
                method, text, engine = "paddleocr_pp_structure", "\n".join(texts), "PaddleOCR PP-Structure"
                engine_version = OCR_VERSION

            confidence = [b["confidence"] for b in blocks if b["confidence"] is not None]
            published = doc.get("published_at")
            page_id = hashlib.sha256(
                f"{doc['disclosure_id']}|{doc['source_uri']}|{page_index + 1}|{EXTRACTOR_VERSION}".encode()
            ).hexdigest()
            rows.append({
                "page_extract_id": page_id, "document_id": file_sha,
                "disclosure_id": str(doc["disclosure_id"]), "source": doc.get("source", "ssc"),
                "ticker": doc.get("ticker") or None, "published_at": published,
                "title": doc.get("title") or None, "source_uri": doc["source_uri"],
                "file_sha256": file_sha, "page_number": page_index + 1,
                "page_width_pdf_points": round(float(page.rect.width), 2),
                "page_height_pdf_points": round(float(page.rect.height), 2),
                "has_text_layer": len(native) >= 50, "extraction_method": method,
                "engine_name": engine, "engine_version": engine_version, "language": "vi",
                "raw_text": text, "blocks": blocks, "tables": tables,
                "table_extraction_status": table_status,
                "confidence_mean": sum(confidence) / len(confidence) if confidence else None,
                "extractor_version": EXTRACTOR_VERSION, "processing_run_id": run_id,
                "processed_at": datetime.now(timezone.utc).isoformat(),
            })
    finally:
        pdf.close()
    return rows


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, required=True, help="Folder containing PDFs")
    p.add_argument("--manifest", type=Path, required=True, help="JSONL file from pack.py")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--dpi", type=int, default=100)
    p.add_argument("--run-id", default=str(uuid.uuid4()))
    p.add_argument("--pages-per-process", type=int, default=48,
                   help="Restart the Python/OCR runtime after this many pages to bound native RAM")
    p.add_argument("--_child-index", type=int, help=argparse.SUPPRESS)
    p.add_argument("--_child-start", type=int, help=argparse.SUPPRESS)
    p.add_argument("--_child-end", type=int, help=argparse.SUPPRESS)
    p.add_argument("--_chunk-output", type=Path, help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.pages_per_process < 1:
        p.error("--pages-per-process must be >= 1")
    args.out.mkdir(parents=True, exist_ok=True)
    docs = [json.loads(line) for line in args.manifest.read_text(encoding="utf-8").splitlines() if line.strip()]

    if args._child_index is not None:
        if args._chunk_output is None or args._child_start is None or args._child_end is None:
            p.error("internal child args are incomplete")
        rows = extract(docs[args._child_index], args.input / docs[args._child_index]["local_path"],
                       args.run_id, args.dpi, list(range(args._child_start, args._child_end)))
        args._chunk_output.parent.mkdir(parents=True, exist_ok=True)
        tmp = args._chunk_output.with_suffix(args._chunk_output.suffix + ".tmp")
        tmp.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")
        tmp.replace(args._chunk_output)
        return

    errors = []
    for number, doc in enumerate(docs, 1):
        path = args.input / doc["local_path"]
        try:
            output = args.out / f"{doc['disclosure_id']}.jsonl"
            if output.exists():
                print(f"[{number}/{len(docs)}] SKIP {doc['disclosure_id']} (đã hoàn tất)", flush=True)
                continue
            with fitz.open(path) as pdf:
                page_count = pdf.page_count
            work_dir = args.out / ".work" / doc["disclosure_id"]
            work_dir.mkdir(parents=True, exist_ok=True)
            chunk_paths = []
            for start in range(0, page_count, args.pages_per_process):
                end = min(start + args.pages_per_process, page_count)
                chunk = work_dir / f"pages_{start + 1:06d}_{end:06d}.jsonl"
                if not chunk.exists():
                    command = [
                        sys.executable, str(Path(__file__).resolve()),
                        "--input", str(args.input.resolve()), "--manifest", str(args.manifest.resolve()),
                        "--out", str(args.out.resolve()), "--dpi", str(args.dpi),
                        "--run-id", args.run_id, "--pages-per-process", str(args.pages_per_process),
                        "--_child-index", str(number - 1), "--_child-start", str(start),
                        "--_child-end", str(end), "--_chunk-output", str(chunk),
                    ]
                    subprocess.run(command, check=True, env=os.environ.copy())
                    print(f"[{number}/{len(docs)}] {doc['disclosure_id']}: trang {end}/{page_count}", flush=True)
                chunk_paths.append(chunk)
            temp = output.with_suffix(".jsonl.tmp")
            with temp.open("w", encoding="utf-8", newline="\n") as dst:
                for chunk in chunk_paths:
                    with chunk.open("r", encoding="utf-8") as src:
                        for line in src:
                            dst.write(line)
            temp.replace(output)
            for chunk in chunk_paths:
                chunk.unlink(missing_ok=True)
            work_dir.rmdir()
            print(f"[{number}/{len(docs)}] OK {doc['disclosure_id']}: {page_count} trang", flush=True)
        except Exception as exc:
            errors.append({"disclosure_id": doc["disclosure_id"], "source_uri": doc["source_uri"],
                           "error": f"{type(exc).__name__}: {exc}"})
            print(f"[{number}/{len(docs)}] FAIL {doc['disclosure_id']}: {exc}", flush=True)
    (args.out / "errors.json").write_text(json.dumps(errors, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Done: {len(docs) - len(errors)}/{len(docs)} documents; errors={len(errors)}")
    if errors:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
