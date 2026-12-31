"""Extract reviewable article candidates from a local newspaper PDF."""

from dataclasses import dataclass
import json
from statistics import median

from scripts.historical_discovery import atomic_lines


@dataclass(frozen=True)
class Line:
    text: str
    box: tuple
    size: float
    confidence: float = 1.0

    @property
    def x(self):
        return self.box[0]

    @property
    def y(self):
        return self.box[1]


def native_lines(page):
    for block in page.get_text("dict", flags=3)["blocks"]:
        for line in block.get("lines", ()):
            spans = line["spans"]
            text = "".join(span["text"] for span in spans).strip()
            if text:
                yield Line(text, line["bbox"], median(span["size"] for span in spans if span["text"].strip()))


def ocr_lines(page, engine, dpi):
    scale = dpi / 72
    pixmap = page.get_pixmap(dpi=dpi, alpha=False)
    result, _ = engine(pixmap.tobytes("png"), use_cls=False)
    for quad, text, confidence in result or ():
        xs, ys = zip(*quad)
        box = (min(xs) / scale, min(ys) / scale, max(xs) / scale, max(ys) / scale)
        yield Line(text.strip(), box, box[3] - box[1], float(confidence))


def bounding_box(lines):
    boxes = [line.box for line in lines]
    return [round(min(box[i] for box in boxes), 2) for i in (0, 1)] + [
        round(max(box[i] for box in boxes), 2) for i in (2, 3)
    ]


def headline_groups(headlines, tolerance):
    groups = []
    for line in sorted(headlines, key=lambda item: (item.y, item.x)):
        previous = next((
            group for group in reversed(groups)
            if abs(group[0].x - line.x) < tolerance
            and line.y > group[-1].y + 0.25 * line.size
            and -0.55 * line.size <= line.y - group[-1].box[3] <= 0.8 * line.size
        ), None)
        if previous is None:
            groups.append([line])
        else:
            previous.append(line)
    return groups


def reading_columns(lines, tolerance, left):
    columns = []
    for line in sorted(lines, key=lambda item: item.x):
        if not columns or line.x - columns[-1][0].x > tolerance:
            columns.append([])
        columns[-1].append(line)
    stems = [column for column in columns if len(column) >= 3]
    for column in columns:
        if column in stems:
            continue
        stem = next((group for group in reversed(stems) if group[0].x <= column[0].x + tolerance), None)
        if stem is not None and column[0].x >= left - tolerance:
            stem.extend(column)
    return [sorted(column, key=lambda item: (item.y, item.x)) for column in stems]


def article_regions(lines, width, height):
    """Propose headlines and reading-order regions. Complex layouts need review."""
    bottom_margin = 0.94 * height
    lines = [line for line in lines if line.text and line.confidence >= 0.5 and 0.035 * height < line.y < bottom_margin]
    normal = [line.size for line in lines if len(line.text) >= 17]
    if not normal:
        return
    body_size = median(normal)
    threshold = max(body_size * 1.37, body_size + 1.5)
    tolerance = max(12, 0.032 * width)
    headlines = [
        line for line in lines if line.size >= threshold and len(line.text.split()) <= 14
        and len(line.text) >= 7 and (len(line.text.split()) >= 2 or
                                     (len(line.text) >= 9 and line.text.isupper()))
    ]
    headings = headline_groups(headlines, tolerance)
    used = set()
    for index, heading in enumerate(headings):
        left, top, right, bottom = bounding_box(heading)
        max_right = min((
            group[0].x for group in headings[index + 1:] + headings[:index]
            if group[0].x >= right - tolerance / 2 and abs(group[0].y - top) <= 2 * body_size
        ), default=width)
        max_bottom = min((
            group[0].y for group in headings[index + 1:]
            if left - tolerance <= group[0].x < min(max_right, right + tolerance)
            and group[0].y >= bottom + 1.5 * body_size
        ), default=bottom_margin)
        body = [
            line for line in lines if line not in used and line.size < threshold
            and left - tolerance <= line.x < max_right - 2
            and bottom - body_size / 4 <= line.y < max_bottom - body_size / 4
            and line.box[2] <= max_right + tolerance / 2
        ]
        columns = reading_columns(body, max(tolerance, 0.061 * width), left)
        used_lines = {line for column in columns for line in column}
        if columns:
            first = columns[0][0]
            drop_cap = next((
                line for line in lines if len(line.text) == 1 and line.text.isalpha()
                and line.size >= threshold and line.y <= first.y <= line.box[3]
                and abs(line.box[2] - first.x) < body_size / 2
            ), None)
            if drop_cap:
                columns[0][0] = Line(drop_cap.text + first.text, tuple(bounding_box((first, drop_cap))), first.size,
                                     min(first.confidence, drop_cap.confidence))
        content = "\n\n".join("\n".join(line.text for line in column) for column in columns)
        if len(content) < 180 or not columns:
            continue
        used.update(used_lines)
        yield {
            "title": " ".join(line.text for line in heading), "content": content,
            "headline_box": [left, top, right, bottom],
            "body_regions": [bounding_box(column) for column in columns],
            "layout_status": "review_required",
        }


def run_pdf_edition(args):
    try:
        import pymupdf
    except ImportError as exc:
        raise ValueError("PDF extraction requires the pdf extra (pip install .[pdf])") from exc
    if args.dpi < 96 or args.dpi > 400 or (args.issue_end and (not args.issue_start or args.issue_end < args.issue_start)):
        raise ValueError("Use a resolution of 96–400 dpi and a valid issue date or date range")
    page_path = args.out.with_suffix(".pages.jsonl")
    report = args.out.with_suffix(".report.json")
    if args.pdf.resolve() in {args.out.resolve(), page_path.resolve(), report.resolve()}:
        raise ValueError("The article outputs must differ from the source PDF")
    engine = None
    rows = []
    pages = []
    page_text = []
    with pymupdf.open(args.pdf) as document:
        if not document.is_pdf or document.needs_pass:
            raise ValueError("Provide an accessible local PDF")
        requested = sorted(set(args.page)) or list(range(1, document.page_count + 1))
        if not requested or requested[0] < 1 or requested[-1] > document.page_count:
            raise ValueError("Selected page is outside the PDF")
        for number in requested:
            page = document[number - 1]
            lines = list(native_lines(page)) if args.ocr != "force" else []
            method = "embedded_pdf_text"
            if args.ocr == "force" or (args.ocr == "auto" and sum(len(line.text) for line in lines) < 120):
                if engine is None:
                    try:
                        from rapidocr_onnxruntime import RapidOCR
                    except ImportError as exc:
                        raise ValueError("OCR requires the pdf-ocr extra (pip install .[pdf-ocr])") from exc
                    engine = RapidOCR(intra_op_num_threads=2, inter_op_num_threads=1)
                lines = list(ocr_lines(page, engine, args.dpi))
                method = "ocr"
            candidates = list(article_regions(lines, page.rect.width, page.rect.height))
            pages.append({"page": number, "method": method, "lines": len(lines), "article_candidates": len(candidates)})
            page_text.append({"page": number, "method": method, "lines": [
                {"text": line.text, "box": line.box, "size": line.size, "confidence": line.confidence}
                for line in lines
            ]})
            for candidate in candidates:
                candidate.update({
                    "publisher": args.publisher, "source_url": args.source_url, "page": number,
                    "issue_date_start": str(args.issue_start) if args.issue_start else None,
                    "issue_date_end": str(args.issue_end or args.issue_start) if args.issue_start else None,
                    "extraction_method": method,
                })
                rows.append(candidate)
            print(f"page={number} method={method} lines={len(lines)} candidates={len(candidates)}", flush=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    atomic_lines(args.out, (json.dumps(row, ensure_ascii=False) for row in rows))
    atomic_lines(page_path, (json.dumps(row, ensure_ascii=False) for row in page_text))
    summary = {"output": str(args.out), "page_lines": str(page_path), "article_candidates": len(rows), "pages": pages,
               "layout_status": "review_required"}
    atomic_lines(report, (json.dumps(summary, ensure_ascii=False, indent=2),))
    return {**summary, "report": str(report)}
