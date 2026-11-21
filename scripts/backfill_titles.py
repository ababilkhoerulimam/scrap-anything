"""Fills the empty `title` field from text the record already stores.

Today only the reader envelope carries a title: 7.487 jina records, every one
with a "Title:" line above "URL Source:". Nothing is fetched, and only `title`
is written; content, quality and every other key are copied through untouched.

    python scripts/backfill_titles.py --path data/raw/news --dry-run --report
    python scripts/backfill_titles.py --path data/raw/news --apply

The .bak name does not clobber an existing one: normalize_corpus.py already
wrote a .bak holding the pre-normalisation corpus, and that snapshot is worth
more than this one. When .bak exists this script writes .titlebak.
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from processors.content_shape import title_from_envelope  # noqa: E402
from scripts.normalize_corpus import iter_records, write_with_backup  # noqa: E402

DEFAULT_NEWS_DIR = Path("data/raw/news")


def fill_title(record: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
    """Returns the record and whether a title was added. Never overwrites one."""
    if (record.get("title") or "").strip():
        return record, False
    title = title_from_envelope(record.get("content") or "")
    if not title:
        return record, False
    updated = dict(record)
    updated["title"] = title
    return updated, True


def _counts(paths: List[Path], limit: Optional[int]) -> Dict[str, int]:
    totals = {"records": 0, "filled": 0, "titled": 0, "no_envelope": 0}
    for path in paths:
        for record in iter_records([path], limit):
            totals["records"] += 1
            _, filled = fill_title(record)
            if filled:
                totals["filled"] += 1
            elif (record.get("title") or "").strip():
                totals["titled"] += 1
            else:
                totals["no_envelope"] += 1
    return totals


def _apply_file(path: Path, limit: Optional[int]) -> Tuple[Dict[str, int], Path]:
    """Rewrites one file, counting what changed before it is replaced."""
    stats = {"records": 0, "filled": 0, "titled": 0, "no_envelope": 0}

    def rewritten() -> Iterator[Dict[str, Any]]:
        for record in iter_records([path], limit):
            stats["records"] += 1
            updated, filled = fill_title(record)
            if filled:
                stats["filled"] += 1
            elif (record.get("title") or "").strip():
                stats["titled"] += 1
            else:
                stats["no_envelope"] += 1
            yield updated

    backup = write_with_backup(path, rewritten(), _backup_suffix(path))
    return stats, backup


def _backup_suffix(path: Path) -> str:
    return ".bak" if not path.with_suffix(path.suffix + ".bak").exists() else ".titlebak"


def main() -> int:
    parser = argparse.ArgumentParser(description="Fill empty titles from stored envelopes.")
    parser.add_argument("--path", default=str(DEFAULT_NEWS_DIR), help="JSONL file or directory")
    parser.add_argument("--dry-run", action="store_true", help="report only; this is the default")
    parser.add_argument("--report", action="store_true", help="print the counts")
    parser.add_argument("--apply", action="store_true", help="rewrite the files, keeping a backup")
    parser.add_argument("--limit", type=int, default=None, help="cap records per file")
    args = parser.parse_args()

    if args.apply and args.dry_run:
        parser.error("--apply and --dry-run are mutually exclusive")

    target = Path(args.path)
    paths = sorted(target.glob("*.jsonl")) if target.is_dir() else [target]
    if not paths:
        print(f"no JSONL files under {target}")
        return 1

    if args.apply:
        for path in paths:
            size = path.stat().st_size
            free = shutil.disk_usage(path.parent).free
            if free < 2 * size:
                print(f"refused path={path} | need={2 * size} | free={free}")
                return 1
        totals = {"records": 0, "filled": 0, "titled": 0, "no_envelope": 0}
        for path in paths:
            stats, backup = _apply_file(path, args.limit)
            for key in totals:
                totals[key] += stats[key]
            print(f"wrote={path} | backup={backup}")
    else:
        totals = _counts(paths, args.limit)

    if args.report or not args.apply:
        print(
            f"records={totals['records']} | filled={totals['filled']}"
            f" | already_titled={totals['titled']} | no_title_available={totals['no_envelope']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
