"""
progress.py - live "what is happening right now" state for the owner.

A `ProgressTracker` is fed by the archive loop (current file,
its size, the step, chunks uploaded, bytes done) and calls `publish` after
every change; the API folds `snapshot()` into each Server-Sent Event frame,
so the UI can show a Hebrew, real-time line while anything is running.
"""
from __future__ import annotations

from typing import Any, Callable

STEP_LABELS = {
    "scan": "סריקת הודעות המקור",
    "download": "הורדת הקובץ מצ׳אט המקור",
    "archive": "העלאת חלקים לערוץ האחסון",
    "verify": "אימות הקובץ מערוץ האחסון",
    "manifest": "פרסום המניפסט",
}
KIND_LABELS = {"job": "גיבוי", "trial": "ריצת ניסיון"}


def _format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{int(size)} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{n} B"


class ProgressTracker:
    def __init__(self, publish: Callable[[], None]) -> None:
        self._publish = publish
        self.active = False
        self._reset()

    def _reset(self) -> None:
        self.kind = ""
        self.step_name = ""
        self.file: dict[str, Any] | None = None
        self.files_done = 0
        self.files_skipped = 0
        self.bytes_archived = 0
        self.total_files: int | None = None
        self.total_ranges = 0
        self.done_ranges = 0
        self.range_fraction = 0.0
        self._range: tuple[int, int] | None = None
        self.resumed_from: int | None = None

    def start(self, kind: str, *, total_files: int | None = None,
              total_ranges: int = 0, done_ranges: int = 0) -> None:
        self._reset()
        self.active = True
        self.kind = kind
        self.total_files = total_files
        self.total_ranges = total_ranges
        self.done_ranges = done_ranges
        self._publish()

    def resumed(self, message_id: int) -> None:
        self.resumed_from = message_id
        self._publish()

    def finish(self) -> None:
        self.active = False
        self.file = None
        self.step_name = ""
        self._publish()

    def range_started(self, start_id: int, end_id: int) -> None:
        self._range = (start_id, end_id)
        self.range_fraction = 0.0
        self.step("scan")

    def range_done(self) -> None:
        self.done_ranges += 1
        self.range_fraction = 0.0
        self.file = None
        self._publish()

    def step(self, name: str, message_id: int | None = None) -> None:
        self.step_name = name
        if self.file is not None:
            self.file["chunks_done"] = 0
            self.file["chunks_total"] = 0
            self.file["bytes_done"] = 0
        if message_id is not None and name == "download":
            self.file = {"message_id": message_id, "size": 0,
                         "bytes_done": 0, "chunks_done": 0, "chunks_total": 0}
            start_id, end_id = self._range or (message_id, message_id)
            self.range_fraction = (message_id - start_id) / max(end_id - start_id + 1, 1)
        self._publish()

    def file_info(self, size: int) -> None:
        if self.file is not None:
            self.file["size"] = size
        self._publish()

    def chunk(self, chunks_done: int, chunks_total: int, bytes_done: int) -> None:
        if self.file is not None:
            self.file["chunks_done"] = chunks_done
            self.file["chunks_total"] = chunks_total
            self.file["bytes_done"] = bytes_done
        self._publish()

    def file_done(self, size: int) -> None:
        self.files_done += 1
        self.bytes_archived += size
        self._publish()

    def file_skipped(self) -> None:
        self.files_skipped += 1
        self._publish()

    def overall_percent(self) -> float:
        if self.total_files:
            done = self.files_done
            if self.file and self.file["size"]:
                done += min(self.file["bytes_done"] / self.file["size"], 1.0)
            return round(min(done / self.total_files, 1.0) * 100, 1)
        if self.total_ranges:
            return round(min((self.done_ranges + self.range_fraction) / self.total_ranges, 1.0) * 100, 1)
        return 0.0

    def snapshot(self) -> dict[str, Any] | None:
        if not self.active:
            return None
        file = dict(self.file) if self.file else None
        step_label = STEP_LABELS.get(self.step_name, "")
        percent = self.overall_percent()
        parts = [KIND_LABELS.get(self.kind, self.kind)]
        if self.resumed_from is not None:
            parts.append(f"ממשיך מהודעה {self.resumed_from}")
        if step_label:
            parts.append(step_label)
        if file and file["size"]:
            parts.append(f'({_format_bytes(file["size"])})')
            if file["chunks_total"]:
                parts.append(f'חלקים {file["chunks_done"]}/{file["chunks_total"]}, '
                             f'{_format_bytes(file["bytes_done"])} מתוך {_format_bytes(file["size"])}')
        if self.kind == "trial":
            parts.append(f"התקדמות כוללת {percent:g}%")
        else:
            parts.append(f"הועלו {self.files_done} קבצים ({_format_bytes(self.bytes_archived)})")
        if self.files_skipped:
            parts.append(f"דולגו {self.files_skipped} קבצים שכבר בארכיון")
        return {
            "kind": self.kind,
            "step": self.step_name,
            "step_label": step_label,
            "file": file,
            "files_done": self.files_done,
            "files_skipped": self.files_skipped,
            "bytes_archived": self.bytes_archived,
            "overall_percent": percent,
            "text": " · ".join(parts),
        }
