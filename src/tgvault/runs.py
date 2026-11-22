"""
runs.py - at most one Telegram run (trial or backup job) per source chat.

Two runs reading the same chat would race on the same message ids and the same
storage channel, so the second one is refused up front instead of starting.
"""
from __future__ import annotations


class SourceBusy(Exception):
    def __init__(self, source_chat: int, kind: str) -> None:
        self.source_chat = source_chat
        self.kind = kind
        super().__init__(f"כבר רצה {kind} על הצ׳אט הזה (source_chat). יש להמתין לסיומה לפני שמתחילים עוד אחת.")


class SourceRuns:
    def __init__(self) -> None:
        self._active: dict[int, str] = {}

    def claim(self, source_chat: int, kind: str) -> None:
        running = self._active.get(source_chat)
        if running is not None:
            raise SourceBusy(source_chat, running)
        self._active[source_chat] = kind

    def release(self, source_chat: int) -> None:
        self._active.pop(source_chat, None)
