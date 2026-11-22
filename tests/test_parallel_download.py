import asyncio

import pytest

from tgvault.parallel_download import download_ranges

PART = 1024


def make_fetch(data: bytes, state: dict, delay: float = 0.02):
    async def fetch(offset: int, parts: int):
        state["active"] += 1
        state["peak"] = max(state["peak"], state["active"])
        try:
            for index in range(parts):
                await asyncio.sleep(delay)
                start = offset + index * PART
                yield data[start:start + PART]
        finally:
            state["active"] -= 1
    return fetch


async def test_multi_part_downloads_overlap_and_match(tmp_path):
    data = bytes(range(256)) * 100 + b"tail"  # 25604 bytes, 25 parts, 4 segments of 8
    state = {"active": 0, "peak": 0}
    out = tmp_path / "f.bin"
    rate = await download_ranges(make_fetch(data, state), len(data), out, part_size=PART,
                                 parts_per_segment=8, workers=4)
    assert out.read_bytes() == data
    assert state["peak"] > 1
    assert rate > 0


async def test_workers_bound_concurrency(tmp_path):
    data = b"x" * (PART * 40)
    state = {"active": 0, "peak": 0}
    await download_ranges(make_fetch(data, state, 0.005), len(data), tmp_path / "f", part_size=PART,
                          parts_per_segment=2, workers=3)
    assert state["peak"] == 3


async def test_short_segment_fails(tmp_path):
    async def fetch(offset, parts):
        yield b"x" * 10
    with pytest.raises(RuntimeError, match="short download"):
        await download_ranges(fetch, PART * 3, tmp_path / "f", part_size=PART, workers=2)
