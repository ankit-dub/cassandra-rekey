from itertools import pairwise

import pytest

from cassandra_rekey.planner import (
    MURMUR3_MAX,
    MURMUR3_MIN,
    is_last_chunk,
    split_token_range,
)


def test_split_returns_requested_count():
    chunks = split_token_range(8)
    assert len(chunks) == 8


def test_split_covers_full_ring():
    chunks = split_token_range(16)
    assert chunks[0].start_token == MURMUR3_MIN
    assert chunks[-1].end_token == MURMUR3_MAX


def test_split_no_gaps_or_overlaps():
    chunks = split_token_range(64)
    for prev, nxt in pairwise(chunks):
        assert prev.end_token == nxt.start_token


def test_split_chunk_ids_sequential():
    chunks = split_token_range(10)
    assert [c.chunk_id for c in chunks] == list(range(10))


def test_split_single_chunk():
    chunks = split_token_range(1)
    assert len(chunks) == 1
    assert chunks[0].start_token == MURMUR3_MIN
    assert chunks[0].end_token == MURMUR3_MAX
    assert is_last_chunk(chunks[0])


def test_split_zero_raises():
    with pytest.raises(ValueError):
        split_token_range(0)


def test_only_last_chunk_flagged():
    chunks = split_token_range(5)
    flags = [is_last_chunk(c) for c in chunks]
    assert flags == [False, False, False, False, True]
