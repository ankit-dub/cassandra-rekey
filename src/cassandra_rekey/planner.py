from dataclasses import dataclass

MURMUR3_MIN: int = -(2**63)
MURMUR3_MAX: int = (2**63) - 1


@dataclass(frozen=True)
class TokenChunk:
    chunk_id: int
    start_token: int  # inclusive
    end_token: int  # exclusive, except the last chunk which is inclusive of MURMUR3_MAX


def split_token_range(num_chunks: int) -> list[TokenChunk]:
    """Divide the Murmur3 token ring into ``num_chunks`` contiguous ranges.

    The final chunk's ``end_token`` is ``MURMUR3_MAX`` inclusive — callers must
    use ``token(pk) <= end_token`` for the last chunk and ``token(pk) < end_token``
    for the rest, otherwise rows on the boundary are skipped.
    """
    if num_chunks < 1:
        raise ValueError("num_chunks must be >= 1")

    total = MURMUR3_MAX - MURMUR3_MIN + 1
    step = total // num_chunks

    chunks: list[TokenChunk] = []
    for i in range(num_chunks):
        start = MURMUR3_MIN + i * step
        end = MURMUR3_MIN + (i + 1) * step if i < num_chunks - 1 else MURMUR3_MAX
        chunks.append(TokenChunk(chunk_id=i, start_token=start, end_token=end))
    return chunks


def is_last_chunk(chunk: TokenChunk) -> bool:
    return chunk.end_token == MURMUR3_MAX
