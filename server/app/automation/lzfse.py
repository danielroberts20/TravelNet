"""
automation/lzfse.py
~~~~~~~~~~~~~~~~~~~
A pure-Python LZFSE decoder (decompression only), standard library only.

LZFSE is Apple's compression format. Exported iOS Shortcuts compress their payload with it, and the TravelNet Pi has
neither Apple's tools nor a maintained Python binding, so this follows Apple's reference decoder (lzfse on GitHub,
BSD-3-Clause): `lzfse_decode_base.c`, `lzfse_fse.h`, `lzvn_decode_base.c`.

A stream is a sequence of blocks, each starting with a 4-byte magic:

  bvx$  end of stream
  bvx-  stored (uncompressed) bytes
  bvx1  LZFSE, version 1 header (plain fields)
  bvx2  LZFSE, version 2 header (packed fields, compressed frequency tables)
  bvxn  LZVN (used for small inputs)

Speed is not a goal: a shortcut is at most a few hundred kilobytes once decompressed. Correctness and bounds checks are.
"""
from __future__ import annotations

import struct

__all__ = ["LZFSEError", "decompress", "decompress_lzvn"]


class LZFSEError(ValueError):
    """The input is not a valid LZFSE stream (or exceeds the output limit)."""


_END = b"bvx$"
_RAW = b"bvx-"
_V1 = b"bvx1"
_V2 = b"bvx2"
_LZVN = b"bvxn"

_L_SYMBOLS, _M_SYMBOLS, _D_SYMBOLS, _LIT_SYMBOLS = 20, 20, 64, 256
_L_STATES, _M_STATES, _D_STATES, _LIT_STATES = 64, 64, 256, 1024

_L_EXTRA_BITS = (0,) * 16 + (2, 3, 5, 8)
_L_BASE = tuple(range(16)) + (16, 20, 28, 60)
_M_EXTRA_BITS = (0,) * 16 + (3, 5, 8, 11)
_M_BASE = tuple(range(16)) + (16, 24, 56, 312)
_D_EXTRA_BITS = tuple(b for b in range(16) for _ in range(4))
_D_BASE = (
    0, 1, 2, 3, 4, 6, 8, 10, 12, 16, 20, 24, 28, 36, 44, 52,
    60, 76, 92, 108, 124, 156, 188, 220, 252, 316, 380, 444, 508, 636, 764, 892,
    1020, 1276, 1532, 1788, 2044, 2556, 3068, 3580, 4092, 5116, 6140, 7164, 8188, 10236, 12284, 14332,
    16380, 20476, 24572, 28668, 32764, 40956, 49148, 57340, 65532, 81916, 98300, 114684, 131068, 163836, 196604,
    229372,
)

_FREQ_NBITS = (2, 3, 2, 5, 2, 3, 2, 8, 2, 3, 2, 5, 2, 3, 2, 14) * 2
_FREQ_VALUE = (0, 2, 1, 4, 0, 3, 1, -1, 0, 2, 1, 5, 0, 3, 1, -1,
               0, 2, 1, 6, 0, 3, 1, -1, 0, 2, 1, 7, 0, 3, 1, -1)

_V1_HEADER = struct.Struct("<4s7I i 4H i 3H")  # up to the frequency tables
_V1_HEADER_SIZE = _V1_HEADER.size + 2 * (_L_SYMBOLS + _M_SYMBOLS + _D_SYMBOLS + _LIT_SYMBOLS)
_V2_FIXED = 32  # magic, n_raw_bytes, three packed 64-bit words

_MASK64 = (1 << 64) - 1


def _clz32(x: int) -> int:
    return 32 - x.bit_length()


# ── FSE ────────────────────────────────────────────────────────────────────────────────────────────


def _decoder_table(nstates: int, freq) -> list[tuple[int, int, int]]:
    """Literal decoder: one (k, delta, symbol) per state."""
    table: list[tuple[int, int, int]] = []
    n_clz = _clz32(nstates)
    total = 0
    for symbol, f in enumerate(freq):
        if f == 0:
            continue
        total += f
        if total > nstates:
            raise LZFSEError("frequency table sums past the state count")
        k = _clz32(f) - n_clz
        j0 = ((2 * nstates) >> k) - f
        for j in range(f):
            if j < j0:
                table.append((k, ((f + j) << k) - nstates, symbol))
            else:
                table.append((k - 1, (j - j0) << (k - 1), symbol))
    if len(table) != nstates:
        raise LZFSEError("frequency table does not cover every state")
    return table


def _value_decoder_table(nstates: int, freq, vbits, vbase) -> list[tuple[int, int, int, int]]:
    """L, M and D decoders: one (total_bits, value_bits, delta, vbase) per state."""
    table: list[tuple[int, int, int, int]] = []
    n_clz = _clz32(nstates)
    total = 0
    for symbol, f in enumerate(freq):
        if f == 0:
            continue
        total += f
        if total > nstates:
            raise LZFSEError("frequency table sums past the state count")
        k = _clz32(f) - n_clz
        j0 = ((2 * nstates) >> k) - f
        vb, base = vbits[symbol], vbase[symbol]
        for j in range(f):
            if j < j0:
                table.append((k + vb, vb, ((f + j) << k) - nstates, base))
            else:
                table.append((k - 1 + vb, vb, (j - j0) << (k - 1), base))
    if len(table) != nstates:
        raise LZFSEError("frequency table does not cover every state")
    return table


class _BackwardBits:
    """FSE's 64-bit bit reader: it consumes a byte range from its end towards its start.

    As in Apple's decoder, a refill may read a few bytes before the range (they are loaded but never pulled), so the
    lower bound for reads is the start of the whole input, not the start of the range.
    """

    __slots__ = ("data", "start", "pos", "accum", "nbits")

    def __init__(self, data: bytes, start: int, end: int, initial_bits: int):
        self.data, self.start = data, start
        if initial_bits:
            if end - 8 < start:
                raise LZFSEError("bit stream too short")
            self.pos = end - 8
            self.accum = int.from_bytes(data[self.pos:end], "little")
            self.nbits = initial_bits + 64
        else:
            if end - 7 < start:
                raise LZFSEError("bit stream too short")
            self.pos = end - 7
            self.accum = int.from_bytes(data[self.pos:end], "little")
            self.nbits = initial_bits + 56
        if not 56 <= self.nbits < 64 or (self.accum >> self.nbits) != 0:
            raise LZFSEError("bad bit stream header")

    def flush(self) -> None:
        n = (63 - self.nbits) & ~7
        if not n:
            return
        nbytes = n >> 3
        pos = self.pos - nbytes
        if pos < self.start:
            raise LZFSEError("bit stream underrun")
        self.pos = pos
        incoming = int.from_bytes(self.data[pos:pos + nbytes], "little")
        self.accum = ((self.accum << n) | incoming) & _MASK64
        self.nbits += n

    def pull(self, n: int) -> int:
        if n == 0:
            return 0
        self.nbits -= n
        if self.nbits < 0:
            raise LZFSEError("bit stream exhausted")
        value = self.accum >> self.nbits
        self.accum &= (1 << self.nbits) - 1
        return value


# ── Block headers ──────────────────────────────────────────────────────────────────────────────────


def _field(v: int, offset: int, nbits: int) -> int:
    return (v >> offset) & ((1 << nbits) - 1)


def _v2_header(data: bytes, pos: int) -> tuple[dict, int]:
    if pos + _V2_FIXED > len(data):
        raise LZFSEError("truncated v2 block header")
    _, n_raw, v0, v1, v2 = struct.unpack_from("<4sIQQQ", data, pos)
    h = {
        "n_raw_bytes": n_raw,
        "n_literals": _field(v0, 0, 20),
        "n_literal_payload_bytes": _field(v0, 20, 20),
        "n_matches": _field(v0, 40, 20),
        "literal_bits": _field(v0, 60, 3) - 7,
        "literal_state": [_field(v1, 0, 10), _field(v1, 10, 10), _field(v1, 20, 10), _field(v1, 30, 10)],
        "n_lmd_payload_bytes": _field(v1, 40, 20),
        "lmd_bits": _field(v1, 60, 3) - 7,
        "l_state": _field(v2, 32, 10),
        "m_state": _field(v2, 42, 10),
        "d_state": _field(v2, 52, 10),
    }
    header_size = _field(v2, 0, 32)
    if header_size < _V2_FIXED or pos + header_size > len(data):
        raise LZFSEError("bad v2 header size")

    freqs = [0] * (_L_SYMBOLS + _M_SYMBOLS + _D_SYMBOLS + _LIT_SYMBOLS)
    src, src_end = pos + _V2_FIXED, pos + header_size
    if header_size > _V2_FIXED:
        accum = accum_nbits = 0
        for i in range(len(freqs)):
            while src < src_end and accum_nbits + 8 <= 32:
                accum |= data[src] << accum_nbits
                accum_nbits += 8
                src += 1
            b = accum & 31
            n = _FREQ_NBITS[b]
            if n == 8:
                value = 8 + ((accum >> 4) & 0xF)
            elif n == 14:
                value = 24 + ((accum >> 4) & 0x3FF)
            else:
                value = _FREQ_VALUE[b]
            if n > accum_nbits:
                raise LZFSEError("frequency table overruns the header")
            freqs[i] = value
            accum >>= n
            accum_nbits -= n
        if accum_nbits >= 8 or src != src_end:
            raise LZFSEError("frequency table does not fill the header")
    _split_freqs(h, freqs)
    return h, header_size


def _v1_header(data: bytes, pos: int) -> tuple[dict, int]:
    if pos + _V1_HEADER_SIZE > len(data):
        raise LZFSEError("truncated v1 block header")
    f = _V1_HEADER.unpack_from(data, pos)
    h = {
        "n_raw_bytes": f[1], "n_literals": f[4], "n_matches": f[5],
        "n_literal_payload_bytes": f[6], "n_lmd_payload_bytes": f[7], "literal_bits": f[8],
        "literal_state": list(f[9:13]), "lmd_bits": f[13], "l_state": f[14], "m_state": f[15], "d_state": f[16],
    }
    if f[3] != f[6] + f[7]:  # n_payload_bytes
        raise LZFSEError("v1 payload sizes disagree")
    count = _L_SYMBOLS + _M_SYMBOLS + _D_SYMBOLS + _LIT_SYMBOLS
    freqs = list(struct.unpack_from(f"<{count}H", data, pos + _V1_HEADER.size))
    _split_freqs(h, freqs)
    return h, _V1_HEADER_SIZE


def _split_freqs(h: dict, freqs: list[int]) -> None:
    a = _L_SYMBOLS
    b = a + _M_SYMBOLS
    c = b + _D_SYMBOLS
    h["l_freq"], h["m_freq"], h["d_freq"], h["literal_freq"] = freqs[:a], freqs[a:b], freqs[b:c], freqs[c:]


# ── Block bodies ───────────────────────────────────────────────────────────────────────────────────


def _lzfse_block(data: bytes, pos: int, h: dict, header_size: int, out: bytearray, limit: int) -> int:
    for key in ("literal_bits", "lmd_bits"):
        if not -7 <= h[key] <= 0:
            raise LZFSEError("bad initial bit count")
    if h["n_literals"] > 4 * 10000 or h["n_matches"] > 10000:
        raise LZFSEError("block too large")
    if h["n_literals"] % 4:
        raise LZFSEError("literal count is not a multiple of 4")
    if len(out) + h["n_raw_bytes"] > limit:
        raise LZFSEError("output exceeds the limit")

    lit_start = pos + header_size
    lit_end = lit_start + h["n_literal_payload_bytes"]
    lmd_end = lit_end + h["n_lmd_payload_bytes"]
    if lmd_end > len(data):
        raise LZFSEError("truncated block payload")

    # Literals: four interleaved FSE states over one backward bit stream.
    lit_table = _decoder_table(_LIT_STATES, h["literal_freq"])
    states = list(h["literal_state"])
    if any(s >= _LIT_STATES for s in states):
        raise LZFSEError("bad literal state")
    bits = _BackwardBits(data, 0, lit_end, h["literal_bits"])
    literals = bytearray(h["n_literals"])
    for i in range(0, h["n_literals"], 4):
        bits.flush()
        for j in range(4):
            k, delta, symbol = lit_table[states[j]]
            states[j] = delta + bits.pull(k)
            literals[i + j] = symbol

    # L (literal run), M (match length), D (distance) triples.
    l_table = _value_decoder_table(_L_STATES, h["l_freq"], _L_EXTRA_BITS, _L_BASE)
    m_table = _value_decoder_table(_M_STATES, h["m_freq"], _M_EXTRA_BITS, _M_BASE)
    d_table = _value_decoder_table(_D_STATES, h["d_freq"], _D_EXTRA_BITS, _D_BASE)
    l_state, m_state, d_state = h["l_state"], h["m_state"], h["d_state"]
    if l_state >= _L_STATES or m_state >= _M_STATES or d_state >= _D_STATES:
        raise LZFSEError("bad L/M/D state")
    bits = _BackwardBits(data, 0, lmd_end, h["lmd_bits"])

    block_start = len(out)
    lit_pos = 0
    distance = 0
    for _ in range(h["n_matches"]):
        bits.flush()
        total, vb, delta, base = l_table[l_state]
        v = bits.pull(total)
        l_state = delta + (v >> vb)
        L = base + (v & ((1 << vb) - 1))
        total, vb, delta, base = m_table[m_state]
        v = bits.pull(total)
        m_state = delta + (v >> vb)
        M = base + (v & ((1 << vb) - 1))
        total, vb, delta, base = d_table[d_state]
        v = bits.pull(total)
        d_state = delta + (v >> vb)
        new_d = base + (v & ((1 << vb) - 1))
        if new_d:
            distance = new_d

        if lit_pos + L > len(literals):
            raise LZFSEError("literal run past the literal buffer")
        out += literals[lit_pos:lit_pos + L]
        lit_pos += L
        if M:
            _copy_match(out, distance, M)
        if len(out) - block_start > h["n_raw_bytes"]:
            raise LZFSEError("block decodes past its stated size")
    if len(out) - block_start != h["n_raw_bytes"]:
        raise LZFSEError("block decodes to the wrong size")
    return lmd_end


def _copy_match(out: bytearray, distance: int, length: int) -> None:
    if distance <= 0 or distance > len(out):
        raise LZFSEError("match distance out of range")
    start = len(out) - distance
    if distance >= length:
        out += out[start:start + length]
    else:  # overlapping copy: repeat the pattern
        pattern = out[start:]
        reps, rest = divmod(length, distance)
        out += pattern * reps + pattern[:rest]


def decompress_lzvn(src: bytes, n_raw: int, out: bytearray | None = None, limit: int | None = None) -> bytearray:
    """Decode one LZVN payload that should produce exactly `n_raw` bytes (appended to `out`)."""
    out = bytearray() if out is None else out
    start = len(out)
    if limit is not None and start + n_raw > limit:
        raise LZFSEError("output exceeds the limit")
    end = start + n_raw
    i, n = 0, len(src)
    distance = 0

    def need(k: int) -> None:
        if i + k > n:
            raise LZFSEError("truncated LZVN stream")

    while True:
        need(1)
        op = src[i]
        L = M = 0
        if op in (0x06,):  # end of stream (8 bytes)
            break
        if op in (0x0E, 0x16):  # nop
            i += 1
            continue
        if 0xE0 <= op <= 0xEF:  # literals only
            if op == 0xE0:
                need(2)
                L, i = src[i + 1] + 16, i + 2
            else:
                L, i = op & 0x0F, i + 1
        elif op >= 0xF0:  # match only, previous distance
            if op == 0xF0:
                need(2)
                M, i = src[i + 1] + 16, i + 2
            else:
                M, i = op & 0x0F, i + 1
        elif 0xA0 <= op <= 0xBF:  # medium distance
            need(3)
            b1, b2 = src[i + 1], src[i + 2]
            L = (op >> 3) & 3
            M = (((op & 7) << 2) | (b1 & 3)) + 3
            distance = (b2 << 6) | (b1 >> 2)
            i += 3
        elif (0x70 <= op <= 0x7F) or (0xD0 <= op <= 0xDF) or (op < 0x40 and (op & 7) == 6):
            raise LZFSEError(f"undefined LZVN opcode 0x{op:02x}")
        else:  # small distance, large distance, previous distance
            L = op >> 6
            M = ((op >> 3) & 7) + 3
            low = op & 7
            if low == 7:
                need(3)
                distance = src[i + 1] | (src[i + 2] << 8)
                i += 3
            elif low == 6:
                i += 1
            else:
                need(2)
                distance = (low << 8) | src[i + 1]
                i += 2
        if L:
            need(L)
            out += src[i:i + L]
            i += L
        if M:
            if len(out) - start < distance or distance == 0:
                raise LZFSEError("LZVN match distance out of range")
            _copy_match(out, distance, M)
        if len(out) > end:
            raise LZFSEError("LZVN stream decodes past its stated size")
    if len(out) != end:
        raise LZFSEError("LZVN stream decodes to the wrong size")
    return out


def decompress(data: bytes, limit: int = 64 * 1024 * 1024) -> bytes:
    """Decompress a complete LZFSE stream. `limit` caps the output size (decompression bombs)."""
    data = bytes(data)
    out = bytearray()
    pos = 0
    while True:
        if pos + 4 > len(data):
            raise LZFSEError("missing end-of-stream block")
        magic = data[pos:pos + 4]
        if magic == _END:
            return bytes(out)
        if magic == _RAW:
            if pos + 8 > len(data):
                raise LZFSEError("truncated stored block")
            (n,) = struct.unpack_from("<I", data, pos + 4)
            if pos + 8 + n > len(data):
                raise LZFSEError("truncated stored block")
            if len(out) + n > limit:
                raise LZFSEError("output exceeds the limit")
            out += data[pos + 8:pos + 8 + n]
            pos += 8 + n
        elif magic == _LZVN:
            if pos + 12 > len(data):
                raise LZFSEError("truncated LZVN block")
            n_raw, n_payload = struct.unpack_from("<II", data, pos + 4)
            body = data[pos + 12:pos + 12 + n_payload]
            if len(body) != n_payload:
                raise LZFSEError("truncated LZVN block")
            decompress_lzvn(body, n_raw, out, limit)
            pos += 12 + n_payload
        elif magic in (_V1, _V2):
            h, header_size = (_v2_header if magic == _V2 else _v1_header)(data, pos)
            pos = _lzfse_block(data, pos, h, header_size, out, limit)
        else:
            raise LZFSEError(f"unknown block magic {magic!r}")
