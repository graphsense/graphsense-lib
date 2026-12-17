"""Canonical addresses of Zcash post-quantum (PQ) transparent outputs.

NU8 (ZIP 273) adds PQ transparent outputs. They have no script and no
classic address: each carries a lock (format byte, scheme byte, 32-byte
commitment to the spending script). Zebra names a lock by its "lookup
string", a ZIP 316 Revision 2 Unified Address with the HRP ``tu`` whose only
item is a PQ P2SH receiver (typecode 0x04, data = scheme byte || commitment);
its address RPCs report PQ outputs under that string. GraphSense stores PQ
outputs under the same string, so a search matches what nodes, explorers and
wallets show.

Reference: zebra-chain ``transparent/pq_address.rs`` (Zebra 8.0.0); the
tests check this module against Zebra's shared lookup vectors.
"""

import hashlib

from .address import bech32_convertbits, bech32_polymod, bech32_hrp_expand

PQ_P2SH_TYPECODE = 0x04
PQ_P2SH_FORMAT = 0
COMMITMENT_LEN = 32
_PADDING_LEN = 16
_BECH32M_CONST = 0x2BC830A3
_CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"

# Human-readable part per network (Revision 2 Unified Address, "tu" prefix).
HRP = {"main": "tu", "test": "tutest", "regtest": "turegtest"}


def _h(i: int, u: bytes, length: int) -> bytes:
    person = b"UA_F4Jumble_H" + bytes([i, 0, 0])
    return hashlib.blake2b(u, digest_size=length, person=person).digest()


def _g(i: int, u: bytes, length: int) -> bytes:
    out = b""
    j = 0
    while len(out) < length:
        person = b"UA_F4Jumble_G" + bytes([i]) + j.to_bytes(2, "little")
        out += hashlib.blake2b(u, digest_size=64, person=person).digest()
        j += 1
    return out[:length]


def _xor(a: bytes, b: bytes) -> bytes:
    if len(a) != len(b):
        raise ValueError("F4Jumble halves differ in length")
    return bytes(x ^ y for x, y in zip(a, b))


def f4jumble(message: bytes) -> bytes:
    """F4Jumble of ZIP 316 (the length-preserving permutation of a UA body)."""
    length_h = min(64, len(message) // 2)
    length_l = len(message) - length_h
    a, b = message[:length_h], message[length_h:]
    x = _xor(b, _g(0, a, length_l))
    y = _xor(a, _h(0, x, length_h))
    d = _xor(x, _g(1, y, length_l))
    c = _xor(y, _h(1, d, length_h))
    return c + d


def _bech32m_encode(hrp: str, data: bytes) -> str:
    """bech32m without BIP-173's 90-character limit (ZIP 316 lifts it)."""
    values = bech32_convertbits(data, 8, 5, True)
    polymod = bech32_polymod(bech32_hrp_expand(hrp) + values + [0] * 6)
    checksum = polymod ^ _BECH32M_CONST
    values = values + [(checksum >> 5 * (5 - i)) & 31 for i in range(6)]
    return hrp + "1" + "".join(_CHARSET[v] for v in values)


def pq_lookup_string(
    scheme: int, commitment: bytes, network: str = "main", format_: int = 0
) -> str:
    """Canonical lookup string of a PQ lock, e.g. ``tu1...`` on mainnet.

    Raises ValueError for a format other than 0 (a PQ P2SH receiver names only
    format-0 locks; consensus defines no other) or a malformed commitment.
    """
    if format_ != PQ_P2SH_FORMAT:
        raise ValueError(f"PQ lock format {format_} has no lookup string")
    if len(commitment) != COMMITMENT_LEN:
        raise ValueError(
            f"PQ commitment is {len(commitment)} bytes, expected {COMMITMENT_LEN}"
        )
    if not 0 <= scheme <= 0xFF:
        raise ValueError(f"PQ scheme {scheme} is not a byte")
    hrp = HRP[network]
    body = (
        bytes([PQ_P2SH_TYPECODE, 1 + COMMITMENT_LEN, scheme])
        + commitment
        + hrp.encode().ljust(_PADDING_LEN, b"\x00")
    )
    return _bech32m_encode(hrp, f4jumble(body))
