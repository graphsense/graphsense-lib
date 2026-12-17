"""Lookup strings of ZEC NU8 post-quantum transparent outputs.

The vectors are Zebra 8.0.0's shared lookup vectors
(zebra-chain/src/transparent/pq_address/pq_ua_lookup_vectors.json,
MIT/Apache-2.0), "written by an independent encoder from the specifications".
"""

import importlib.resources
import json

import pytest

from graphsenselib.utils.address import (
    address_to_bytes,
    address_to_str,
    validate_zec_address,
)
from graphsenselib.utils.zcash_pq import f4jumble, pq_lookup_string

from . import resources


def _vectors():
    with (
        importlib.resources.files(resources)
        .joinpath("zcash_pq_lookup_vectors.json")
        .open("r") as f
    ):
        return json.load(f)


ELIGIBLE = [c for c in _vectors()["cases"] if c.get("lookup_eligible")]


def test_there_are_vectors_for_every_network():
    assert {c["network"] for c in ELIGIBLE} == {"main", "test", "regtest"}


@pytest.mark.parametrize(
    "case", ELIGIBLE, ids=[f"{c['network']}-{c['name']}" for c in ELIGIBLE]
)
def test_lookup_string_matches_zebra(case):
    got = pq_lookup_string(
        case["scheme"],
        bytes.fromhex(case["commitment_hex"]),
        case["network"],
        case["format"],
    )
    assert got == case["canonical"]


def test_probe_strings():
    probe = _vectors()["probe"]
    for network, expected in probe.items():
        assert pq_lookup_string(1, bytes(32), network) == expected


def test_f4jumble_keeps_the_length():
    for n in (48, 51, 83, 200):
        message = bytes(i % 256 for i in range(n))
        assert len(f4jumble(message)) == n


@pytest.mark.parametrize(
    "kwargs",
    [
        {"format_": 1},
        {"commitment": bytes(31)},
        {"scheme": 256},
    ],
)
def test_invalid_locks_raise(kwargs):
    args = {"scheme": 1, "commitment": bytes(32), "format_": 0} | kwargs
    with pytest.raises(ValueError):
        pq_lookup_string(args["scheme"], args["commitment"], "main", args["format_"])


@pytest.mark.parametrize(
    "address",
    [c["canonical"] for c in ELIGIBLE if c["network"] == "main"][:3],
)
def test_zec_address_codec_round_trips_lookup_strings(address):
    assert address_to_str("zec", address_to_bytes("zec", address)) == address


def test_zec_address_codec_keeps_transparent_and_nonstandard():
    for address in (
        "t1LEhsLv5W5USqfzyvJrAiRFV9qbehtBYKP",
        "nonstandard" + "ab" * 20,
    ):
        assert address_to_str("zec", address_to_bytes("zec", address)) == address


def test_validator_accepts_lookup_strings():
    for case in ELIGIBLE:
        if case["network"] in ("main", "test"):
            assert validate_zec_address(case["canonical"])
    broken = ELIGIBLE[0]["canonical"][:-1] + "q"
    assert not validate_zec_address(broken)
