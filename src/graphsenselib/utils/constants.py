TRON_DUMMY_REPLACEMENT_ADDRESS = (
    b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00ikna"
)

NULL_ADDRESS_ACCOUNT_BYTES = b"\x00" * 20

# WETH9 on Ethereum and its clone WTRX on Tron change balances without a
# Transfer event: deposit() emits Deposit(address indexed dst, uint wad) and
# withdraw(uint) emits Withdrawal(address indexed src, uint wad). Token
# accounting reads them as a mint from / burn to the null address, for the
# contracts in WRAPPED_NATIVE_ADDRESSES only. Must match spark/ Erc20Decoder.
WETH9_ADDRESS = bytes.fromhex("c02aaa39b223fe8d0a0e5c4f27ead9083c756cc2")
# WTRX, TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR (EVM form, as Tron logs store it)
WTRX_ADDRESS = bytes.fromhex("891cdb91d149f23b1a45d9c5ca78a88d0cb44c18")
WRAPPED_NATIVE_ADDRESSES = frozenset({WETH9_ADDRESS, WTRX_ADDRESS})
WETH9_DEPOSIT_TOPIC = bytes.fromhex(
    "e1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c"
)
WETH9_WITHDRAWAL_TOPIC = bytes.fromhex(
    "7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65"
)
ERC20_TRANSFER_TOPIC = bytes.fromhex(
    "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
)
# topic0 of every log that can be a token transfer
TOKEN_TRANSFER_TOPICS = (
    ERC20_TRANSFER_TOPIC,
    WETH9_DEPOSIT_TOPIC,
    WETH9_WITHDRAWAL_TOPIC,
)


def replace_tron_dummy_address_with_valid_null_address(
    address: bytes, replace_empty: bool = False
) -> bytes:
    if address == TRON_DUMMY_REPLACEMENT_ADDRESS or (address == b"" and replace_empty):
        return NULL_ADDRESS_ACCOUNT_BYTES
    return address


# Fresh-clustering public id space.
#
# Fresh cluster ids are stored raw in the fresh_* Cassandra tables
# (cluster_id == min(address_id) of the cluster), which numerically collides
# with legacy cluster ids. Everywhere outside those tables — REST responses,
# incoming entity ids, the tagstore address_cluster_mapping_v2 — a fresh
# cluster id is shifted by this offset so any id is self-describing:
# id >= offset -> fresh (raw id = id - offset), id < offset -> legacy.
# The offset must stay above every raw id ever handed out: cluster ids are
# derived from address ids (root == min address id), and BTC is already at
# ~0.7 * 2**32 unique addresses in 2026, so 2**32 would collide within its
# remaining headroom. 2**33 doubles the runway while shifted ids stay far
# below the 2**53 JS-safe-integer limit.
FRESH_CLUSTER_ID_OFFSET = 2**33


def is_fresh_cluster_id(entity_id: int) -> bool:
    """True if the (public) entity id addresses the fresh cluster id space."""
    return entity_id >= FRESH_CLUSTER_ID_OFFSET


def to_public_fresh_cluster_id(raw_cluster_id: int) -> int:
    """Raw fresh cluster id (== root/min address id) -> public API id."""
    return raw_cluster_id + FRESH_CLUSTER_ID_OFFSET


def to_raw_fresh_cluster_id(entity_id: int) -> int:
    """Public fresh entity id -> raw cluster id in the fresh_* tables."""
    return entity_id - FRESH_CLUSTER_ID_OFFSET


def is_representable_entity_id(entity_id: int) -> bool:
    """True if a public entity id can exist at all.

    Legacy ids are int32-bound (Cassandra ``cluster_id``/``address_id`` and
    the tagstore mapping columns are 32-bit), and a fresh id unshifts to a
    raw id (min address id) that is int32-bound too. Ids in the gap between
    the legacy ceiling and the offset, beyond the fresh range, or negative
    address no row in any store — treat them like absent ids instead of
    letting them reach an int32/int4 bind.
    """
    return (0 <= entity_id < 2**31) or (
        FRESH_CLUSTER_ID_OFFSET <= entity_id < FRESH_CLUSTER_ID_OFFSET + 2**31
    )
