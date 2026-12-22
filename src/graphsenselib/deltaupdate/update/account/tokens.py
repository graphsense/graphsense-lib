import logging
from dataclasses import dataclass

import pandas as pd
from eth_abi import decode
from eth_utils import function_abi_to_4byte_selector, to_hex

from graphsenselib.utils.constants import (
    WETH9_DEPOSIT_TOPIC,
    WETH9_WITHDRAWAL_TOPIC,
    WRAPPED_NATIVE_ADDRESSES,
)

logger = logging.getLogger(__name__)

# The null address as an indexed topic: the missing party of a mint or burn.
NULL_TOPIC = bytes(32)


@dataclass
class TokenTransfer:
    from_address: bytes
    to_address: bytes
    value: int
    asset: str
    decimals: int
    coin_equivalent: bool
    usd_equivalent: bool
    eur_equivalent: bool
    block_id: int
    tx_hash: bytes
    log_index: int


class ERC20Decoder:
    def __init__(self, currency: str, supported_tokens: pd.DataFrame):
        from web3 import Web3

        self.w3 = Web3()

        self.token_transfer_event_abi = {
            "anonymous": False,
            "inputs": [
                {"indexed": True, "name": "from", "type": "address"},
                {"indexed": True, "name": "to", "type": "address"},
                {"indexed": False, "name": "value", "type": "uint256"},
            ],
            "name": "Transfer",
            "type": "event",
        }

        self.token_transfer_event_selector = self.get_event_selector(
            self.token_transfer_event_abi
        )

        self.currency = currency.upper()
        self.supported_tokens = supported_tokens

    def get_event_selector(self, event_abi):
        return to_hex(function_abi_to_4byte_selector(event_abi))

    def topic_to_address(self, topic):
        return bytes.fromhex(
            self.w3.to_checksum_address(decode(["address"], topic)[0])[2:]
        )

    def log_to_transfer(self, log):
        if "0x" + log.address.hex() in self.supported_tokens["token_address"].values:
            return self.decode_transfer(log)

    def decode_transfer(self, log):
        is_transfer = (
            "0x" + log.topics[0].hex()[:8] == self.token_transfer_event_selector
        )
        # WETH9 and WTRX wrap and unwrap without a Transfer event: deposit()
        # emits Deposit(dst, wad), withdraw() emits Withdrawal(src, wad). Read
        # them as a mint from / burn to the null address (see utils/constants.py).
        is_wrap_unwrap = log.address in WRAPPED_NATIVE_ADDRESSES and (
            log.topics[0] in (WETH9_DEPOSIT_TOPIC, WETH9_WITHDRAWAL_TOPIC)
        )
        if is_transfer or is_wrap_unwrap:
            if (
                "0x" + log.address.hex()
                not in self.supported_tokens["token_address"].values
            ):
                raise Exception(
                    "Unsupported token, use the log_to_transfer function instead"
                )

            try:
                if is_transfer:
                    sender_topic, recipient_topic = log.topics[1], log.topics[2]
                elif log.topics[0] == WETH9_DEPOSIT_TOPIC:
                    sender_topic, recipient_topic = NULL_TOPIC, log.topics[1]
                else:
                    sender_topic, recipient_topic = log.topics[1], NULL_TOPIC
                sender = self.topic_to_address(sender_topic)
                recipient = self.topic_to_address(recipient_topic)
                value = decode(["uint256"], log.data)[0]
                mask = (
                    self.supported_tokens["token_address"] == "0x" + log.address.hex()
                )
                asset = self.supported_tokens[mask]["currency_ticker"].values[0]
                peg = self.supported_tokens[mask]["peg_currency"].values[0]
                # Unpegged tokens (missing/empty peg, incl. pandas NaN) carry no
                # fiat equivalent.
                peg = "" if pd.isna(peg) else str(peg).upper()
                coin_equivalent = peg == self.currency
                usd_equivalent = peg == "USD"
                eur_equivalent = peg == "EUR"
                decimals = self.supported_tokens[mask]["decimals"].values[0]

                return TokenTransfer(
                    from_address=sender,
                    to_address=recipient,
                    value=value,
                    asset=asset,
                    decimals=decimals,
                    coin_equivalent=coin_equivalent,
                    usd_equivalent=usd_equivalent,
                    eur_equivalent=eur_equivalent,
                    block_id=log.block_id,
                    tx_hash=log.tx_hash,
                    log_index=log.log_index,
                )
            except Exception as e:
                # A malformed / non-standard Transfer log is dropped rather than
                # failing the whole block; log it so silent data loss is visible.
                logger.warning(
                    "Could not decode Transfer log (log_index=%s token=0x%s): %s",
                    log.log_index,
                    log.address.hex(),
                    e,
                )
                return None  # cant be decoded
        else:
            return None  # not a transfer event
