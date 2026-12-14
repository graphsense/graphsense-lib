"""
Edge case regression tests: baseline container vs current code.

These are hand-written regression tests for specific edge cases and bug fixes.
They use the baseline Docker container as reference (previous stable release).

Each endpoint gets its own test method for better granularity and easier
debugging when regressions occur.

For auto-generated regression tests, see test_baseline_regression.py.
For Loki log-derived tests, see test_loki_generated.py.

Usage:
    # Run all edge case regression tests (quick depth = edge-case suite only)
    make rest REF=api.iknaio.com CUR=local DEPTH=quick

    # Or against a specific baseline version served locally
    make rest REF=v25.11.16 CUR=local DEPTH=quick
"""

import json
import logging
import os
import time
from typing import Any, Dict
from urllib.parse import urljoin

import pytest
import requests

logger = logging.getLogger(__name__)

# Server URLs from environment
CURRENT_SERVER = os.environ.get("CURRENT_SERVER", "http://localhost:9000")
BASELINE_SERVER = os.environ.get("BASELINE_SERVER", "http://localhost:9001")

HEADERS = {"Content-Type": "application/json", "Accept": "application/json"}

AUTHENTICATED_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json",
}

# Per-server API keys, needed once BASELINE_SERVER points at a deployment whose
# gateway validates them (e.g. https://api.iknaio.com). See test_baseline_regression.
CURRENT_AUTH = os.environ.get("CURRENT_AUTH")
BASELINE_AUTH = os.environ.get("BASELINE_AUTH")

# Extra per-server headers (JSON), to replay what an API gateway injects in front
# of the baseline. See test_baseline_regression for the rationale.
CURRENT_HEADERS = json.loads(os.environ.get("CURRENT_HEADERS") or "{}")
BASELINE_HEADERS = json.loads(os.environ.get("BASELINE_HEADERS") or "{}")


def headers_for(base_url: str, authenticated: bool) -> Dict[str, str]:
    """Headers for a request, carrying the API key of the server being addressed.

    Anonymous requests omit the key on purpose — the tag-obfuscation tests depend
    on it — and are only ever sent to the current server, which is not fronted by
    a validating gateway.
    """
    request_headers = dict(AUTHENTICATED_HEADERS if authenticated else HEADERS)
    if authenticated:
        key = BASELINE_AUTH if base_url == BASELINE_SERVER else CURRENT_AUTH
        if key:
            request_headers["Authorization"] = key
        request_headers.update(
            BASELINE_HEADERS if base_url == BASELINE_SERVER else CURRENT_HEADERS
        )
    return request_headers


def get_data_from_endpoint(
    base_url: str, endpoint: str, authenticated: bool = True
) -> tuple[Dict[str, Any], float]:
    """Get data from an endpoint."""
    now = time.time()
    url = urljoin(base_url + "/", endpoint.lstrip("/"))
    response = requests.get(url, headers=headers_for(base_url, authenticated))
    response.raise_for_status()
    elapsed = time.time() - now
    return response.json(), elapsed


def compare_outputs(
    baseline_data: Dict[str, Any], current_data: Dict[str, Any]
) -> Dict[str, Any]:
    """Compare outputs with detailed differences."""
    if isinstance(baseline_data, list):
        baseline_data = {"items": baseline_data}
    if isinstance(current_data, list):
        current_data = {"items": current_data}

    result = {
        "are_equal": False,
        "differences": [],
        "baseline_keys": list(baseline_data.keys()),
        "current_keys": list(current_data.keys()),
    }

    missing_in_current = set(result["baseline_keys"]) - set(result["current_keys"])
    missing_in_baseline = set(result["current_keys"]) - set(result["baseline_keys"])

    if missing_in_current:
        result["differences"].append(
            f"Keys missing in current: {list(missing_in_current)}"
        )
    if missing_in_baseline:
        result["differences"].append(
            f"Keys missing in baseline: {list(missing_in_baseline)}"
        )

    common_keys = set(result["baseline_keys"]) & set(result["current_keys"])
    for key in common_keys:
        if baseline_data[key] != current_data[key]:
            if isinstance(baseline_data[key], list) and isinstance(
                current_data[key], list
            ):
                if len(baseline_data[key]) != len(current_data[key]):
                    result["differences"].append(
                        f"List length difference in '{key}': "
                        f"{len(baseline_data[key])} != {len(current_data[key])}"
                    )
                else:
                    for i, (baseline_item, current_item) in enumerate(
                        zip(baseline_data[key][:5], current_data[key][:5])
                    ):
                        if baseline_item != current_item:
                            result["differences"].append(
                                f"First difference in '{key}' at index {i}: "
                                f"{baseline_item} != {current_item}"
                            )
                            break
            else:
                result["differences"].append(
                    f"Difference in '{key}': {baseline_data[key]} != {current_data[key]}"
                )

    result["are_equal"] = len(result["differences"]) == 0
    return result


class EdgeCaseRegressionTestBase:
    """Base class for edge case regression tests using baseline container."""

    baseline_url: str = BASELINE_SERVER
    current_url: str = CURRENT_SERVER

    def compare_instances(self, call: str) -> Dict[str, Any]:
        """Compare outputs from baseline and current servers."""
        current_data, current_time = get_data_from_endpoint(self.current_url, call)
        baseline_data, baseline_time = get_data_from_endpoint(self.baseline_url, call)
        comparison = compare_outputs(baseline_data, current_data)

        speedup = baseline_time / current_time if current_time > 0 else float("inf")
        logger.info(
            f"Call: {call} | Speed: baseline={baseline_time:.2f}s, "
            f"current={current_time:.2f}s, speedup={speedup:.1f}x"
        )

        return comparison

    def assert_call_equal(self, call: str):
        """Assert a single call returns equal results."""
        logger.info(f"Testing call: {call}")
        comparison = self.compare_instances(call)
        if not comparison["are_equal"]:
            diff_details = "\n".join(comparison["differences"])
            pytest.fail(
                f"Outputs differ for call: {call}\n\nDetailed differences:\n{diff_details}"
            )


# =============================================================================
# Conversion endpoint tests (DeFi swaps, bridges, atomic swaps)
# =============================================================================


class TestEdgeCaseRegressionConversions(EdgeCaseRegressionTestBase):
    """Edge case regression tests for conversion endpoints."""

    @pytest.mark.regression
    def test_conversions_dex_swap(self):
        """DEX swap conversion."""
        self.assert_call_equal(
            "eth/txs/0x76f4263391a7d72f66cb1f254e8643e37ca739ab2859b9e9cd5b5bda3194332b/conversions"
        )

    @pytest.mark.regression
    def test_conversions_bridge_eth_to_btc(self):
        """Bridge ETH to BTC conversion."""
        self.assert_call_equal(
            "eth/txs/0x6D65123E246D752DE3F39E0FDF5B788BAAD35A29B7E95B74C714E6C7C1EA61DD/conversions"
        )

    @pytest.mark.regression
    def test_conversions_atomic_swap_send(self):
        """Atomic swap send conversion."""
        self.assert_call_equal(
            "eth/txs/0xD49764B134172947F5226038CD80C8068B76A1F785C6696A34ECDCF29C4D3C78/conversions"
        )

    @pytest.mark.regression
    def test_conversions_atomic_swap_receive(self):
        """Atomic swap receive conversion."""
        self.assert_call_equal(
            "eth/txs/0x5DA7B9D34173E74F1594726B718D0759D5877E14C3CAA8612838A109C196EEEE/conversions"
        )

    @pytest.mark.regression
    def test_conversions_atomic_swap_refund(self):
        """Atomic swap refund conversion."""
        self.assert_call_equal(
            "eth/txs/0x9BD32A4E5B2BC63E858A04F2B8050A8168FBB6CA57A846769348BB1C1B862836/conversions"
        )

    @pytest.mark.regression
    def test_conversions_eth_to_token(self):
        """ETH to token conversion."""
        self.assert_call_equal(
            "eth/txs/0x42D529A72CECD6ECE546D5AC0D2A6C2A9407876B66478A33917D8928833433F8/conversions"
        )

    @pytest.mark.regression
    def test_conversions_eth_to_btc_thorchain(self):
        """ETH to BTC via Thorchain conversion."""
        self.assert_call_equal(
            "eth/txs/0x16ed29f9bf9914ea3b62e4e94829eaef10118d04e82849a285ef8a5700defa1a/conversions"
        )

    @pytest.mark.regression
    def test_conversions_thorchain_second_endpoint(self):
        """Thorchain second endpoint conversion."""
        self.assert_call_equal(
            "eth/txs/ce09a43f14088aa5ab1e2366609678c03f4b1023b5e372c6a208201601a9270f/conversions"
        )

    @pytest.mark.regression
    def test_conversions_swap_trace0_null_trace_address(self):
        """Swap with trace0 trace_address == None."""
        self.assert_call_equal(
            "eth/txs/250bb9fd01c35f36b96eeac039de3841013c9ac63a74788976900a713ccd2695/conversions"
        )

    @pytest.mark.regression
    def test_conversions_bridge_eth_btc_with_log(self):
        """Bridge ETH -> BTC with log (OP RETURN)."""
        self.assert_call_equal(
            "eth/txs/9ADD0876DC5478BC9658C10033AC59B8C504A5122266DBBBDE289BEEF2DF3D97/conversions"
        )

    @pytest.mark.regression
    def test_conversions_bridge_eth_btc_direct_memo(self):
        """Bridge ETH -> BTC without log (direct memo)."""
        self.assert_call_equal(
            "eth/txs/0xC0915244DC52B5EFC4F602A7C68874D689AB6F8B71D151D39244617030DB89E0/conversions"
        )

    @pytest.mark.regression
    def test_conversions_bridge_btc_eth_subtx(self):
        """Bridge BTC -> ETH (subtx)."""
        self.assert_call_equal(
            "eth/txs/e2948634dce13d0998dbd65a0f56ffa8d4f070088cce57cc09cc366981073f9f_I321/conversions"
        )

    @pytest.mark.regression
    def test_conversions_bridge_btc_eth_general(self):
        """Bridge BTC -> ETH (general)."""
        self.assert_call_equal(
            "eth/txs/e2948634dce13d0998dbd65a0f56ffa8d4f070088cce57cc09cc366981073f9f/conversions"
        )

    @pytest.mark.regression
    def test_conversions_curve_stableswap_usdc_usdt(self):
        """Curve 3pool StableSwap USDC -> USDT (TokenExchange event)."""
        self.assert_call_equal(
            "eth/txs/0xd58399684daca775f09742e76e48395b4c6979fa9d46daaf20d6a97eac7c9272/conversions"
        )

    def assert_dex_swap(
        self, tx_hash: str, swapper: str, sold: tuple[str, int], bought: tuple[str, int]
    ):
        """Assert that the current server reports one conversion for an eth tx:
        a DEX swap in which `swapper` sold and bought the given (asset, amount).

        For swaps that releases before the fix do not report, or report for
        another address, so they cannot be compared with the baseline.
        """
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"eth/txs/{tx_hash}/conversions"
        )
        assert len(conversions) == 1, f"expected one conversion, got {conversions}"
        swap = conversions[0]
        assert swap["conversion_type"] == "dex_swap"
        assert swap["from_address"] == swapper
        assert (swap["from_asset"], int(swap["from_amount"], 16)) == sold
        assert (swap["to_asset"], int(swap["to_amount"], 16)) == bought

    @pytest.mark.regression
    def test_conversions_pancakeswap_v3_pool(self):
        """ETH for USDT through a PancakeSwap v3 pool.

        The Swap event of these pools has two fields more than the one of
        Uniswap v3, so it has a signature of its own, which was not known.
        """
        self.assert_dex_swap(
            "0x8dc98bff21ed86231b5d717aa0cfe8abee2b259c0151d71c446d53482c4e26d1",
            swapper="0xa39e3cf6a46a6099eb1836c3ad691231ceb758d4",
            sold=("native", 8225728415891918),
            bought=("0xdac17f958d2ee523a2206206994597c13d831ec7", 31150285),
        )

    @pytest.mark.regression
    def test_conversions_0x_otc_order(self):
        """ETH for a token from an OTC order on the 0x Exchange Proxy.

        The only swap event of the tx is OtcOrderFilled, which was not known.
        """
        self.assert_dex_swap(
            "0x3dad6b728df862220485277618a2244cbb290c7fcfec2fe75fbcbd50d15a3bb8",
            swapper="0x86d9dc0fc8bc5ad48373eeefaff4826a081db114",
            sold=("native", 2000000000000000000),
            bought=(
                "0x1f9840a85d5af5bf1d1762f925bdaddc4201f984",
                731980937813386093455,
            ),
        )

    @pytest.mark.regression
    def test_conversions_1inch_limit_order(self):
        """A token for ETH through a 1inch limit order.

        A resolver sends the tx and fills the order; the maker of the order is
        the address that swaps. The only swap event of the tx that marks it is
        OrderFilled of the 1inch router, which was not known.
        """
        self.assert_dex_swap(
            "0x42d358b5c650d21ffd26379b8450c2c18fbae47d5694f52ae6e83c238a67684a",
            swapper="0xdf88f68c58edf72a737e1e6cb2a0722bfed45faa",
            sold=("0xf939e0a03fb07f59a73314e73794be0e57ac1b4e", 1300000000000000000000),
            bought=("native", 611533178890044304),
        )

    @pytest.mark.regression
    def test_conversions_0x_settler_through_allowance_holder(self):
        """USDC for ETH through the 0x Settler.

        No event of the tx marks the swap. The call that the tx makes does:
        exec() of the 0x AllowanceHolder, the entry to the Settler.
        """
        self.assert_dex_swap(
            "0x2387e6ee7c4f8247d402e7752c983c09060ac4501941761da64c4f3490e3e635",
            swapper="0x7f3b50774834b262bed0318d9c805ece97d8a79a",
            sold=("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 7000000),
            bought=("native", 3845381548329187),
        )

    @pytest.mark.regression
    def test_conversions_0x_settler_meta_transaction(self):
        """A token for ETH through the 0x Settler, as a meta transaction.

        A relayer sends executeMetaTxn() for the user that signed the swap, so
        the user is not the sender of the tx. Before, the Uniswap v3 pool of
        the tx was reported as the address that swaps (WETH for the token).
        """
        self.assert_dex_swap(
            "0x18d1270fe92cb72dfb3cc370b0d73554cd6401e08088b5c193041330e57dbe8d",
            swapper="0x8255da2b3e57acfa068f3b56922531b2214be9f3",
            sold=("0xf280b16ef293d8e534e370794ef26bf312694126", 13636265228898774),
            bought=("native", 2065392835467593119),
        )

    @pytest.mark.regression
    def test_conversions_uniswapx_order(self):
        """USDT for USDC through a UniswapX order.

        A filler sends the tx and pays the swapper of the order from its own
        funds. The only swap event of the tx is Fill of the UniswapX reactor,
        which names the swapper and was not known.
        """
        self.assert_dex_swap(
            "0xf5f5bd171749fdebc71017cfdcc2e81a03df9d2ee628c0b330b3c72fe5a26d0d",
            swapper="0x73eabfa9445b28fb4d78fce70fe84577ceb1bd17",
            sold=("0xdac17f958d2ee523a2206206994597c13d831ec7", 10000000000),
            bought=("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 9973532783),
        )

    @pytest.mark.regression
    def test_conversions_uniswapx_order_filled_from_a_pool(self):
        """WETH for a token through a UniswapX order that the filler fills from
        a Uniswap v2 pool in the same tx.

        The transfers of such a tx have the shape of those of an MEV bot, and a
        tx with that shape was skipped. Now the swap of the swapper that the
        Fill event names is reported.
        """
        self.assert_dex_swap(
            "0x6daec6c8fb3f7da39aaaac2ea8edb1acf44872c373308a28750cf61aaa85d7e6",
            swapper="0x72edc05ef72e1aa84b5de367cd65b48bb6d5bb61",
            sold=("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", 184800186274545821),
            bought=(
                "0x9f13240c95694f203a94e4670a5c5d742b318e58",
                656545165783167174641330,
            ),
        )

    @pytest.mark.regression
    def test_conversions_1inch_order_filled_from_pools(self):
        """A token for USDC through a 1inch limit order that the resolver fills
        from two pools in the same tx.

        Same shape as the UniswapX order filled from a pool. Now the swap of
        the maker that the OrderFilled event names is reported.
        """
        self.assert_dex_swap(
            "0x650ee614cc3dcc1a2895a5cbcfa038b6a01deae8da6bb026f625eab9c5bfbd67",
            swapper="0xb8eb0b168e918b01686d63363db31b9ffc234fbd",
            sold=(
                "0x9609b540e5dedddb147abbf9812ade06b1e61b2c",
                684865480290238587765570,
            ),
            bought=("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 1732328451),
        )

    @pytest.mark.regression
    def test_conversions_sell_split_over_two_pools(self):
        """A token for WETH, split by the router over a Uniswap v2 and a
        Uniswap v3 pool.

        The sender of the tx sends the token in two transfers and gets WETH in
        two transfers, where a swap needed exactly one transfer each way. Now
        the amounts are summed when the sender sends one asset and gets one
        other asset.
        """
        self.assert_dex_swap(
            "0xf59bbeb6f2e4f6cbbcfcf6cd713d79459f0297f40ffb55506ba55c4f69c1add2",
            swapper="0x744df86db0e8fae70ed6ba452bccd444ecb49958",
            sold=(
                "0xb627a1bf727f578384ba18b2a2b46f4fb924ab3b",
                177439675088781792750503677,
            ),
            bought=("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", 702471257880409967),
        )

    @pytest.mark.regression
    def test_conversions_several_transfers_of_one_asset_are_no_swap(self):
        """Control for the split sell: a tx of a trading bot whose sender sends
        ETH and gets ETH, in two transfers each.

        Amounts are summed only for a swap between two different assets, so
        the sender has no conversion. The only swap in the tx is the one of the
        1inch order maker that the bot fills: a token for WETH.
        """
        self.assert_dex_swap(
            "0xcb51cc795fccee5df8468c88475be47dda46ba014c4d649a2ecd44d39d5876f2",
            swapper="0xfbd86e3ae673f1466d01cbd2d42c2b582c3b30a3",
            sold=(
                "0xb3fcdfb6db85847619e3dc20084faba152ffeafa",
                12370946454849782151684,
            ),
            bought=("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", 5264232533978631),
        )

    @pytest.mark.regression
    def test_conversions_swap_event_without_sender(self):
        """A tx with a decoded Swap event that has no sender field.

        Reading the sender of the event raised KeyError 'sender', so the
        endpoint answered HTTP 500 (get_data_from_endpoint raises on it). Not
        pinned: whether the swap of ETH for USDC that the tx then bridges
        through Stargate is reported.
        """
        conversions, _ = get_data_from_endpoint(
            self.current_url,
            "eth/txs/0x417e243caaaa6a1238fe09c985e190cc8b608dcea87789dc9b741341b184fc42/conversions",
        )
        assert isinstance(conversions, list)

    @pytest.mark.regression
    def test_conversions_failed_contract_creation(self):
        """A tx whose contract creation failed: its root trace has no receiver.

        Normalizing that trace raised, so the endpoint answered HTTP 500. Now
        the tx has no conversion.
        """
        conversions, _ = get_data_from_endpoint(
            self.current_url,
            "eth/txs/0x8850c48bf934b8626ddd834181c4665d00cca50d77371256804b4424faee42a9/conversions",
        )
        assert conversions == []

    @pytest.mark.regression
    def test_conversions_pool_is_not_the_swapper(self):
        """USDC for WBTC by a trading bot at a Uniswap v3 pool.

        Before, the pool was reported as the address that swaps (WBTC for
        USDC, the reverse trade). A pool is a venue and never the swapper; the
        bot is the first address that swapped, net.
        """
        self.assert_dex_swap(
            "0xd3911e1259733c3ffa2e0e6801e7fa16f88ad6e6f9f1eaa451590712244e4ab7",
            swapper="0x0000006daea1723962647b7e189d311d757fb793",
            sold=("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 19970984917),
            bought=("0x2260fac5e5542a773aa44fbcfedf7c193bc2c599", 59270000),
        )

    @pytest.mark.regression
    def test_conversions_bought_asset_goes_to_another_address(self):
        """WETH for USDT, where the pool sends the USDT to an address other
        than the sender of the tx.

        The sender only pays and the receiver only gets, so no address swapped
        net and the tx had no conversion. Now the swap is reported for the
        sender, with the receiver as to_address.
        """
        tx_hash = "0xe33ede9cf8b7a94a7e9b2c1a0c08c7b6997335e9ff3fe3057be1813a8e2a0919"
        self.assert_dex_swap(
            tx_hash,
            swapper="0xc3a99a855d060d727367c599ecb2423e0bebee24",
            sold=("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", 36640598656910900000),
            bought=("0xdac17f958d2ee523a2206206994597c13d831ec7", 96507537382),
        )
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"eth/txs/{tx_hash}/conversions"
        )
        assert (
            conversions[0]["to_address"] == "0xd17b3c9784510e33cd5b87b490e79253bcd81e2e"
        )

    @pytest.mark.regression
    def test_conversions_one_swap_per_pool_of_a_bot(self):
        """A bot pays WETH at two pools and gets a different token from each.

        The bot pays one asset and gets two, so it did not swap one asset for
        one other and the tx had no conversion. Now the tx has one swap per
        pool the bot traded at.
        """
        tx_hash = "0x9f48f51ef309d706d3a7798ad86e647d3a63f7d306e4e6dd9b5fd9bcc6571ac3"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"eth/txs/{tx_hash}/conversions"
        )
        bot = "0x429cf888dae41d589d57f6dc685707bec755fe63"
        weth = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
        assert sorted(
            (
                c["conversion_type"],
                c["from_address"],
                c["to_address"],
                c["from_asset"],
                int(c["from_amount"], 16),
                c["to_asset"],
                int(c["to_amount"], 16),
            )
            for c in conversions
        ) == sorted(
            [
                (
                    "dex_swap",
                    bot,
                    bot,
                    weth,
                    152735999959498752,
                    "0xfb642b299917d0e1133da0a75a4ce212bd2acffa",
                    1215698095728231,
                ),
                (
                    "dex_swap",
                    bot,
                    bot,
                    weth,
                    155183999969394688,
                    "0x24d541c86dd44bc6ce0a0511cf3146c37388ec4c",
                    1035242324361216,
                ),
            ]
        )

    @pytest.mark.regression
    def test_conversions_cyclic_arbitrage_is_no_swap(self):
        """A bot buys a token for WETH at a Uniswap v3 pool, sells it for more
        WETH at a second pool and keeps the difference.

        The bot paid no asset on balance, so its two trades are hops and the
        tx has no conversion. Before, the first pool was the swapper of the
        token for WETH. Not a comparison: the deployed API returns that row.
        """
        tx_hash = "0x41cb3051d55a9dcb86c5600c8b1e39fd49373b3f82682e06813351fef9bbe805"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"eth/txs/{tx_hash}/conversions"
        )
        assert conversions == []

    @pytest.mark.regression
    def test_conversions_adding_liquidity_through_a_zap_is_no_swap(self):
        """A Zapper ZapIn: the user pays ALCX and gets shares of the SushiSwap
        ALCX/WETH pool. The zap contract swaps half of the ALCX for WETH at
        the pool and adds both as liquidity.

        The pool mints the shares in the tx, so the user bought nothing at a
        venue and the tx has no conversion. Before, it had a swap of ALCX for
        the share token. Not a comparison: the deployed API returns that row.
        """
        tx_hash = "0x4de0a5f70217d9703b0d333ff39220616565a1b5658eb9b86ed02091a972a856"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"eth/txs/{tx_hash}/conversions"
        )
        assert conversions == []

    @pytest.mark.regression
    def test_conversions_token_tax_is_part_of_the_sold_amount(self):
        """The sender sells a token with a 1 % transfer tax for ETH: of the
        336,938.76 tokens that leave the sender, 3,369.39 go to the tax
        wallet and 333,569.38 reach the Uniswap v2 pair.

        from_amount is what the sender paid, tax included. Before, it was the
        amount that reached the pair. to_amount is the ETH the sender got,
        after the fee the router keeps.
        """
        self.assert_dex_swap(
            "0xdd760f2d36787164fe2ccac7b68e47dd34837587594eab9ff828a2f8e1ee534f",
            swapper="0x840509b4f65e9c1c52b12b43a57b153577e469c8",
            sold=(
                "0x4583ce1d1c832de46bc89869c16f73b49ef50f82",
                336938764308000000000000,
            ),
            bought=("native", 4059317656160337),
        )

    @pytest.mark.regression
    def test_conversions_token_that_burns_a_share_of_a_sale_is_a_swap(self):
        """The sender sells CBR for TEND through two Uniswap v2 pairs. The CBR
        token takes 5 % of each transfer: of the 173,419.58 CBR that leave
        the sender, 4,335.49 are burned, 4,335.49 go to the token contract
        and 164,748.60 reach the pair.

        The tx burns a small share of the sold asset, so the asset is still
        traded and the tx has a swap, with the tax in from_amount. An asset
        counts as burned only when the tx burns half of the paid amount or
        more. Not a comparison: the deployed API reports the amount that
        reached the pair.
        """
        self.assert_dex_swap(
            "0x83d799b19c1a542667437e0ff94a1cb572f7b18754fb3071ad2d156ff10c747c",
            swapper="0x719b83b24c3b2f1bc6a168f965480a5a2e4fad8d",
            sold=(
                "0x4ba012f6e411a1be55b98e9e62c3a4ceb16ec88b",
                173419581375164317532644,
            ),
            bought=(
                "0x1453dbb8a29551ade11d89825ca812e05317eaeb",
                126880229035803949548,
            ),
        )

    @pytest.mark.regression
    def test_conversions_trx_token_for_trx_at_justswap(self):
        """A token for TRX at a JustSwap (SunSwap v1) exchange.

        The exchange pays the TRX in an internal tx, which was not counted as
        TRX, and its TrxPurchase event was not known, so the tx had no
        conversion. Addresses and tokens are Tron addresses, as on every
        other trx endpoint.
        """
        tx_hash = "f592da5390d10db1c456b51b378557aeb4305c4e9642cabd101f5162478ad76f"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"trx/txs/{tx_hash}/conversions"
        )
        user = "TYT9epJ7snaCoX4DFRJpFpYjK8mqyttB7B"
        assert [
            (
                c["conversion_type"],
                c["from_address"],
                c["to_address"],
                c["from_asset"],
                int(c["from_amount"], 16),
                c["to_asset"],
                int(c["to_amount"], 16),
                c["from_asset_transfer"],
                c["to_asset_transfer"],
            )
            for c in conversions
        ] == [
            (
                "dex_swap",
                user,
                user,
                "TYPkXfKaGBJDjjs1pf9Xum6TwLEVxj77S3",
                1000000,
                "native",
                3082790,
                f"0x{tx_hash}_T16",
                f"0x{tx_hash}_I24",
            )
        ]

    @pytest.mark.regression
    def test_conversions_trx_for_usdt_sent_to_another_address(self):
        """TRX for USDT at a SunSwap v2 pair, with the USDT sent to another
        address.

        The 2.16 TRX the sender paid counted as dust (the limit was 0.00001
        ether in wei, 10 million TRX in sun). The TRX the tx pays is the tx
        itself, not a trace _I0.
        """
        tx_hash = "23d5de9ee0072cc5d3818e5c4fe148eac0c7d082db47c12f2789dd5330871a66"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"trx/txs/{tx_hash}/conversions"
        )
        assert [
            (
                c["from_address"],
                c["to_address"],
                c["from_asset"],
                int(c["from_amount"], 16),
                c["to_asset"],
                int(c["to_amount"], 16),
                c["from_asset_transfer"],
            )
            for c in conversions
        ] == [
            (
                "TLj7LiUwgvznr2k8suvtBowGk6VcSJLTSn",
                "TX51NuyzU33oohKJZnzci5mDk6QsA8ziHf",
                "native",
                2162646,
                "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
                645100,
                f"0x{tx_hash}",
            )
        ]

    @pytest.mark.regression
    def test_conversions_trx_pool_that_buys_a_reward_token(self):
        """TRX for USDT at a Tron pool that also buys a reward token for the
        buyer at a second pool.

        Both pools log a TokenPurchase with five arguments, which the log
        signatures do not know, so the tx had no conversion. The reward
        token is no second bought asset.
        """
        tx_hash = "920610dd0784549a1032919b7affb7ec168f81da3ad43ac28a939f8d22132438"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"trx/txs/{tx_hash}/conversions"
        )
        assert [
            (
                c["from_address"],
                c["to_address"],
                c["from_asset"],
                int(c["from_amount"], 16),
                c["to_asset"],
                int(c["to_amount"], 16),
            )
            for c in conversions
        ] == [
            (
                "TA4AxvvaFL52MsSdY3Cs1hQwtUQpErxYcR",
                "TA4AxvvaFL52MsSdY3Cs1hQwtUQpErxYcR",
                "native",
                999999996,
                "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
                24835732,
            )
        ]

    @pytest.mark.regression
    def test_conversions_trx_token_for_trx_at_swapx(self):
        """A token for TRX at a SwapX (BNKRSWAP) pool.

        The pool logs onTrxPurchase, which the log signatures do not know,
        so the tx had no conversion. Not a comparison: the deployed API
        returns no conversion for this tx.
        """
        tx_hash = "a1823f9a81f8a0abcd2b1c65641a54f0872958cf4a550cc0dae35bd946f5b764"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"trx/txs/{tx_hash}/conversions"
        )
        assert [
            (
                c["from_address"],
                c["to_address"],
                c["from_asset"],
                int(c["from_amount"], 16),
                c["to_asset"],
                int(c["to_amount"], 16),
            )
            for c in conversions
        ] == [
            (
                "TSNiEdcrdaty5Ct1QvUAQrvfM7cQmvPzBu",
                "TSNiEdcrdaty5Ct1QvUAQrvfM7cQmvPzBu",
                "TKSLNVrDjb7xCiAySZvjXB9SxxVFieZA7C",
                56082937,
                "native",
                106612130,
            )
        ]

    @pytest.mark.regression
    def test_conversions_trx_dice_bet_is_no_swap(self):
        """A bet at a Tron dice game: the player pays 10 TRX and the game
        sends its mining token as a reward.

        The player pays one asset and gets another, but the tx has no swap
        event, so it has no conversion. A guard against a detector that reads
        every such tx as a swap: the deployed API returns no row either.
        """
        tx_hash = "ca3733efd6521aa383e150c96636565ca4109a3ac76f40302f2e527b72e615fd"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"trx/txs/{tx_hash}/conversions"
        )
        assert conversions == []

    @pytest.mark.regression
    def test_conversions_trx_proceeds_added_back_to_the_pool_is_no_swap(self):
        """A reinvest at a Tron vault: the vault sells 35.83 of a token for
        867.46 TRX at a pool, then adds 867.41 TRX and 35.72 of the token to
        the same pool as liquidity and gets pool shares.

        The vault passed the TRX on to the pool it got them from, so the
        0.05 TRX it keeps are no bought amount and the tx has no conversion.
        A guard: the deployed API returns no row either, the detector without
        this rule had a swap of 71.55 of the token for 0.05 TRX.
        """
        tx_hash = "6a0d93c7d629f77c2c427fbe16d5841467542f977d1e5bbefc8b82c4b6bfe7b9"
        conversions, _ = get_data_from_endpoint(
            self.current_url, f"trx/txs/{tx_hash}/conversions"
        )
        assert conversions == []


#    @pytest.mark.regression
#    def test_conversions_bridge_btc_eth_general(self):
#        """Bridge BTC -> ETH (general)."""
#        self.assert_call_equal(
#            "btc/txs/0B7B76EF969D20D3015CA92726F4BA0E2070D6920DDCAC2E61ABB07C72FD1878/conversions"
#        )


# =============================================================================
# Links endpoint tests (address/entity links with pagination)
# =============================================================================


class TestEdgeCaseRegressionLinks(EdgeCaseRegressionTestBase):
    """Edge case regression tests for links endpoints."""

    @pytest.mark.regression
    def test_links_eth_entity_316592288(self):
        """ETH entity links (was 60-70s, now 2s)."""
        self.assert_call_equal(
            "eth/clusters/316592288/links?neighbor=31455019&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_eth_address_8ccec5bfb049(self):
        """ETH address links (was 17s, now 0.6s)."""
        self.assert_call_equal(
            "eth/addresses/0x8ccec5bfb049af5dd2916853a14974b0a9f47e4d/links?neighbor=0x453290aaf6dca3cee4325bad3f52b1346b6213a7&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_eth_entity_225414228(self):
        """ETH entity links neighbor 229413023."""
        self.assert_call_equal(
            "eth/clusters/225414228/links?neighbor=229413023&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_eth_entity_276182118(self):
        """ETH entity links (was 45s, now 3.5s)."""
        self.assert_call_equal(
            "eth/clusters/276182118/links?neighbor=81071666&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_eth_entity_huge_addresses(self):
        """ETH entity links between 2 huge addresses."""
        self.assert_call_equal(
            "eth/clusters/225414228/links?neighbor=31455019&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_btc_entity_2647118(self):
        """BTC entity links."""
        self.assert_call_equal(
            "btc/clusters/2647118/links?neighbor=109578&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_btc_entity_cutoff(self):
        """BTC entity links cutoff test (pagesize=1)."""
        self.assert_call_equal("btc/clusters/2647118/links?neighbor=109578&pagesize=1")

    @pytest.mark.regression
    def test_links_btc_address_with_order(self):
        """BTC address links with order=desc."""
        self.assert_call_equal(
            "btc/addresses/bc1qm34lsc65zpw79lxes69zkqmk6ee3ewf0j77s3h/links?neighbor=bc1qc82pdh5zy8kk6gc0t0kjpggu9pg80zewsmy4ac&order=desc&pagesize=100"
        )

    @pytest.mark.regression
    def test_links_trx_address_with_pagination(self):
        """TRX address links with pagination token."""
        self.assert_call_equal(
            "trx/addresses/TCz47XgC9TjCeF4UzfB6qZbM9LTF9s1tG7/links?neighbor=TT8oWoMeoziArGXsPej6EYF5TN4WSUhvfu&order=desc&pagesize=2&page=264825815160586363:137:1"
        )

    @pytest.mark.regression
    def test_links_trx_address_cutoff(self):
        """TRX address links cutoff test."""
        self.assert_call_equal(
            "trx/addresses/TCz47XgC9TjCeF4UzfB6qZbM9LTF9s1tG7/links?neighbor=TT8oWoMeoziArGXsPej6EYF5TN4WSUhvfu&order=desc&pagesize=2"
        )

    @pytest.mark.regression
    def test_links_utxo_net_sender_in_outputs_is_linked(self):
        """A net sender appearing in the outputs still produces a link.

        btc tx 18fc9830...: bc1q3ng... is an input AND an output, netting to
        an outflow of 349 sat. Links deliberately keep RAW io membership
        semantics (id in inputs, neighbor in outputs), so the tx IS a link
        1oUWFer... -> bc1q3ng... even though the netted relations contain no
        such edge (the relations side of this tx is pinned by
        TestUtxoNettingDesiredSemantics). A baseline built from the short-lived netted
        /links code returns 0 links here; prod and everything else return 1.
        """
        pair = (
            "btc/addresses/1oUWFer56GT7RUkMs26Az6kmnGyySmdAA/links"
            "?neighbor=bc1q3ngmpljwztklmj5n7et4fv8k2kfjph28gwdefm&pagesize=10"
        )
        self.assert_call_equal(pair)

        data, _ = get_data_from_endpoint(self.current_url, pair)
        tx_hashes = {link.get("tx_hash") for link in data.get("links", [])}
        assert (
            "18fc98305665ece27f44912dca54a75a91c270e838b5972e80646c27eccc2224"
            in tx_hashes
        ), "raw io membership: both-sides output address must be linked"

    @pytest.mark.regression
    def test_links_utxo_net_receiver_of_same_tx_is_linked(self):
        """Positive control for the netting case: the same tx 18fc9830...

        bc1qfuys... is a pure output (net receiver), so the relation
        1oUWFer... -> bc1qfuys... exists and the tx is a link under both the
        netted and the pre-netting semantics — safe as a baseline comparison.
        """
        self.assert_call_equal(
            "btc/addresses/1oUWFer56GT7RUkMs26Az6kmnGyySmdAA/links"
            "?neighbor=bc1qfuyscyyxqyzuu6pd7fwqtv5kxwalp6ajd3h7xu&pagesize=10"
        )

    @pytest.mark.regression
    def test_links_trx_sparse_edge_desc_first_page(self):
        """Sparse edge on a huge candidate history, natural (desc) direction.

        TE6Jbt... has ~823K outgoing txs but shares only 2 txs with
        TU4vEr..., both at the recent end of the history — desc finds them
        in the first candidate batches, so this is fast on any version and
        safe as a baseline comparison. Pins that the probe-side rewrites
        (directed probe, per-tx-asset probe, IN-batched probes, slim
        candidate columns, candidate prefetch) leave the result identical.
        """
        self.assert_call_equal(
            "trx/addresses/TE6JbtSQ3zwFjWuGaYPWLX2oyzGXEUhGMJ/links"
            "?neighbor=TU4vEruvZwLLkSfV9bNw12EJTPvNr7Pvaa&pagesize=25"
        )

    @pytest.mark.regression
    def test_links_trx_asc_far_end_race_completes(self):
        """Ascending links scan whose links sit at the far end of the history.

        Same sparse edge as the desc test (TE6Jbt... -> TU4vEr..., 2 shared
        txs at the END of an ~823K-tx candidate history). An ascending scan
        walks the whole history before reaching them, which on the pre-fix
        code runs ~90-100s and is killed by the API gateway — that timeout
        is the bug (fixed by the sparse-edge direction race), so this cannot
        be a baseline comparison. Instead assert on the current server only
        that asc returns the provably complete link set: exactly the same
        links as the (trivially complete) desc scan, in reversed order, with
        no next page — which also pins that the race's flipped-scan result
        is only accepted when complete and is re-sorted into asc order.
        """
        desc_call = (
            "trx/addresses/TE6JbtSQ3zwFjWuGaYPWLX2oyzGXEUhGMJ/links"
            "?neighbor=TU4vEruvZwLLkSfV9bNw12EJTPvNr7Pvaa&pagesize=25"
        )
        asc_call = desc_call + "&order=asc"

        desc_data, _ = get_data_from_endpoint(self.current_url, desc_call)
        asc_data, asc_time = get_data_from_endpoint(self.current_url, asc_call)
        logger.info(f"asc far-end links answered in {asc_time:.2f}s")

        desc_links = desc_data.get("links", [])
        asc_links = asc_data.get("links", [])
        # premise: the edge is sparse and complete within one page
        assert len(desc_links) == 2, f"expected 2 desc links, got {len(desc_links)}"
        assert desc_data.get("next_page") in (None, ""), "desc edge must fit one page"
        # the actual regression: asc must return the complete set, asc-ordered
        assert asc_data.get("next_page") in (None, ""), "asc edge must fit one page"
        assert asc_links == list(reversed(desc_links)), (
            "asc links must be the complete desc link set in ascending order"
        )
        heights = [link["height"] for link in asc_links]
        assert heights == sorted(heights), f"asc links out of order: {heights}"

    @pytest.mark.regression
    def test_links_trx_large_candidate_probe_batching(self):
        """Large candidate set crossing the IN-batched probe threshold.

        TUMn53... vs TDqSqu... intersects a large TRX history, so single
        probe rounds exceed links_probe_in_min_statements and take the
        'transaction_id IN (...)' batched path. Pins that redistributing the
        IN results into per-candidate sub-results preserves the exact link
        set and ordering of the per-candidate point probes.
        """
        self.assert_call_equal(
            "trx/addresses/TUMn53bf4LzPwTgsysn9xQ63jywk16kv2o/links"
            "?neighbor=TDqSquXBgUCLYvYC4XZgrprLK589dkhSCf&pagesize=1000"
        )


# =============================================================================
# Transaction list endpoint tests (with filters)
# =============================================================================


class TestEdgeCaseRegressionTxsList(EdgeCaseRegressionTestBase):
    """Edge case regression tests for transaction list endpoints."""

    @pytest.mark.regression
    def test_txs_list_eth_address_with_height_filter(self):
        """ETH address txs with height filter (was 6s, now 1s)."""
        self.assert_call_equal(
            "eth/addresses/0x10c318b1d817396a8a66016438ac9dfb615ffcf1/txs?pagesize=100&min_height=7957441&order=desc"
        )

    @pytest.mark.regression
    def test_txs_list_tether_address_height_range(self):
        """Tether address with height range (was 1.3s, now 0.2s)."""
        self.assert_call_equal(
            "eth/addresses/0xdac17f958d2ee523a2206206994597c13d831ec7/txs?min_height=20698064&max_height=22567324&order=asc&pagesize=5"
        )

    @pytest.mark.regression
    def test_txs_list_small_pagesize(self):
        """Small pagesize test (was 0.37s, now 0.12s)."""
        self.assert_call_equal(
            "eth/addresses/0x255c0dc1567739ceb2c8cd0fddcf1706563868d0/txs?pagesize=1"
        )

    @pytest.mark.regression
    def test_txs_page_token_below_first_tx_does_not_500(self):
        """A page token whose secondary group predates the address's first tx.

        The eth-like scan widens its secondary-group window after a sparse
        round. Clamping that window to [sec_min, sec_max] inverts the range
        when the token's secondary id sits outside it — a token minted before
        the address's first tx, or against an older data generation — leaving
        an EMPTY window that the loop cannot advance from, because it reads
        the window's last element to pick the next group. That raised
        IndexError and surfaced as HTTP 500 on a request production answers
        with 200. Real TRX clients send such tokens; ten of them appear in the
        Loki replay set.

        Pinned as a comparison: production is correct here and the fix
        restores agreement with it.
        """
        self.assert_call_equal(
            "trx/addresses/TT8qvpubj3vxFqYYtGnD8ToXwPPotCxqrJ/txs"
            "?order=desc&page=299795344395337794%3A155%3A1&pagesize=25"
        )

    @pytest.mark.regression
    def test_txs_page_token_below_first_tx_token_currency(self):
        """Same empty-window crash reached through the token_currency path.

        Worth pinning separately: the asset filter builds a different query
        chunk set, so a fix that only guarded the native-asset path would
        still 500 here.
        """
        self.assert_call_equal(
            "trx/addresses/TRLjDBbQq9SD5EgBwbzCWrb1tJTCjDJ8jm/txs"
            "?order=desc&token_currency=usdt"
            "&page=346090586425524368%3A179%3A1&pagesize=25"
        )


# =============================================================================
# Tag obfuscation tests (anonymous vs authenticated)
# =============================================================================


class TestEdgeCaseRegressionObfuscation(EdgeCaseRegressionTestBase):
    """Edge case regression tests for tag obfuscation."""

    @pytest.mark.regression
    @pytest.mark.skipif(
        "iknaio.com" in CURRENT_SERVER,
        reason="hosted gateways 401 anonymous requests before the obfuscation "
        "middleware runs — only testable against a bare (local) server",
    )
    def test_obfuscation_anonymous_gets_obfuscated_tags(self):
        """Test that anonymous users get obfuscated tags (not zero tags).

        This catches the bug where get_show_private_tags() didn't check
        header_modifications from the plugin middleware.
        """
        call = "btc/addresses/3D4gm7eGSXiEkWS5V3hN9kDVo2eDGBK4eA/tag_summary"

        # Get data without auth header (anonymous user)
        data, _ = get_data_from_endpoint(self.current_url, call, authenticated=False)

        # Anonymous users should still get tags (not zero)
        assert data.get("tag_count", 0) > 0, (
            "Anonymous users should see obfuscated tags, not zero tags"
        )

        # But labels should be obfuscated (empty string)
        assert data.get("best_label") == "", (
            f"Labels should be obfuscated for anonymous users, got: {data.get('best_label')}"
        )

        # All label keys in summary should be empty
        for label_key in data.get("label_summary", {}).keys():
            assert label_key == "", f"Label keys should be obfuscated, got: {label_key}"


# =============================================================================
# Search endpoint tests (edge cases and partial matches)
# =============================================================================


class TestEdgeCaseRegressionSearch(EdgeCaseRegressionTestBase):
    """Edge case regression tests for search endpoint."""

    @pytest.mark.regression
    def test_search_btc_address_prefix(self):
        """Search BTC address prefix."""
        self.assert_call_equal("search?q=bc1qasd&limit=100&currency=btc")

    @pytest.mark.regression
    def test_search_eth_address_prefix(self):
        """Search ETH address prefix."""
        self.assert_call_equal("search?q=0x00000&limit=100")

    @pytest.mark.regression
    def test_search_trx_address_prefix(self):
        """Search TRX address prefix."""
        self.assert_call_equal("search?q=TCxZGE&limit=100")

    @pytest.mark.regression
    def test_search_trace_token_search(self):
        """Trace/token search."""
        self.assert_call_equal(
            "search?q=dbd6a65731ab62a68d3d89015a7557ae9376c4693b6e90e0e3c23c903aa89858_T198&limit=100"
        )

    @pytest.mark.regression
    def test_search_overflow_check_short(self):
        """Overflow check with short hex."""
        self.assert_call_equal("search?q=0xfffff")

    @pytest.mark.regression
    def test_search_overflow_check_longer(self):
        """Overflow check with longer hex."""
        self.assert_call_equal("search?q=0xfffff01")

    @pytest.mark.regression
    def test_search_no_results(self):
        """Search with no results expected."""
        self.assert_call_equal("search?q=0xfffff0193483022348723")

    @pytest.mark.regression
    def test_search_partial_tx_hash(self):
        """Partial transaction hash search."""
        self.assert_call_equal(
            "search?q=0x42D529A72CECD6ECE546D5AC0D2A6C2A9407876B66478A33917D8928833433F"
        )


# =============================================================================
# Bech32 in all uppercase (BIP173, QR codes) vs base58 lookalikes
# =============================================================================

BTC_BECH32 = "bc1qx8hyag2nvjjkkhdgjrslwlykm86pflqngexaxn"
LTC_BECH32 = "ltc1q000hma9ysnh7ref6crn45448vnw8vlwawlmxqe"
# base58: starts with "LTC1" by chance (always "L", then random characters)
LTC_BASE58_LOOKALIKE = "LTC1A4GhnLkKbpfkaDyXHTeShP2YksUVgY"


class TestEdgeCaseRegressionBech32Case(EdgeCaseRegressionTestBase):
    """Spellings whose results must not change: lowercase bech32, mixed case
    (invalid bech32, finds nothing), a base58 address that starts like
    bech32, and the address route, which already accepted uppercase bech32."""

    @pytest.mark.regression
    def test_search_btc_bech32_lowercase(self):
        self.assert_call_equal(f"search?q={BTC_BECH32}&currency=btc")

    @pytest.mark.regression
    def test_search_ltc_bech32_lowercase_prefix(self):
        self.assert_call_equal(f"search?q={LTC_BECH32[:10]}&limit=100&currency=ltc")

    @pytest.mark.regression
    def test_search_bech32_mixed_case(self):
        self.assert_call_equal(f"search?q=bC1{BTC_BECH32[3:]}&currency=btc")

    @pytest.mark.regression
    def test_search_ltc_base58_lookalike_prefix(self):
        # all uppercase with a bech32 prefix, yet the start of a base58 address
        self.assert_call_equal("search?q=LTC1A4G&limit=100&currency=ltc")

    @pytest.mark.regression
    def test_address_btc_bech32_uppercase(self):
        self.assert_call_equal(f"btc/addresses/{BTC_BECH32.upper()}")

    @pytest.mark.regression
    def test_address_ltc_bech32_uppercase(self):
        self.assert_call_equal(f"ltc/addresses/{LTC_BECH32.upper()}")


class TestUppercaseBech32Search:
    """An all-uppercase bech32 query finds the address, which is stored in
    lowercase, from the full address or its first characters; a base58
    address that starts the same way is still found as typed.

    Current-server invariant, not a baseline comparison: deployed prod finds
    nothing for the uppercase form.
    """

    def _addresses(self, query, currency):
        data, _ = get_data_from_endpoint(
            CURRENT_SERVER, f"search?q={query}&limit=100&currency={currency}"
        )
        return [a for c in data["currencies"] for a in c["addresses"]]

    @pytest.mark.regression
    @pytest.mark.parametrize(
        "query,currency,address",
        [
            (BTC_BECH32.upper(), "btc", BTC_BECH32),
            (BTC_BECH32.upper()[:12], "btc", BTC_BECH32),
            (LTC_BECH32.upper(), "ltc", LTC_BECH32),
            (LTC_BECH32.upper()[:12], "ltc", LTC_BECH32),
            ("LTC1A4G", "ltc", LTC_BASE58_LOOKALIKE),
        ],
    )
    def test_finds(self, query, currency, address):
        assert address in self._addresses(query, currency)

    @pytest.mark.regression
    def test_uppercase_finds_what_lowercase_finds(self):
        # no base58 BTC address starts with "BC1", so the results are the same
        prefix = BTC_BECH32[:12]
        assert self._addresses(prefix.upper(), "btc") == self._addresses(prefix, "btc")


# =============================================================================
# Cross-chain related addresses (pubkey symmetry)
# =============================================================================


class TestEdgeCaseRegressionRelatedAddresses(EdgeCaseRegressionTestBase):
    """Tests that cross-chain pubkey clusters are symmetric.

    Every address in a pubkey cluster must see the same full set of
    related addresses (minus itself).  Querying from BTC, BCH, LTC,
    ZEC, ETH, or TRX must all yield the same cluster members.
    """

    # A known cross-chain cluster
    CLUSTER = [
        ("btc", "1G47mSr3oANXMafVrR8UC4pzV7FEAzo3r9"),
        ("bch", "1G47mSr3oANXMafVrR8UC4pzV7FEAzo3r9"),
        ("ltc", "LaH52f9sspcacPMf2Z7mU5tkhKcWJxvAgA"),
        ("zec", "t1YvimnGBmVA7xDiPnqwbKsvujmSJz4X5m2"),
        ("eth", "0x0d0707963952f2fba59dd06f2b425ace40b492fe"),
        ("trx", "TBA6CypYJizwA9XdC7Ubgc5F1bxrQ7SqPt"),
    ]

    def _get_full_cluster(self, base_url, currency, address):
        """Query related_addresses and return the full cluster set (self + related)."""
        call = f"{currency}/addresses/{address}/related_addresses"
        data, _ = get_data_from_endpoint(base_url, call)
        cluster = {(currency, address)}
        for r in data["related_addresses"]:
            cluster.add((r["currency"], r["address"]))
        return cluster

    @pytest.mark.regression
    def test_crosschain_cluster_symmetry(self):
        """All members of a pubkey cluster must yield the same full set."""
        reference = None
        reference_currency = None

        for currency, address in self.CLUSTER:
            cluster = self._get_full_cluster(self.current_url, currency, address)

            if reference is None:
                reference = cluster
                reference_currency = currency
                continue

            if cluster != reference:
                missing = reference - cluster
                extra = cluster - reference
                pytest.fail(
                    f"Cluster mismatch querying from {currency} vs {reference_currency}.\n"
                    f"  Missing: {missing}\n"
                    f"  Extra:   {extra}"
                )

    @pytest.mark.regression
    def test_crosschain_cluster_contains_bch(self):
        """BCH must appear in related addresses when querying from any network."""
        bch_member = ("bch", "1G47mSr3oANXMafVrR8UC4pzV7FEAzo3r9")

        for currency, address in self.CLUSTER:
            if currency == "bch":
                continue
            cluster = self._get_full_cluster(self.current_url, currency, address)
            assert bch_member in cluster, (
                f"BCH missing from related addresses when querying from {currency}"
            )


# =============================================================================
# Desired-semantics tests (current server only — strict xfail until implemented)
# =============================================================================


class TestUtxoNettingDesiredSemantics:
    """Indicator for the UTXO relations netting semantics.

    Relations are currently derived from per-(tx, address) NETTED flows
    (net senders x net receivers, graphsense-spark splitTransactions +
    the delta updater's dbdelta_from_utxo_transaction). Netting drops real
    output receipt whenever an address appears on both sides of a tx and
    loses value overall — bad semantics for relations.

    btc tx 18fc98305665ece27f44912dca54a75a91c270e838b5972e80646c27eccc2224:
    1oUWFer... is an input; the outputs pay bc1qfuysc... AND bc1q3ng...
    (the latter is also an input and nets to -349 sat). The outgoing
    relations of 1oUWFer... should list BOTH output addresses, but netting
    drops bc1q3ng....

    strict xfail: once the transform's netting is fixed and the keyspaces
    re-transformed, this XPASSes and fails the suite — remove the marker
    then. /links deliberately keeps raw io membership semantics and already
    returns the tx for both pairs (list_links in
    graphsenselib.db.asynchronous.cassandra).
    """

    @pytest.mark.regression
    @pytest.mark.xfail(
        strict=True,
        reason="UTXO relations net flows per (tx, address); the netted-away "
        "output receipt of bc1q3ng... is missing from outgoing relations",
    )
    def test_outgoing_relations_list_raw_output_addresses(self):
        data, _ = get_data_from_endpoint(
            CURRENT_SERVER,
            "btc/addresses/1oUWFer56GT7RUkMs26Az6kmnGyySmdAA/neighbors"
            "?direction=out&pagesize=100",
        )
        neighbors = {n["address"]["address"] for n in data.get("neighbors") or []}
        assert "bc1qfuyscyyxqyzuu6pd7fwqtv5kxwalp6ajd3h7xu" in neighbors
        assert "bc1q3ngmpljwztklmj5n7et4fv8k2kfjph28gwdefm" in neighbors


class TestWithdrawalVisibilityDesiredSemantics:
    """Indicator for EIP-4895 withdrawal visibility in address tx listings.

    Post-Shanghai validator withdrawals are ingested as tx_hash-less reward
    traces (raw trace table) and credited to balances, but they carry no
    transaction, so they are excluded from address_transactions and thus
    from /addresses/{a}/txs — an address's listed history does not
    reconcile with its total_received/balance (Etherscan solves this with
    a separate 'Beacon Chain Withdrawals' tab). Decided 2026-08-20: not
    worth the blast radius for now (evaluated designs: dedicated table
    merged into the txs endpoint at serve time was the best candidate).

    0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f is a withdrawal vault: it
    received withdrawal index 1041981 (12210183 Gwei) in block 17100000.
    That credit should appear in its tx listing for that height.

    strict xfail: once withdrawal visibility is implemented (and the
    keyspace carries it), this XPASSes and fails the suite — remove the
    marker then.
    """

    VAULT = "0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f"
    WITHDRAWAL_WEI = 12_210_183 * 10**9

    @pytest.mark.regression
    @pytest.mark.xfail(
        strict=True,
        reason="EIP-4895 withdrawals are balance-only: no address_transactions "
        "rows, so the credit in block 17100000 is missing from the listing",
    )
    def test_withdrawal_credit_listed_in_address_txs(self):
        data, _ = get_data_from_endpoint(
            CURRENT_SERVER,
            f"eth/addresses/{self.VAULT}/txs"
            "?min_height=17100000&max_height=17100000&pagesize=100",
        )
        credits_at_height = [
            tx
            for tx in data.get("address_txs") or []
            if tx.get("height") == 17100000
            and tx.get("value", {}).get("value") == self.WITHDRAWAL_WEI
        ]
        assert credits_at_height, (
            "withdrawal credit of 12210183 Gwei at block 17100000 not in listing"
        )


class TestOutOfRangeEntityIds:
    """Entity ids outside the representable spaces must not 500.

    Public ids exist only in [0, 2**31) (legacy, int32-bound) or
    [2**33, 2**33 + 2**31) (fresh offset + int32-bound raw id). Ids in
    between (like 2280857679, from a prod alert) used to reach the int4/int32
    binds and blow up: asyncpg DataError on /clusters/{id}/tags, cassandra
    struct.error on /entities/{id}. Current-server invariant, not a baseline
    comparison: deployed prod has exactly this defect.
    """

    DEAD_ZONE_ID = 2280857679

    @pytest.mark.regression
    def test_out_of_range_cluster_tags_is_empty(self):
        url = urljoin(
            CURRENT_SERVER + "/", f"eth/clusters/{self.DEAD_ZONE_ID}/tags?pagesize=1"
        )
        response = requests.get(url, headers=headers_for(CURRENT_SERVER, True))
        assert response.status_code == 200
        assert response.json() == {"address_tags": []}

    @pytest.mark.regression
    def test_out_of_range_entity_is_404(self):
        url = urljoin(CURRENT_SERVER + "/", f"eth/clusters/{self.DEAD_ZONE_ID}")
        response = requests.get(url, headers=headers_for(CURRENT_SERVER, True))
        assert response.status_code == 404


class TestPreGenesisDateFilter:
    """Date filters below the first stored block must not 500.

    get_block_by_date's binary search assumes every height in
    [0, no_blocks - 1] has a row in the raw block table, but TRX ingest
    starts at block 1. A max_date below block 1's timestamp (prod URL from
    an alert, likely a client-side ms-vs-s epoch bug producing 1975) made
    the search probe the missing block 0 and crash on 'None < ts'
    (TypeError -> 500). Current-server invariant, not a baseline
    comparison: deployed prod has exactly this defect.
    """

    @pytest.mark.regression
    def test_trx_pre_genesis_max_date_is_not_500(self):
        url = urljoin(
            CURRENT_SERVER + "/",
            "trx/addresses/TRjKw74po8jYDP2Dk3nVS9aAzSKwawavtb/txs"
            "?max_date=1975-08-27T14%3A13%3A07Z&order=asc&token_currency=usdt",
        )
        response = requests.get(url, headers=headers_for(CURRENT_SERVER, True))
        assert response.status_code == 200


class TestBulkGetRates:
    """bulk.json/get_rates must stream valid JSON.

    The service returned internal pydantic Rate models nested in the row dict;
    flatten(format="json") passes dicts through untouched, so the models hit
    json.dumps mid-stream (TypeError: Object of type Rate is not JSON
    serializable) after the 200 header was already sent — clients got a
    truncated, unparseable body. Current-server invariant, not a baseline
    comparison: deployed prod (and thus any recent baseline container) has
    exactly this defect.
    """

    @pytest.mark.regression
    def test_bulk_json_get_rates_streams_valid_json(self):
        url = urljoin(CURRENT_SERVER + "/", "btc/bulk.json/get_rates?num_pages=1")
        response = requests.post(
            url, json={"height": [1]}, headers=headers_for(CURRENT_SERVER, True)
        )
        assert response.status_code == 200
        rows = response.json()  # raises on the truncated broken stream
        assert len(rows) == 1
        (row,) = rows
        assert row["_request_height"] == 1
        assert row["rates"], "no rates returned for btc height 1"
        for rate in row["rates"]:
            assert isinstance(rate["code"], str)
            assert isinstance(rate["value"], float)


# =============================================================================
# Tag summary / inherited cluster tag tests
# =============================================================================


class TestEdgeCaseRegressionTagSummary:
    """Inherited cluster tags must resolve via the FRESH cluster id.

    3Q1CZNKeFGcch3vGzPwWZsRL17N7pjvyky is a Kraken deposit address first
    seen 2026-06-29, after the last full BTC transform. The legacy
    delta-update path assigns every new address its own cluster id (it does
    no co-spend clustering), so legacy-side the address is an unmerged
    singleton with nothing to inherit, while fresh clustering merged it
    into the Kraken cluster (raw id 319038931) via its 81-input sweep
    co-spends. tag_summary used to resolve the inherited cluster tag with
    the LEGACY id and returned an empty summary — fresh-aware frontends
    rendered the address as "possible service" although its cluster is
    Kraken.

    Current-server invariant, not a baseline comparison: deployed prod has
    exactly this defect (no actor for this address). Premises asserted
    alongside: the address has no direct tags (the actor can only arrive
    via cluster inheritance) and the fresh entity itself carries the kraken
    tag. Skipped when the current server exposes no fresh cluster id — on a
    legacy-only instance the singleton resolution is correct until the next
    full transform.
    """

    ADDRESS = "3Q1CZNKeFGcch3vGzPwWZsRL17N7pjvyky"

    @pytest.mark.regression
    def test_tag_summary_inherits_fresh_cluster_actor(self):
        address, _ = get_data_from_endpoint(
            CURRENT_SERVER, f"btc/addresses/{self.ADDRESS}"
        )
        if address.get("fresh_cluster_id") is None:
            pytest.skip("fresh clustering not active on current server")

        direct, _ = get_data_from_endpoint(
            CURRENT_SERVER, f"btc/addresses/{self.ADDRESS}/tags"
        )
        assert not (direct.get("address_tags") or []), (
            "premise broken: address has direct tags now, the case no "
            "longer isolates cluster-tag inheritance"
        )

        entity, _ = get_data_from_endpoint(
            CURRENT_SERVER, f"btc/clusters/{address['fresh_cluster_id']}"
        )
        assert (entity.get("best_address_tag") or {}).get("actor") == "kraken", (
            "premise broken: fresh cluster no longer carries the kraken tag"
        )

        summary, _ = get_data_from_endpoint(
            CURRENT_SERVER,
            f"btc/addresses/{self.ADDRESS}/tag_summary?include_best_cluster_tag=true",
        )
        assert summary.get("best_actor") == "kraken"


class TestEdgeCaseRegressionLinksWrappedCount:
    """/links must not scan the wrong side when a tx count is int32-wrapped.

    trx_transformed stores the TRON USDT contract's no_incoming_txs as
    -580,448,962 (a 32-bit count past 2**31 written by an older Spark jar).
    list_links picks the side to scan by comparing that raw column against the
    counterparty's no_outgoing_txs, so every counterparty looked larger than
    USDT and the scan walked USDT's ~3.7e9-row history instead of the other
    side's few thousand rows — a guaranteed endpoint timeout.

    Not a baseline comparison: deployed prod has the same inverted comparison
    and times out on this call, so there is nothing correct to compare against.
    The premise (USDT's count is still wrapped, the edge still exists) is
    asserted from the current server, so the case stops silently passing if
    either changes.
    """

    ADDRESS = "TSMnejGCoV8dX4GfCPcLS77g99SLZG8Kne"
    USDT = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"

    @pytest.mark.regression
    def test_links_to_usdt_contract_completes(self):
        usdt, _ = get_data_from_endpoint(CURRENT_SERVER, f"trx/addresses/{self.USDT}")
        assert usdt["no_incoming_txs"] >= 2**31 - 1, (
            "premise broken: USDT's incoming count is no longer saturated, so "
            "this case no longer exercises the wrapped-count path"
        )

        address, _ = get_data_from_endpoint(
            CURRENT_SERVER, f"trx/addresses/{self.ADDRESS}"
        )
        assert address["no_outgoing_txs"] < usdt["no_incoming_txs"], (
            "premise broken: the address side is no longer the smaller one"
        )

        # The assertion is that this returns at all: pre-fix it ran until the
        # address_links_request_timeout and surfaced as a 500.
        links, elapsed = get_data_from_endpoint(
            CURRENT_SERVER,
            f"trx/addresses/{self.ADDRESS}/links?neighbor={self.USDT}"
            "&order=asc&pagesize=25",
        )
        assert isinstance(links.get("links"), list)
        assert elapsed < 30, f"links took {elapsed:.1f}s, the timeout is 30s"


class TestBulkRelationsOnlyNeighborsObfuscation:
    """bulk.json/list_cluster_neighbors must survive `relations_only=true`.

    With `relations_only=true` a neighbor's `entity` is the bare cluster id
    rather than an expanded cluster object. The tag-obfuscation response hook
    assumed the expanded shape and raised `AttributeError: 'int' object has no
    attribute 'best_address_tag'` after the 200 header had been sent, so
    clients got a truncated, unparseable body (prod:
    btc/bulk.json/list_cluster_neighbors?num_pages=1).

    Sent anonymously so the obfuscation path actually runs: the harness injects
    `X-Consumer-Groups: tags-private` on authenticated local requests, which
    skips obfuscation and would make this pass without exercising the bug.
    Current-server invariant, not a baseline comparison — deployed prod has
    exactly this defect. The paired expanded-neighbor call asserts the fix did
    not simply switch obfuscation off for this endpoint.
    """

    CLUSTER = 2647118

    def _bulk_neighbors(self, body: Dict[str, Any]) -> Any:
        url = urljoin(
            CURRENT_SERVER + "/",
            "btc/bulk.json/list_cluster_neighbors?num_pages=1",
        )
        response = requests.post(
            url, json=body, headers=headers_for(CURRENT_SERVER, False)
        )
        assert response.status_code == 200
        return response.json()  # raises on the truncated broken stream

    @pytest.mark.regression
    @pytest.mark.skipif(
        "iknaio.com" in CURRENT_SERVER,
        reason="hosted gateways 401 anonymous requests before the obfuscation "
        "middleware runs — only testable against a bare (local) server",
    )
    def test_bulk_relations_only_neighbors_stream_completely(self):
        rows = self._bulk_neighbors(
            {
                "cluster": [self.CLUSTER],
                "direction": "out",
                "relations_only": True,
            }
        )
        assert rows, "no neighbors returned for the cluster"
        for row in rows:
            assert "_error" not in row, row["_error"]
            # relations_only keeps the neighbor as a bare id under both the
            # deprecated `entity` and the preferred `cluster` key
            assert isinstance(row["entity"], int)
            assert row["cluster"] == row["entity"]

    @pytest.mark.regression
    @pytest.mark.skipif(
        "iknaio.com" in CURRENT_SERVER,
        reason="hosted gateways 401 anonymous requests before the obfuscation "
        "middleware runs — only testable against a bare (local) server",
    )
    def test_bulk_expanded_neighbors_are_still_obfuscated(self):
        rows = self._bulk_neighbors({"cluster": [self.CLUSTER], "direction": "out"})
        assert rows, "no neighbors returned for the cluster"
        private = [
            row
            for row in rows
            if row.get("entity_best_address_tag_tagpack_is_public") is False
        ]
        if not private:
            pytest.skip("no private-tagged neighbor in this page to check")
        for row in private:
            assert row["entity_best_address_tag_label"] == "", (
                "private neighbor tag label leaked to an anonymous caller"
            )
