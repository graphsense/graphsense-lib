package org.graphsense.account

import org.graphsense.account.contract.tokens.Erc20Decoder
import org.graphsense.account.Implicits._
import org.graphsense.account.models.{Log, TokenTransfer}
import org.graphsense.TestBase

class DecodingTokenTest extends TestBase {

  test("test convertions") {
    val original = "0xdAC17F958D2ee523a2206206994597C13D831ec7".toLowerCase()
    val b = hexStrToBytes(original)
    assert(bytesToHexStr(b) == original)
  }

  test("test convertions 2") {
    val original =
      "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        .toLowerCase()
    assert(bytesToHexStr(hexStrToBytes(original)) == original)
  }

  test("Default Transfer") {
    assert(TokenTransfer.default().isDefault)
  }

  test("decode log") {
    val l = Log(
      15000,
      15000000,
      "0x9a71a95be3fe957457b11817587e5af4c7e24836d5b383c430ff25b9286a457f",
      "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
      "0x0000000000000000000000000000000000000000000000005ea0a1fe55143c0d",
      Seq(
        "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
        "0x00000000000000000000000006729eb2424da47898f935267bd4a62940de5105",
        "0x000000000000000000000000beefbabeea323f07c59926295205d3b7a17e8638"
      ),
      "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
      "0xbeb3d09a644dc0772719f498172af05ed8cd337aaf83c2b5aee43be34fcb9dfb",
      0,
      2
    )

    val e = TokenTransfer(
      15000000,
      2,
      0,
      "0xbeb3d09a644dc0772719f498172af05ed8cd337aaf83c2b5aee43be34fcb9dfb",
      "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
      "0x06729eb2424da47898f935267bd4a62940de5105",
      "0xbeefbabeea323f07c59926295205d3b7a17e8638",
      "5ea0a1fe55143c0d"
    )

    val t = Erc20Decoder.decodeTransfer(l)

    assert(t.get === e)
    assert(t.get.isDefault == false)

  }

  // WETH9 emits no Transfer on deposit() (wrap) or withdraw() (unwrap), only
  // Deposit(dst, wad) / Withdrawal(src, wad). Without decoding them, a
  // Transfer in of X followed by withdraw(X) leaves a WETH balance of X
  // instead of 0. Values from tx 0x6b1d853e...8ec0b, block 26451072.
  private val weth9 = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
  private val holder = "0xe1b8484cdbf0471887c37793516af657caeaa465"
  private val wethTx =
    "0x6b1d853e3a60e55fc4f16d12868afdb1a3479c42a1e57ca4e01dbf8f90f8ec0b"
  private val wad =
    "0x000000000000000000000000000000000000000000000000000f6c57b9db2363"

  private def wethLog(topic0: String, address: String = weth9) = Log(
    26451,
    26451072,
    "0x9a71a95be3fe957457b11817587e5af4c7e24836d5b383c430ff25b9286a457f",
    address,
    wad,
    Seq(
      topic0,
      "0x000000000000000000000000e1b8484cdbf0471887c37793516af657caeaa465"
    ),
    topic0,
    wethTx,
    1535,
    40
  )

  private val nullAddress = "0x0000000000000000000000000000000000000000"

  test("WETH9 Withdrawal decodes as burn to the null address") {
    val t = Erc20Decoder.decodeTransfer(
      wethLog(
        "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65"
      )
    )
    assert(
      t.get === TokenTransfer(
        26451072,
        40,
        1535,
        wethTx,
        weth9,
        holder,
        nullAddress,
        "f6c57b9db2363"
      )
    )
  }

  test("WETH9 Deposit decodes as mint from the null address") {
    val t = Erc20Decoder.decodeTransfer(
      wethLog(
        "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c"
      )
    )
    assert(
      t.get === TokenTransfer(
        26451072,
        40,
        1535,
        wethTx,
        weth9,
        nullAddress,
        holder,
        "f6c57b9db2363"
      )
    )
  }

  test("Deposit/Withdrawal topics on another token are not decoded") {
    for (
      topic0 <- Seq(
        "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c",
        "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65"
      )
    ) {
      val t = Erc20Decoder.decodeTransfer(
        wethLog(topic0, "0xdac17f958d2ee523a2206206994597c13d831ec7")
      )
      assert(t.isFailure)
    }
  }

  // WTRX on Tron (TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR) is a WETH9 clone: same
  // Deposit/Withdrawal topics, no mint/burn Transfer on wrap/unwrap. Values
  // from Tron txs c2df0171...9e8bab (unwrap) and 38c36834...1292aa (wrap);
  // block id and log indices are not the on-chain ones.
  private val wtrx = "0x891cdb91d149f23b1a45d9c5ca78a88d0cb44c18"
  private val unwrapTx =
    "0xc2df0171cffe832f1257b1edd9faaaa2dce5e653665e28f0516aace04c9e8bab"
  private val wrapTx =
    "0x38c36834987f9e7f0a0e0a1d6e5a1e0f67388ca4e06a9ade1a9070d2c11292aa"
  private val unwrapper = "0x18ff186cb1973d4b29700f2aac6b1eec9e55ffbd"
  private val wrapper = "0x610cac41f4f41803ddb005686e7327996a1dc839"

  private def wtrxLog(txHash: String, topics: Seq[String], sad: String) = Log(
    70000,
    70000000,
    "0x0000000000000000000000000000000000000000000000000000000000000001",
    wtrx,
    "0x" + "0" * (64 - sad.length) + sad,
    topics.map(x => x: Array[Byte]),
    topics.head,
    txHash,
    4,
    1
  )

  private def topicOf(address: String) = "0x" + "0" * 24 + address.drop(2)

  test("WTRX Withdrawal decodes as burn to the null address") {
    val t = Erc20Decoder.decodeTransfer(
      wtrxLog(
        unwrapTx,
        Seq(
          "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65",
          topicOf(unwrapper)
        ),
        "2aee2d4268" // 184384569960
      )
    )
    assert(
      t.get === TokenTransfer(
        70000000,
        1,
        4,
        unwrapTx,
        wtrx,
        unwrapper,
        nullAddress,
        "2aee2d4268"
      )
    )
  }

  test("WTRX Deposit decodes like a TRC-20 mint Transfer from 0x0") {
    val deposit = Erc20Decoder.decodeTransfer(
      wtrxLog(
        wrapTx,
        Seq(
          "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c",
          topicOf(wrapper)
        ),
        "55d4a80" // 90000000
      )
    )
    val mint = Erc20Decoder.decodeTransfer(
      wtrxLog(
        wrapTx,
        Seq(
          "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
          topicOf(nullAddress),
          topicOf(wrapper)
        ),
        "55d4a80"
      )
    )
    assert(
      deposit.get === TokenTransfer(
        70000000,
        1,
        4,
        wrapTx,
        wtrx,
        nullAddress,
        wrapper,
        "55d4a80"
      )
    )
    assert(deposit.get === mint.get)
  }
}
