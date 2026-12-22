package org.graphsense.account.contract.tokens

import java.math.BigInteger
import org.graphsense.account.Implicits._
import org.graphsense.account.models.{Log, TokenTransfer}
import org.web3j.abi.{EventEncoder, FunctionReturnDecoder, TypeReference}
import org.web3j.abi.datatypes.Event
import scala.collection.JavaConverters._
import scala.util.Try

object Erc20Decoder {

  val tokenTransferEvent: Event = new Event(
    "Transfer",
    List(
      TypeReference.makeTypeReference("address", true, false),
      TypeReference.makeTypeReference("address", true, false),
      TypeReference.makeTypeReference("uint256", false, false)
    ).asInstanceOf[List[TypeReference[_]]].asJava
  );

  val tokenTransferEventSelector = EventEncoder.encode(tokenTransferEvent)

  val transferTopicHash = hexStrToBytes(
    EventEncoder.encode(tokenTransferEvent)
  )

  // WETH9 on Ethereum and its clone WTRX on Tron wrap and unwrap without a
  // Transfer event: deposit() emits Deposit(address indexed dst, uint wad) and
  // withdraw(uint) emits Withdrawal(address indexed src, uint wad). For these
  // contracts only, they are read as a mint from / burn to the null address.
  // Must match graphsenselib's delta updater (utils/constants.py
  // WRAPPED_NATIVE_ADDRESSES, deltaupdate/update/account/tokens.py).
  val weth9Address = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
  // WTRX, TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR (EVM form, as Tron logs store it)
  val wtrxAddress = "0x891cdb91d149f23b1a45d9c5ca78a88d0cb44c18"
  val wrappedNativeAddresses = Set(weth9Address, wtrxAddress)

  private def addressAndValueSelector(name: String): String =
    EventEncoder.encode(
      new Event(
        name,
        List(
          TypeReference.makeTypeReference("address", true, false),
          TypeReference.makeTypeReference("uint256", false, false)
        ).asInstanceOf[List[TypeReference[_]]].asJava
      )
    )

  val weth9DepositEventSelector = addressAndValueSelector("Deposit")
  val weth9WithdrawalEventSelector = addressAndValueSelector("Withdrawal")

  // topic0 values getTokenTransfers reads; decodeTransfer keeps the
  // Deposit/Withdrawal ones only for wrappedNativeAddresses.
  val tokenTopicHashes: Seq[Array[Byte]] = Seq(
    transferTopicHash,
    hexStrToBytes(weth9DepositEventSelector),
    hexStrToBytes(weth9WithdrawalEventSelector)
  )

  // The null address as an indexed topic: the missing party of a mint or burn.
  private val nullTopic = new Array[Byte](32)

  private def decodeAddress(topic: Array[Byte]): String =
    FunctionReturnDecoder
      .decodeIndexedValue(
        bytesToHexStrCan(topic),
        tokenTransferEvent.getIndexedParameters().get(0)
      )
      .getValue()
      .asInstanceOf[String]

  def decodeTransfer(log: Log): Try[TokenTransfer] = Try {
    val isWrappedNative =
      wrappedNativeAddresses.contains(bytesToHexStr(log.address))
    // Transfer(from, to, value), Deposit(dst, wad), Withdrawal(src, wad): all
    // three end in one uint256, and only the sender/recipient topics differ.
    val (senderTopic, recipientTopic) = bytesToHexStr(log.topic0) match {
      case `tokenTransferEventSelector` => (log.topics(1), log.topics(2))
      case `weth9DepositEventSelector` if isWrappedNative =>
        (nullTopic, log.topics(1))
      case `weth9WithdrawalEventSelector` if isWrappedNative =>
        (log.topics(1), nullTopic)
      case _ => throw new Exception("Wrong topic0, can't decode")
    }
    val value = BigInt(
      FunctionReturnDecoder
        .decode(
          bytesToHexStrCan(log.data),
          tokenTransferEvent.getNonIndexedParameters()
        )
        .get(0)
        .getValue()
        .asInstanceOf[BigInteger]
    )
    TokenTransfer(
      log.blockId,
      log.transactionIndex,
      log.logIndex,
      log.txHash,
      log.address,
      decodeAddress(senderTopic),
      decodeAddress(recipientTopic),
      value
    )
  }
}
