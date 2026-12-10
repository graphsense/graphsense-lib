package org.graphsense.account.contract.tokens

import java.math.BigInteger
import org.graphsense.account.Implicits._
import org.graphsense.account.models.{Log, TokenTransfer}
import org.web3j.abi.{EventEncoder, FunctionReturnDecoder, TypeReference}
import org.web3j.abi.datatypes.Event
import scala.collection.JavaConverters._
import scala.util.{Failure, Success, Try}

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
  val nullAddress = "0x0000000000000000000000000000000000000000"

  private def addressAndValueEvent(name: String): Event = new Event(
    name,
    List(
      TypeReference.makeTypeReference("address", true, false),
      TypeReference.makeTypeReference("uint256", false, false)
    ).asInstanceOf[List[TypeReference[_]]].asJava
  )

  val weth9DepositEvent: Event = addressAndValueEvent("Deposit")
  val weth9WithdrawalEvent: Event = addressAndValueEvent("Withdrawal")
  val weth9DepositEventSelector = EventEncoder.encode(weth9DepositEvent)
  val weth9WithdrawalEventSelector = EventEncoder.encode(weth9WithdrawalEvent)

  // topic0 values getTokenTransfers reads; decodeTransfer keeps the
  // Deposit/Withdrawal ones only for wrappedNativeAddresses.
  val tokenTopicHashes: Seq[Array[Byte]] = Seq(
    transferTopicHash,
    hexStrToBytes(weth9DepositEventSelector),
    hexStrToBytes(weth9WithdrawalEventSelector)
  )

  def decodeTransfer(log: Log): Try[TokenTransfer] = {
    val topic0Str = bytesToHexStr(log.topic0)
    try {
      topic0Str match {
        case `tokenTransferEventSelector` => {
          val iparam = tokenTransferEvent.getIndexedParameters()
          val dparam = tokenTransferEvent.getNonIndexedParameters()
          val sender = FunctionReturnDecoder
            .decodeIndexedValue(
              bytesToHexStrCan(log.topics(1)),
              iparam.get(0)
            )
            .getValue()
            .asInstanceOf[String]
          val recipient = FunctionReturnDecoder
            .decodeIndexedValue(
              bytesToHexStrCan(log.topics(2)),
              iparam.get(1)
            )
            .getValue()
            .asInstanceOf[String]
          val value = BigInt(
            FunctionReturnDecoder
              .decode(bytesToHexStrCan(log.data), dparam)
              .get(0)
              .getValue()
              .asInstanceOf[BigInteger]
          )
          Success(
            TokenTransfer(
              log.blockId,
              log.transactionIndex,
              log.logIndex,
              log.txHash,
              log.address,
              sender,
              recipient,
              value
            )
          )
        }
        case `weth9DepositEventSelector` | `weth9WithdrawalEventSelector`
            if wrappedNativeAddresses.contains(bytesToHexStr(log.address)) => {
          // Deposit and Withdrawal share the (address indexed, uint256) layout.
          val event = weth9DepositEvent
          val party = FunctionReturnDecoder
            .decodeIndexedValue(
              bytesToHexStrCan(log.topics(1)),
              event.getIndexedParameters().get(0)
            )
            .getValue()
            .asInstanceOf[String]
          val value = BigInt(
            FunctionReturnDecoder
              .decode(
                bytesToHexStrCan(log.data),
                event.getNonIndexedParameters()
              )
              .get(0)
              .getValue()
              .asInstanceOf[BigInteger]
          )
          val isDeposit = topic0Str == weth9DepositEventSelector
          Success(
            TokenTransfer(
              log.blockId,
              log.transactionIndex,
              log.logIndex,
              log.txHash,
              log.address,
              if (isDeposit) nullAddress else party,
              if (isDeposit) party else nullAddress,
              value
            )
          )
        }
        case _ => { Failure(new Exception("Wrong topic0, can't decode")) }
      }
    } catch {
      case e: Throwable => Failure(e)
    }
  }
}
