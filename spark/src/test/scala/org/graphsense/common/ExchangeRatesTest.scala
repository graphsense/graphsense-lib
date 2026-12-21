package org.graphsense.common

import org.graphsense.{TestBase, TransformHelpers}
import org.graphsense.models.ExchangeRatesRaw

class ExchangeRatesTest extends TestBase {
  import spark.implicits._

  // 2018-06-27 12:59:59, 13:00:00, 13:59:59, 23:30:00, 2018-06-28 03:00:00 UTC
  private val blocks = Seq(
    (1, 1530104399),
    (2, 1530104400),
    (3, 1530107999),
    (4, 1530142200),
    (5, 1530154800)
  ).toDF("blockId", "timestamp")

  private def compute(rates: (String, Float)*): Seq[(Int, Seq[Float])] =
    TransformHelpers
      .computeExchangeRates(
        blocks,
        rates
          .map { case (date, eur) =>
            ExchangeRatesRaw(date, Some(Map("EUR" -> eur)))
          }
          .toDS(),
        1
      )
      .collect()
      .map(r => (r.blockId, r.fiatValues))
      .toSeq

  test("hourly rate wins, daily rate is the fallback") {
    assert(
      compute(
        "2018-06-27" -> 1f,
        "2018-06-27 13:00" -> 2f,
        "2018-06-28" -> 3f
      ) ==
        Seq(
          (1, Seq(1f)),
          (2, Seq(2f)),
          (3, Seq(2f)),
          (4, Seq(1f)),
          (5, Seq(3f))
        )
    )
  }

  test("latest rate within the hour, before the first one the daily rate") {
    assert(
      compute(
        "2018-06-27" -> 1f,
        "2018-06-27 12:40" -> 2f,
        "2018-06-27 13:40" -> 4f,
        "2018-06-27 13:20" -> 3f
      ) == Seq(
        (1, Seq(2f)),
        (2, Seq(1f)),
        (3, Seq(4f)),
        (4, Seq(1f))
      )
    )
  }

  test("a daily rate covers its whole day, later blocks are removed") {
    assert(
      compute("2018-06-27" -> 1f) ==
        Seq((1, Seq(1f)), (2, Seq(1f)), (3, Seq(1f)), (4, Seq(1f)))
    )
  }

  test("hourly rates ending within a day remove the blocks after them") {
    assert(
      compute("2018-06-27 12:00" -> 1f, "2018-06-27 13:00" -> 2f) ==
        Seq((1, Seq(1f)), (2, Seq(2f)), (3, Seq(2f)))
    )
  }

  test("a gap between rates is filled with zeros") {
    assert(
      compute("2018-06-27 12:00" -> 1f, "2018-06-28 03:00" -> 3f) ==
        Seq(
          (1, Seq(1f)),
          (2, Seq(0f)),
          (3, Seq(0f)),
          (4, Seq(0f)),
          (5, Seq(3f))
        )
    )
  }

  test("the session time zone does not matter") {
    val key = "spark.sql.session.timeZone"
    val before = spark.conf.get(key)
    spark.conf.set(key, "Europe/Vienna")
    try
      assert(
        compute("2018-06-27" -> 1f, "2018-06-27 13:00" -> 2f).map(_._2.head) ==
          Seq(1f, 2f, 2f, 1f)
      )
    finally spark.conf.set(key, before)
  }

  test("an unknown date format is an error") {
    Seq("2018-06-27 13", "2018-06-27 13:07", "2018-06-27 13:00:00").foreach {
      date =>
        val e = intercept[Exception](compute(date -> 1f))
        assert(e.getMessage.contains(s"'$date'"))
    }
  }
}
