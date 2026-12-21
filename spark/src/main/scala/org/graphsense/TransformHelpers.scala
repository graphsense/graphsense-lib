package org.graphsense

import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoder}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{
  array,
  coalesce,
  col,
  collect_list,
  concat,
  date_add,
  filter,
  floor,
  hex,
  least,
  lit,
  lpad,
  map_keys,
  map_values,
  max,
  row_number,
  sort_array,
  struct,
  substring,
  sum,
  try_element_at,
  typedLit,
  when
}
import org.apache.spark.sql.types.{DataType, FloatType, IntegerType, LongType}
import org.graphsense.models.{ExchangeRates, ExchangeRatesRaw}
import org.apache.spark.sql.AnalysisException
import org.graphsense.Util._
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object TransformHelpers {

  /** Narrow a count to the schema's 32-bit column, saturating instead of
    * wrapping.
    *
    * Used for the degree and relation counts, which are bounded by the address
    * universe rather than by time. A plain `.cast(IntegerType)` TRUNCATES two's
    * complement in Spark's default (non-ANSI) mode, so anything past 2^31 lands
    * in the table NEGATIVE. Transaction counts (the time-grown ones) live in
    * 64-bit columns and go through :func:`saturateToLong` instead.
    */
  def saturateToInt(count: Column): Column =
    least(count, lit(Int.MaxValue.toLong)).cast(IntegerType)

  /** Cast a count to the schema's 64-bit column, preserving the true value.
    *
    * The account schema stores tx counts (`no_incoming_txs`/`no_outgoing_txs`
    * and their `_zero_value` variants) as Cassandra `bigint`. A count is a
    * Long; a plain cast to `IntegerType` would truncate past 2^31 and store a
    * negative (the historical wrap). Degrees and relation counts stay bounded
    * by the address universe and keep the 32-bit `saturateToInt`; only these
    * time-grown tx counts reach 64 bits.
    */
  def saturateToLong(count: Column): Column =
    least(count, lit(Long.MaxValue)).cast(LongType)

  /* --- write-completion markers -------------------------------------------
   *
   * The job's "should I write this table" guards ask whether the TARGET table
   * is empty, which cannot distinguish "fully written" from "half written and
   * the run died": a retry silently skips a partial table and leaves the
   * keyspace corrupt (this cost the 2026-07 TRX full transform several runs).
   * A marker file per table, written only after `store()` returned, records
   * completion explicitly. Markers live in the gs-cache directory next to the
   * cached datasets — the cache is already the per-target-keyspace retry
   * state (see the pinned block range and job config), and deleting it resets
   * everything together. Without a cache directory there is nowhere to keep
   * them and the guards fall back to the emptiness check.
   */

  private def writeMarkerDir(basePath: String): Path =
    new Path(basePath, "_written")

  private def writeMarker(basePath: String, table: String): Path =
    new Path(writeMarkerDir(basePath), table)

  private def exists(spark: SparkSession, path: Path): Boolean =
    path.getFileSystem(spark.sparkContext.hadoopConfiguration).exists(path)

  /** Whether this cache already tracks write completion. Captured ONCE before a
    * run writes anything: if markers were not in use yet, tables already
    * holding data predate them and are adopted as complete (that is the
    * pre-marker behaviour); if they were, a table without a marker is a partial
    * write and must be redone.
    */
  def writeMarkersInitialized(
      basePath: Option[String],
      spark: SparkSession
  ): Boolean =
    basePath.exists(base => exists(spark, writeMarkerDir(base)))

  def initWriteMarkers(basePath: Option[String], spark: SparkSession): Unit =
    basePath.foreach { base =>
      val dir = writeMarkerDir(base)
      dir.getFileSystem(spark.sparkContext.hadoopConfiguration).mkdirs(dir)
    }

  def isWriteComplete(
      basePath: Option[String],
      spark: SparkSession,
      table: String
  ): Boolean =
    basePath.exists(base => exists(spark, writeMarker(base, table)))

  def markWriteComplete(
      basePath: Option[String],
      spark: SparkSession,
      table: String
  ): Unit =
    basePath.foreach { base =>
      val marker = writeMarker(base, table)
      val fs = marker.getFileSystem(spark.sparkContext.hadoopConfiguration)
      fs.create(marker, true).close()
    }

  def toDSEager[
      R: Encoder
  ](ds: => DataFrame): Dataset[R] = {
    // https://stackoverflow.com/questions/70049444/spark-dataframe-as-function-does-not-drop-columns-not-present-in-matched-case
    // ds.as[R].map(identity)
    ds.as[R]
  }

  def namedCache[T](
      name: String,
      storageLevel: StorageLevel = StorageLevel.MEMORY_AND_DISK
  )(df: Dataset[T]): Dataset[T] = {
    df.sparkSession.sharedState.cacheManager
      .cacheQuery(df, Some(name), storageLevel)
    df
  }

  def computeCached[
      R: Encoder
  ](base_path: Option[String], spark: SparkSession, overwrite: Boolean = true)(
      dataset_name: String
  )(block: => Dataset[R]): Dataset[R] = {
    base_path match {
      case Some(path) => {
        val path_complete = path + "/" + dataset_name
        try {
          val df_loaded =
            time(f"Try Reading cached dataset ${path_complete} from parquet") {
              spark.read.parquet(path_complete)
            }
          return df_loaded.as[R]
        } catch {
          case e: AnalysisException => {
            println(
              f"Warn - Could not load cached dataset ${path_complete}: " + e
            )
            val df =
              namedCache(dataset_name)(time(f"Computing ${path_complete}") {
                block
              })

            val writeMode = overwrite match {
              case true  => "overwrite"
              case false => "error"
            }

            time(f"Writing cache dataset at ${path_complete} as parquet") {
              df.write.mode(writeMode).parquet(path_complete)
            }

            return df
          }
        }
      }
      case None => {
        val df = namedCache(dataset_name)(
          time(f"Computing ${dataset_name} (gs-cache-dir not set)") {
            block
          }
        )
        df
      }
    }
  }

  def filterBlockRange[T](
      start: Option[Int],
      end: Option[Int],
      blockIdCol: String = "blockId"
  )(ds: Dataset[T]): Dataset[T] = {
    (start.getOrElse(0), end) match {
      case (minBlock, Some(maxBlock)) =>
        ds.filter(
          col(blockIdCol) >= minBlock && col(blockIdCol) <= maxBlock
        )
      case (minBlock, None) =>
        ds.filter(
          col(blockIdCol) >= minBlock
        )
    }

  }

  def getFiatCurrencies(
      exchangeRatesRaw: Dataset[ExchangeRatesRaw]
  ): Seq[String] = {
    val currencies =
      exchangeRatesRaw.select(map_keys(col("fiatValues"))).distinct
    if (currencies.count() > 1L)
      throw new Exception("Non-unique map keys in raw exchange rates table")
    else if (currencies.count() == 0L)
      throw new Exception(
        "No fiat currencies found. Exchange rates table might be empty."
      )
    currencies.rdd.map(r => r(0).asInstanceOf[Seq[String]]).collect()(0)
  }

  /** UTC day (`yyyy-MM-dd`) of a unix timestamp in seconds. Plain arithmetic,
    * so the result does not depend on `spark.sql.session.timeZone`.
    */
  def utcDay(timestamp: Column): Column =
    date_add(
      lit("1970-01-01").cast("date"),
      floor(timestamp / 86400).cast(IntegerType)
    ).cast("string")

  /** UTC hour (`yyyy-MM-dd HH`) of a unix timestamp in seconds. */
  def utcHour(timestamp: Column): Column =
    concat(
      utcDay(timestamp),
      lit(" "),
      lpad(floor((timestamp % 86400) / 3600).cast("string"), 2, "0")
    )

  /** Map the raw exchange rates to blocks.
    *
    * The `date` of a raw rate is a UTC day (`yyyy-MM-dd`) or a UTC time on a
    * 5-minute grid (`yyyy-MM-dd HH:mm`). A block gets the latest rate at or
    * before its timestamp within its hour, else the rate of its day, else
    * zeros. Blocks after the last hour with a rate are removed.
    *
    * The delta updater (`get_exchange_rates_for_block_batch` in
    * `db/analytics.py`) has to look up rates the same way.
    *
    * @param blocks
    *   needs the columns `blockId` and `timestamp`
    */
  def computeExchangeRates(
      blocks: Dataset[_],
      exchangeRates: Dataset[ExchangeRatesRaw],
      noFiatCurrencies: Int
  ): Dataset[ExchangeRates] = {
    import blocks.sparkSession.implicits._

    val isDay = col("date").rlike("^\\d{4}-\\d{2}-\\d{2}$")
    val isTime = col("date").rlike(
      "^\\d{4}-\\d{2}-\\d{2} ([01]\\d|2[0-3]):[0-5][05]$"
    )

    // Such a row would match no block and silently leave its rates at zero.
    exchangeRates.filter(!(isDay || isTime)).head(1).foreach { r =>
      throw new Exception(
        s"Invalid date '${r.date}' in raw exchange rates table, expected " +
          "'yyyy-MM-dd' or 'yyyy-MM-dd HH:mm' (UTC, minutes in steps of 5)"
      )
    }

    val dailyRates = exchangeRates
      .filter(isDay)
      .select(col("date").as("day"), map_values(col("fiatValues")).as("daily"))

    // all rates of an hour in one row, ordered by minute
    val timedRates = exchangeRates
      .filter(isTime && col("fiatValues").isNotNull)
      .groupBy(substring(col("date"), 1, 13).as("hour"))
      .agg(
        sort_array(
          collect_list(
            struct(
              substring(col("date"), 15, 2).cast(IntegerType).as("minute"),
              map_values(col("fiatValues")).as("values")
            )
          )
        ).as("timed")
      )

    // a daily rate covers its day up to the last hour
    val lastHour = exchangeRates
      .select(
        max(
          when(isDay, concat(col("date"), lit(" 23")))
            .otherwise(substring(col("date"), 1, 13))
        )
      )
      .first
      .getString(0)

    val blocksDate = blocks.select(
      col("blockId"),
      utcDay(col("timestamp")).as("day"),
      utcHour(col("timestamp")).as("hour"),
      floor((col("timestamp") % 3600) / 60).as("blockMinute")
    )

    val noBlocksRemove = blocksDate.filter(col("hour") > lastHour).count()
    if (noBlocksRemove > 0) {
      println(
        s"WARNING: exchange rates (${lastHour}h UTC) not available for all blocks, removing ${noBlocksRemove} blocks"
      )
    }

    blocksDate
      // remove blocks with missing exchange rate values at the end
      .filter(col("hour") <= lastHour)
      .join(timedRates, Seq("hour"), "left")
      .join(dailyRates, Seq("day"), "left")
      .select(
        col("blockId"),
        // fill remaining missing values with zeros
        coalesce(
          try_element_at(
            filter(col("timed"), _.getField("minute") <= col("blockMinute")),
            lit(-1)
          ).getField("values"),
          col("daily"),
          typedLit(Array.fill[Float](noFiatCurrencies)(0))
        ).as("fiatValues")
      )
      .sort("blockId")
      .as[ExchangeRates]
  }

  def getZeroCurrencyValue(
      length: Int,
      castValueTo: DataType = IntegerType
  ) = {
    struct(
      lit(0).cast(castValueTo).as("value"),
      typedLit(Array.fill[Float](length)(0))
        .as("fiatValues")
    )
  }

  def zeroCurrencyValueIfNull(
      columnName: String,
      length: Int,
      castValueTo: DataType = IntegerType
  )(
      df: DataFrame
  ): DataFrame = {
    df.withColumn(
      columnName,
      coalesce(
        col(columnName),
        struct(
          lit(0).cast(castValueTo).as("value"),
          typedLit(Array.fill[Float](length)(0))
            .as("fiatValues")
        )
      )
    )
  }

  def zeroCurrencyValueIfNullSafe(
      columnName: String,
      length: Int,
      castValueTo: DataType = IntegerType
  )(
      df: DataFrame
  ): DataFrame = {
    val zero = getZeroCurrencyValue(length, castValueTo)
    df.withColumn(
      columnName,
      when(
        col(f"${columnName}.value").isNull || col(
          f"${columnName}.fiatValues"
        ).isNull,
        zero
      )
        .otherwise(
          coalesce(
            col(columnName),
            zero
          )
        )
    )
  }

  def aggregateValues(
      valueColumn: String,
      fiatValueColumn: String,
      length: Int,
      groupColumns: String*
  )(df: DataFrame): DataFrame = {
    df.groupBy(groupColumns.head, groupColumns.tail: _*)
      .agg(
        createAggCurrencyStruct(valueColumn, fiatValueColumn, length)
      )
  }

  def createAggCurrencyStruct(
      valueColumn: String,
      fiatValueColumn: String,
      length: Int
  ): Column = {
    struct(
      sum(col(valueColumn)).as(valueColumn),
      array(
        (0 until length)
          .map(i => sum(col(fiatValueColumn).getItem(i)).cast(FloatType)): _*
      ).as(fiatValueColumn)
    ).as(valueColumn)
  }

  def createAggCurrencyStructPerCurrency(
      valueColumn: String,
      fiatValueColumn: String,
      length: Int
  ): Column = {
    struct(
      col("currency"),
      createAggCurrencyStruct(valueColumn, fiatValueColumn, length)
    )
  }

  def withIdGroup[T](
      idColumn: String,
      idGroupColumn: String,
      size: Int
  )(ds: Dataset[T]): DataFrame = {
    ds.withColumn(idGroupColumn, floor(col(idColumn) / size).cast("int"))
  }

  def withSortedIdGroup[T: Encoder](
      idColumn: String,
      idGroupColumn: String,
      size: Int
  )(df: DataFrame): Dataset[T] = {
    df.transform(withIdGroup(idColumn, idGroupColumn, size))
      .as[T]
      .sort(idGroupColumn)
  }

  def withPrefix[T](
      hashColumn: String,
      hashPrefixColumn: String,
      length: Int = 4
  )(ds: Dataset[T]): DataFrame = {
    ds.withColumn(hashPrefixColumn, substring(hex(col(hashColumn)), 0, length))
  }

  def withSortedPrefix[T: Encoder](
      hashColumn: String,
      prefixColumn: String,
      length: Int = 4
  )(df: DataFrame): Dataset[T] = {
    df.transform(withPrefix(hashColumn, prefixColumn, length))
      .as[T]
      .sort(prefixColumn)
  }

  def withTxReference[T](ds: Dataset[T]): DataFrame = {
    ds.withColumn(
      "txReference",
      struct(
        col("traceIndex"),
        col("logIndex")
      )
    )
  }

  def withSecondaryIdGroup[T](
      idColumn: String,
      secondaryIdColumn: String,
      windowOrderColumn: String,
      skewedPartitionFactor: Float = 2.5f
  )(ds: Dataset[T]): DataFrame = {
    val partitionSize =
      ds.select(col(idColumn)).groupBy(idColumn).count().persist()
    val noPartitions = partitionSize.count()
    val approxMedian = partitionSize
      .sort(col("count").asc)
      .select(col("count"))
      .rdd
      .zipWithIndex
      .filter(_._2 == noPartitions / 2)
      .map(_._1)
      .first()
      .getLong(0)
    val window = Window.partitionBy(idColumn).orderBy(windowOrderColumn)
    ds.withColumn(
      secondaryIdColumn,
      floor(
        row_number().over(window) / (approxMedian * skewedPartitionFactor)
      ).cast(IntegerType)
    )
  }

  def withSecondaryIdGroupApprox[T](
      idColumn: String,
      secondaryIdColumn: String,
      windowOrderColumn: String,
      skewedPartitionFactor: Float = 2.5f
  )(ds: Dataset[T]): DataFrame = {
    val approxMedian =
      ds.select(col(idColumn))
        .groupBy(idColumn)
        .count()
        .stat
        .approxQuantile("count", Array(0.5), 0.1)(0)
    val window = Window.partitionBy(idColumn).orderBy(windowOrderColumn)
    ds.withColumn(
      secondaryIdColumn,
      floor(
        row_number().over(window) / (approxMedian * skewedPartitionFactor)
      ).cast(IntegerType)
    )
  }

  def withSecondaryIdGroupSimpleAddress[T](
      windowOrderColumn: String,
      secondaryIdColumn: String,
      buckets: Int
  )(ds: Dataset[T]): DataFrame = {
    ds.withColumn(
      secondaryIdColumn,
      floor(
        col(windowOrderColumn) % buckets
      ).cast(IntegerType)
    )
  }

  def withSecondaryIdGroupSimpleAddressTransaction[T](
      secondaryIdColumn: String,
      bucket_size: Int
  )(ds: Dataset[T]): DataFrame = {
    ds.withColumn(
      secondaryIdColumn,
      floor(
        col("blockId") / bucket_size
      ).cast(IntegerType)
    )
  }

  def computeSecondaryPartitionIdLookup[T: Encoder](
      df: DataFrame,
      primaryPartitionColumn: String,
      secondaryPartitionColumn: String
  ): Dataset[T] = {
    df.groupBy(primaryPartitionColumn)
      .agg(max(secondaryPartitionColumn).as("maxSecondaryId"))
      // to save storage space, store only records with multiple secondary IDs
      .filter(col("maxSecondaryId") > 0)
      .sort(primaryPartitionColumn)
      .as[T]
  }

}
