package org.apache.spark.sql

import org.apache.spark.sql.streaming.{StatefulProcessor, TimeMode, OutputMode}

/**
 * Bridge object in the org.apache.spark.sql package so that
 * transformWithState (which is private[sql] in KeyValueGroupedDataset in Spark 4.0.0)
 * can be called from user code outside the spark packages.
 *
 * NOTE: transformWithState is declared private[sql] in the abstract
 * KeyValueGroupedDataset class in the Spark 4.0.0 release. This bridge lives
 * in the org.apache.spark.sql package so it has the necessary access.
 * See: https://github.com/apache/spark/blob/v4.0.0/sql/core/src/main/scala/org/apache/spark/sql/KeyValueGroupedDataset.scala
 */
object TransformWithStateBridge {
  def apply[K, V, U](
      grouped: KeyValueGroupedDataset[K, V],
      processor: StatefulProcessor[K, V, U],
      timeMode: TimeMode,
      outputMode: OutputMode,
      encoder: Encoder[U]
  ): Dataset[U] = {
    implicit val enc: Encoder[U] = encoder
    grouped.transformWithState(processor, timeMode, outputMode)
  }
}
