package org.apache.spark.sql

import org.apache.spark.sql.streaming.{StatefulProcessor, TimeMode, OutputMode}

/**
 * Bridge object in the org.apache.spark.sql package so that
 * transformWithState (which is private[sql] in the abstract KeyValueGroupedDataset)
 * can be called from user code.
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
