package spark4streamingjoins

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, lit, parse_json, struct, to_json}
import org.apache.spark.sql.streaming.{
  StatefulProcessor,
  StatefulProcessorHandle,
  TimeMode,
  TimerValues
}
import org.apache.spark.sql.types._

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** Column name injected into every tagged stream to identify its type. */
object Constants {
  val StreamTypeCol: String = "_stream_type"
}

// ---------------------------------------------------------------------------
// OutputMode
// ---------------------------------------------------------------------------

/** Controls how joined records are laid out in the output DataFrame.
  *
  *  - [[OutputMode.Struct]]: one output row per key; `max_count=1` specs
  *    become scalar struct columns, `max_count=None` specs become
  *    `array<struct<…>>` columns.
  *  - [[OutputMode.Flat]]: all non-key fields merged into a single row;
  *    Cartesian product applied for `max_count=None` specs.
  *  - [[OutputMode.Variant]]: one output row per key; all specs become
  *    native Spark 4 `VariantType` columns.
  */
sealed trait OutputMode
object OutputMode {
  case object Struct  extends OutputMode
  case object Flat    extends OutputMode
  case object Variant extends OutputMode
}

// ---------------------------------------------------------------------------
// InputSpec
// ---------------------------------------------------------------------------

/** Per-stream-type configuration.
  *
  * @param name        Unique identifier used as the `_stream_type` tag and
  *                    as the nested column name in `STRUCT`/`VARIANT` output.
  * @param minCount    `0` = optional, `1` = required.
  * @param maxCount    `Some(1)` = scalar `ValueState`, `None` = `ListState`.
  * @param subKeyCols  Secondary key columns for deduplication within a
  *                    `maxCount=None` stream. Requires `maxCount=None`.
  * @param orderCols   Column(s) for ordered deduplication. Auto-builds a
  *                    `makeSequenceComparator` when no `comparator` given.
  * @param comparator  `(newRecord, storedRecord) => Boolean` — returns `true`
  *                    when the incoming record should replace the stored one.
  */
case class InputSpec(
    name: String,
    minCount: Int = 0,
    maxCount: Option[Int] = Some(1),
    subKeyCols: Option[Seq[String]] = None,
    orderCols: Option[Seq[String]] = None,
    comparator: Option[(Map[String, Any], Map[String, Any]) => Boolean] = None
) {
  require(minCount == 0 || minCount == 1, s"minCount must be 0 or 1, got $minCount")
  require(
    maxCount.forall(_ >= 1),
    s"maxCount must be None or >= 1, got $maxCount"
  )
  require(
    !(subKeyCols.nonEmpty && maxCount.isDefined),
    "subKeyCols requires maxCount=None"
  )

  /** Effective comparator: either the explicitly supplied one, or one
    * derived from `orderCols`, or `None`.
    */
  val effectiveComparator: Option[(Map[String, Any], Map[String, Any]) => Boolean] =
    comparator orElse orderCols.map(cols => makeSequenceComparator(cols))
}

// ---------------------------------------------------------------------------
// StreamInput
// ---------------------------------------------------------------------------

/** Combines a DataFrame with its [[InputSpec]] configuration.
  *
  * The schema is inferred automatically from the DataFrame (after any
  * `transform` is applied) — you do not need to declare it separately.
  *
  * @param df          The streaming (or batch) DataFrame for this input.
  * @param name        Unique identifier (see [[InputSpec.name]]).
  * @param minCount    `0` = optional, `1` = required.
  * @param maxCount    `Some(1)` = scalar ValueState, `None` = ListState.
  * @param transform   Optional `DataFrame => DataFrame` applied before joining.
  * @param subKeyCols  Secondary key columns for deduplication.
  * @param orderCols   Columns for ordered deduplication.
  * @param comparator  Custom `(new, stored) => Boolean` comparator.
  */
class StreamInput(
    val df: DataFrame,
    val name: String,
    val minCount: Int = 0,
    val maxCount: Option[Int] = Some(1),
    val transform: Option[DataFrame => DataFrame] = None,
    val subKeyCols: Option[Seq[String]] = None,
    val orderCols: Option[Seq[String]] = None,
    val comparator: Option[(Map[String, Any], Map[String, Any]) => Boolean] = None
) {
  require(minCount == 0 || minCount == 1, s"StreamInput.minCount must be 0 or 1, got $minCount")
  require(
    maxCount.forall(_ >= 1),
    s"StreamInput.maxCount must be None or >= 1, got $maxCount"
  )
  require(
    !(subKeyCols.nonEmpty && maxCount.isDefined),
    "StreamInput.subKeyCols requires maxCount=None"
  )

  /** Effective DataFrame (with transform applied). */
  val effectiveDf: DataFrame = transform.fold(df)(_(df))

  /** Schema of the effective DataFrame. */
  val schema: StructType = effectiveDf.schema

  /** Effective comparator (from explicit comparator or auto-built from orderCols). */
  val effectiveComparator: Option[(Map[String, Any], Map[String, Any]) => Boolean] =
    comparator orElse orderCols.map(cols => makeSequenceComparator(cols))

  /** Convert to an [[InputSpec]] (without schema — schema lives in this object). */
  def toSpec: InputSpec = InputSpec(
    name       = name,
    minCount   = minCount,
    maxCount   = maxCount,
    subKeyCols = subKeyCols,
    orderCols  = orderCols,
    comparator = effectiveComparator
  )
}

object StreamInput {
  def apply(
      df: DataFrame,
      name: String,
      minCount: Int = 0,
      maxCount: Option[Int] = Some(1),
      transform: Option[DataFrame => DataFrame] = None,
      subKeyCols: Option[Seq[String]] = None,
      orderCols: Option[Seq[String]] = None,
      comparator: Option[(Map[String, Any], Map[String, Any]) => Boolean] = None
  ): StreamInput =
    new StreamInput(df, name, minCount, maxCount, transform, subKeyCols, orderCols, comparator)
}



// ---------------------------------------------------------------------------
// Core stateful processor
// ---------------------------------------------------------------------------

/** Stateful processor that joins multiple input stream types per key.
  *
  * Designed for Spark 4's `transformWithState` API.  For each grouping key
  * it maintains state for every declared input type, enforces cardinality
  * constraints, and emits joined records once all required types are present.
  *
  * @param keyCols      Names of the grouping (join-key) columns.
  * @param inputs       List of [[StreamInput]] objects.
  * @param outputSchema Schema for rows yielded by `handleInputRows`.
  * @param outputMode   How joined records are formatted.
  */
class StreamingJoinProcessor(
    val keyCols: Seq[String],
    inputs: Seq[StreamInput],
    val outputSchema: StructType,
    val outputMode: Either[OutputMode, OutputFormatter]
) extends StatefulProcessor[Row, Row, Row]
    with Serializable {

  // Strip non-serializable transform; comparator is either None or a user lambda
  private val specList: Seq[InputSpec] = inputs.map(_.toSpec.copy(transform = None))
  private val specsByName: Map[String, InputSpec] =
    specList.map(s => s.name -> s).toMap
  private val dataSchemasByName: Map[String, StructType] =
    inputs.map(inp => inp.name -> dataFields(inp, keyCols)).toMap

  // Populated in init()
  @transient private var valueStates: mutable.Map[String, org.apache.spark.sql.streaming.ValueState[Row]] =
    mutable.Map.empty
  @transient private var listStates: mutable.Map[String, org.apache.spark.sql.streaming.ListState[Row]] =
    mutable.Map.empty

  // Emit function: either built-in or custom
  private val emitFn: OutputFormatter = outputMode match {
    case Right(fn)                    => fn
    case Left(OutputMode.Flat)        => makeFlatOutput(keyCols, inputs, Some(outputSchema))
    case Left(OutputMode.Struct)      => makeStructOutput(keyCols, inputs, Some(outputSchema))
    case Left(OutputMode.Variant)     => makeVariantOutput(keyCols, inputs, Some(outputSchema))
  }

  override def init(outputMode: org.apache.spark.sql.streaming.OutputMode, timeMode: TimeMode): Unit = {
    valueStates = mutable.Map.empty
    listStates  = mutable.Map.empty
    for (spec <- specList) {
      val stateName  = s"__join_${spec.name}__"
      val dataSchema = dataSchemasByName(spec.name)
      val encoder    = org.apache.spark.sql.Encoders.row(dataSchema)
      val ttlNone    = org.apache.spark.sql.streaming.TTLConfig.NONE
      spec.maxCount match {
        case Some(1) =>
          valueStates(spec.name) = getHandle.getValueState[Row](stateName, encoder, ttlNone)
        case _ =>
          listStates(spec.name) = getHandle.getListState[Row](stateName, encoder, ttlNone)
      }
    }
  }

  override def handleInputRows(
      key: Row,
      rows: Iterator[Row],
      timerValues: TimerValues
  ): Iterator[Row] = {
    // ── 1. Collect incoming rows by type ─────────────────────────────────
    val newRowsByType = mutable.Map.empty[String, mutable.ArrayBuffer[Row]]
    for (row <- rows) {
      val streamType = row.getAs[String](Constants.StreamTypeCol)
      if (streamType != null && specsByName.contains(streamType)) {
        val dataSchema = dataSchemasByName(streamType)
        val dataRow    = extractDataRow(row, dataSchema)
        newRowsByType.getOrElseUpdate(streamType, mutable.ArrayBuffer.empty) += dataRow
      }
    }

    // ── 2. Update state ──────────────────────────────────────────────────
    for ((streamType, dataRows) <- newRowsByType) {
      val spec = specsByName(streamType)
      val dataSchema = dataSchemasByName(streamType)
      spec.maxCount match {
        case Some(1) =>
          updateValueState(spec, valueStates(streamType), dataSchema, dataRows.toSeq)
        case _ if spec.subKeyCols.nonEmpty =>
          updateListStateWithDedup(spec, listStates(streamType), dataSchema, dataRows.toSeq)
        case _ =>
          listStates(streamType).appendList(dataRows.toArray)
      }
    }

    // ── 3. Collect current state ─────────────────────────────────────────
    val currentState = collectCurrentState()

    // ── 4. Check cardinality constraints ─────────────────────────────────
    if (!requiredSatisfied(currentState)) return Iterator.empty

    // ── 5. Emit joined rows ──────────────────────────────────────────────
    val keyValues = parseKey(key)
    emitFn(keyValues, currentState)
  }

  override def close(): Unit = {}

  // ------------------------------------------------------------------
  // Private helpers
  // ------------------------------------------------------------------

  private def extractDataRow(row: Row, dataSchema: StructType): Row =
    Row.fromSeq(dataSchema.fields.map(f => row.getAs[Any](f.name)))

  private def rowToMap(row: Row, schema: StructType): Map[String, Any] =
    schema.fields.zipWithIndex.map { case (f, i) => f.name -> row.get(i) }.toMap

  private def mapToRow(m: Map[String, Any], schema: StructType): Row =
    Row.fromSeq(schema.fields.map(f => m.getOrElse(f.name, null)))

  private def updateValueState(
      spec: InputSpec,
      state: org.apache.spark.sql.streaming.ValueState[Row],
      dataSchema: StructType,
      dataRows: Seq[Row]
  ): Unit = {
    spec.effectiveComparator match {
      case None =>
        // No ordering: keep the last-seen record
        state.update(dataRows.last)
      case Some(cmp) =>
        // Pick the best among incoming batch
        val best = dataRows.map(r => rowToMap(r, dataSchema)).reduceLeft { (acc, candidate) =>
          if (cmp(candidate, acc)) candidate else acc
        }
        // Compare with stored record
        if (state.exists()) {
          val stored = rowToMap(state.get(), dataSchema)
          if (cmp(best, stored)) state.update(mapToRow(best, dataSchema))
        } else {
          state.update(mapToRow(best, dataSchema))
        }
    }
  }

  private def updateListStateWithDedup(
      spec: InputSpec,
      state: org.apache.spark.sql.streaming.ListState[Row],
      dataSchema: StructType,
      dataRows: Seq[Row]
  ): Unit = {
    val subKeyCols = spec.subKeyCols.get
    val cmp        = spec.effectiveComparator

    // Build lookup: sub_key → stored Row
    val existing = mutable.LinkedHashMap.empty[Seq[Any], Row]
    if (state.exists()) {
      state.get().foreach { row =>
        val rec    = rowToMap(row, dataSchema)
        val subKey = subKeyCols.map(k => rec.getOrElse(k, null))
        existing(subKey) = row
      }
    }

    // Process each incoming row
    for (dataRow <- dataRows) {
      val rec    = rowToMap(dataRow, dataSchema)
      val subKey = subKeyCols.map(k => rec.getOrElse(k, null))
      existing.get(subKey) match {
        case None => existing(subKey) = dataRow
        case Some(stored) =>
          cmp match {
            case None => existing(subKey) = dataRow  // always overwrite
            case Some(comparator) =>
              val storedRec = rowToMap(stored, dataSchema)
              if (comparator(rec, storedRec)) existing(subKey) = dataRow
          }
      }
    }

    state.put(existing.values.toArray)
  }

  private def collectCurrentState(): Map[String, Seq[Map[String, Any]]] = {
    specList.map { spec =>
      val dataSchema = dataSchemasByName(spec.name)
      val rows: Seq[Map[String, Any]] = spec.maxCount match {
        case Some(1) =>
          if (valueStates(spec.name).exists()) {
            val row = valueStates(spec.name).get()
            if (row != null) Seq(rowToMap(row, dataSchema)) else Seq.empty
          } else Seq.empty
        case _ =>
          if (listStates(spec.name).exists())
            listStates(spec.name).get().map(r => rowToMap(r, dataSchema)).toSeq
          else Seq.empty
      }
      spec.name -> rows
    }.toMap
  }

  private def requiredSatisfied(currentState: Map[String, Seq[Map[String, Any]]]): Boolean =
    specList.forall { spec =>
      spec.minCount < 1 || currentState.getOrElse(spec.name, Seq.empty).nonEmpty
    }

  private def parseKey(key: Row): Map[String, Any] =
    keyCols.zipWithIndex.map { case (col, i) => col -> key.get(i) }.toMap
}

// ---------------------------------------------------------------------------
// Helper object for Spark streaming API calls
// (package objects have restricted access to certain Spark internal APIs)
// ---------------------------------------------------------------------------

private[spark4streamingjoins] object StreamingJoinHelper {
  import org.apache.spark.sql.functions.{col, parse_json}

  def applyTransformWithState(
      processor: StreamingJoinProcessor,
      df: DataFrame,
      keyCols: Seq[String],
      internalSchema: StructType,
      timeModeParsed: org.apache.spark.sql.streaming.TimeMode,
      applyVariantPost: Boolean,
      inputs: Seq[StreamInput]
  ): DataFrame = {
    val keySchema     = StructType(keyCols.map(k => df.schema(k)))
    val keyEncoder    = org.apache.spark.sql.Encoders.row(keySchema)
    val outputEncoder = org.apache.spark.sql.Encoders.row(internalSchema)

    // groupByKey with explicit encoder (Spark 4 API), then call transformWithState via
    // the bridge object which lives in org.apache.spark.sql (private[sql] access required)
    val grouped = df.groupByKey(
      { row: Row => Row.fromSeq(keyCols.map(k => row.getAs[Any](k))) },
      keyEncoder
    )

    var result = org.apache.spark.sql.TransformWithStateBridge(
        grouped, processor, timeModeParsed, org.apache.spark.sql.streaming.OutputMode.Update(), outputEncoder)
      .toDF(internalSchema.fieldNames: _*)

    if (applyVariantPost) {
      for (inp <- inputs) {
        result = result.withColumn(inp.name, parse_json(col(inp.name)))
      }
    }
    result
  }
}
