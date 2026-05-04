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
// Comparator helpers
// ---------------------------------------------------------------------------

/** Build a major-to-minor column comparator.
  *
  * Returns a function `(a, b) => Boolean` that compares two record maps
  * column-by-column in the listed order, returning `true` when `a` is
  * "newer than" (or, when `includeEqual=true`, "same-or-newer than") `b`.
  *
  * @param cols         Column names, from most-significant to least-significant.
  * @param includeEqual When `true`, returns `true` on a tie.
  */
def makeSequenceComparator(
    cols: Seq[String],
    includeEqual: Boolean = false
): (Map[String, Any], Map[String, Any]) => Boolean = {
  (a: Map[String, Any], b: Map[String, Any]) =>
    var idx = 0
    while (idx < cols.length) {
      val col  = cols(idx)
      val av   = a.get(col).orNull
      val bv   = b.get(col).orNull
      val cmp  = compareValues(av, bv)
      if (cmp != 0) return cmp > 0
      idx += 1
    }
    includeEqual
}

/** Compare two nullable values of unknown comparable type.
  * `null < non-null`, equal → 0, `a > b` → positive, `a < b` → negative.
  */
private def compareValues(a: Any, b: Any): Int = (a, b) match {
  case (null, null) => 0
  case (null, _)    => -1
  case (_, null)    => 1
  case (av: Comparable[_], bv) =>
    av.asInstanceOf[Comparable[Any]].compareTo(bv.asInstanceOf[Any])
  case _ => 0
}

// ---------------------------------------------------------------------------
// Internal schema helpers
// ---------------------------------------------------------------------------

private def keyFields(keyCols: Seq[String], inputs: Seq[StreamInput]): Seq[StructField] = {
  val fieldMap = mutable.LinkedHashMap.empty[String, StructField]
  for (inp <- inputs; f <- inp.schema.fields if keyCols.contains(f.name) && !fieldMap.contains(f.name)) {
    fieldMap(f.name) = f
  }
  val missing = keyCols.filterNot(fieldMap.contains)
  require(missing.isEmpty, s"Key column(s) ${missing.mkString(", ")} not found in any input schema")
  keyCols.map(fieldMap)
}

private def dataFields(inp: StreamInput, keyCols: Seq[String]): StructType =
  StructType(inp.schema.fields.filterNot(f => keyCols.contains(f.name)))

private def buildFlatColumnMap(
    keyCols: Seq[String],
    inputs: Seq[StreamInput]
): Map[(String, String), String] = {
  val nameCounts = mutable.Map.empty[String, Int]
  for (inp <- inputs; f <- inp.schema.fields if !keyCols.contains(f.name)) {
    nameCounts(f.name) = nameCounts.getOrElse(f.name, 0) + 1
  }
  val collisions = nameCounts.filter(_._2 > 1).keySet
  val result     = mutable.Map.empty[(String, String), String]
  for (inp <- inputs; f <- inp.schema.fields if !keyCols.contains(f.name)) {
    val outName = if (collisions.contains(f.name)) s"${inp.name}_${f.name}" else f.name
    result((inp.name, f.name)) = outName
  }
  result.toMap
}

// ---------------------------------------------------------------------------
// Public schema builders
// ---------------------------------------------------------------------------

/** Build the output schema for [[OutputMode.Flat]]. */
def buildFlatSchema(keyCols: Seq[String], inputs: Seq[StreamInput]): StructType = {
  val colMap     = buildFlatColumnMap(keyCols, inputs)
  val keyFs      = keyFields(keyCols, inputs)
  val seen       = mutable.LinkedHashMap.empty[String, StructField]
  for (inp <- inputs; f <- inp.schema.fields if !keyCols.contains(f.name)) {
    val outName = colMap((inp.name, f.name))
    if (!seen.contains(outName)) seen(outName) = StructField(outName, f.dataType, nullable = true)
  }
  StructType(keyFs ++ seen.values)
}

/** Build the output schema for [[OutputMode.Struct]]. */
def buildStructSchema(keyCols: Seq[String], inputs: Seq[StreamInput]): StructType = {
  val keyFs = keyFields(keyCols, inputs)
  val dataFs = inputs.map { inp =>
    val elemType = dataFields(inp, keyCols)
    val colType: DataType = inp.maxCount match {
      case None    => ArrayType(elemType, containsNull = false)
      case Some(_) => elemType
    }
    StructField(inp.name, colType, nullable = true)
  }
  StructType(keyFs ++ dataFs)
}

/** Build the output schema for [[OutputMode.Variant]] (Spark 4+). */
def buildVariantSchema(keyCols: Seq[String], inputs: Seq[StreamInput]): StructType = {
  val keyFs     = keyFields(keyCols, inputs)
  val variantFs = inputs.map(inp => StructField(inp.name, new VariantType(), nullable = true))
  StructType(keyFs ++ variantFs)
}

/** Like [[buildVariantSchema]] but uses `StringType` for variant columns
  * so the processor can emit plain JSON strings (converted to VARIANT after). */
private def buildVariantSchemaInternal(keyCols: Seq[String], inputs: Seq[StreamInput]): StructType = {
  val keyFs     = keyFields(keyCols, inputs)
  val strFs     = inputs.map(inp => StructField(inp.name, StringType, nullable = true))
  StructType(keyFs ++ strFs)
}

// ---------------------------------------------------------------------------
// Output formatter type alias and factories
// ---------------------------------------------------------------------------

/** Type alias for custom output formatters.
  *
  * Signature: `(keyValues: Map[String, Any], currentState: Map[String, Seq[Map[String, Any]]]) => Iterator[Row]`
  */
type OutputFormatter = (Map[String, Any], Map[String, Seq[Map[String, Any]]]) => Iterator[Row]

private def cartesian[A](lists: Seq[Seq[A]]): Seq[Seq[A]] = lists match {
  case Nil          => Seq(Nil)
  case head :: tail => for (h <- head; t <- cartesian(tail)) yield h +: t
}

/** Return a FLAT output formatter. */
def makeFlatOutput(
    keyCols: Seq[String],
    inputs: Seq[StreamInput],
    outputSchema: Option[StructType] = None
): OutputFormatter = {
  val schema    = outputSchema.getOrElse(buildFlatSchema(keyCols, inputs))
  val colMap    = buildFlatColumnMap(keyCols, inputs)
  val inputList = inputs

  (keyValues: Map[String, Any], currentState: Map[String, Seq[Map[String, Any]]]) => {
    val typeRecordLists: Seq[Seq[Option[Map[String, Any]]]] = inputList.map { inp =>
      val records = currentState.getOrElse(inp.name, Seq.empty)
      if (records.isEmpty) Seq(None) else records.map(Some(_))
    }
    val names = inputList.map(_.name)
    cartesian(typeRecordLists).iterator.map { combo =>
      val dataByType: Map[String, Option[Map[String, Any]]] = names.zip(combo).toMap
      val rowMap = mutable.Map[String, Any](keyValues.toSeq: _*)
      for (inp <- inputList) {
        val data = dataByType.getOrElse(inp.name, None).getOrElse(Map.empty)
        for ((origName, value) <- data) {
          val outName = colMap.getOrElse((inp.name, origName), origName)
          rowMap(outName) = value
        }
      }
      Row.fromSeq(schema.fields.map(f => rowMap.getOrElse(f.name, null)))
    }
  }
}

/** Return a STRUCT output formatter. */
def makeStructOutput(
    keyCols: Seq[String],
    inputs: Seq[StreamInput],
    outputSchema: Option[StructType] = None
): OutputFormatter = {
  val schema      = outputSchema.getOrElse(buildStructSchema(keyCols, inputs))
  val dataSchemas = inputs.map(inp => inp.name -> dataFields(inp, keyCols)).toMap
  val inputList   = inputs

  (keyValues: Map[String, Any], currentState: Map[String, Seq[Map[String, Any]]]) => {
    val rowMap = mutable.Map[String, Any](keyValues.toSeq: _*)
    for (inp <- inputList) {
      val records    = currentState.getOrElse(inp.name, Seq.empty)
      val dataSchema = dataSchemas(inp.name)
      inp.maxCount match {
        case None =>
          rowMap(inp.name) =
            if (records.isEmpty) null
            else records.map(rec => Row.fromSeq(dataSchema.fields.map(f => rec.getOrElse(f.name, null)))).toArray
        case Some(_) =>
          rowMap(inp.name) =
            if (records.isEmpty) null
            else {
              val rec = records.head
              Row.fromSeq(dataSchema.fields.map(f => rec.getOrElse(f.name, null)))
            }
      }
    }
    Iterator.single(Row.fromSeq(schema.fields.map(f => rowMap.getOrElse(f.name, null))))
  }
}

/** Return a VARIANT output formatter (emits JSON strings internally). */
def makeVariantOutput(
    keyCols: Seq[String],
    inputs: Seq[StreamInput],
    outputSchema: Option[StructType] = None
): OutputFormatter = {
  val schema    = outputSchema.getOrElse(buildVariantSchemaInternal(keyCols, inputs))
  val inputList = inputs

  import scala.util.Using
  import java.io.StringWriter

  def toJson(value: Any): String = value match {
    case null => "null"
    case v    =>
      import com.fasterxml.jackson.databind.ObjectMapper
      new ObjectMapper().writeValueAsString(v)
  }

  def seqToJson(seq: Seq[Map[String, Any]]): String = {
    import com.fasterxml.jackson.databind.ObjectMapper
    new ObjectMapper().writeValueAsString(seq.map(_.asJava).asJava)
  }

  def mapToJson(m: Map[String, Any]): String = {
    import com.fasterxml.jackson.databind.ObjectMapper
    new ObjectMapper().writeValueAsString(m.asJava)
  }

  (keyValues: Map[String, Any], currentState: Map[String, Seq[Map[String, Any]]]) => {
    val rowMap = mutable.Map[String, Any](keyValues.toSeq: _*)
    for (inp <- inputList) {
      val records = currentState.getOrElse(inp.name, Seq.empty)
      rowMap(inp.name) = inp.maxCount match {
        case None =>
          if (records.isEmpty) null else seqToJson(records)
        case Some(_) =>
          if (records.isEmpty) null else mapToJson(records.head)
      }
    }
    Iterator.single(Row.fromSeq(schema.fields.map(f => rowMap.getOrElse(f.name, null))))
  }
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
    val inputs: Seq[StreamInput],
    val outputSchema: StructType,
    val outputMode: Either[OutputMode, OutputFormatter]
) extends StatefulProcessor[Row, Row, Row]
    with Serializable {

  private val specList: Seq[InputSpec] = inputs.map(_.toSpec)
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
      spec.maxCount match {
        case Some(1) =>
          valueStates(spec.name) = getHandle.getValueState(stateName, encoder)
        case _ =>
          listStates(spec.name) = getHandle.getListState(stateName, encoder)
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
          listStates(streamType).appendList(dataRows.toSeq.asJava)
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
      state.get().asScala.foreach { row =>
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

    state.put(existing.values.toSeq.asJava)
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
            listStates(spec.name).get().asScala.map(r => rowToMap(r, dataSchema)).toSeq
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
// DataFrame helper functions
// ---------------------------------------------------------------------------

/** Add a `_stream_type` literal column to `df`. */
def tagStream(df: DataFrame, typeName: String): DataFrame =
  df.withColumn(Constants.StreamTypeCol, lit(typeName))

/** Collapse all non-key columns of `df` into a single `StructType` column. */
def packToStruct(
    df: DataFrame,
    keyCols: Seq[String],
    structColName: String = "data"
): DataFrame = {
  val dataCols  = df.columns.filterNot(keyCols.contains)
  val structExpr = struct(dataCols.map(col): _*).alias(structColName)
  df.select((keyCols.map(col) :+ structExpr): _*)
}

/** Collapse all non-key columns of `df` into a native Spark 4 `VariantType` column. */
def packToVariant(
    df: DataFrame,
    keyCols: Seq[String],
    variantColName: String = "data"
): DataFrame = {
  val dataCols    = df.columns.filterNot(keyCols.contains)
  val jsonStr     = to_json(struct(dataCols.map(col): _*))
  val variantExpr = parse_json(jsonStr).alias(variantColName)
  df.select((keyCols.map(col) :+ variantExpr): _*)
}

/** Union multiple DataFrames with `unionByName(allowMissingColumns=true)`. */
def unionStreams(dfs: DataFrame*): DataFrame = {
  require(dfs.nonEmpty, "unionStreams requires at least one DataFrame")
  dfs.reduceLeft((acc, df) => acc.unionByName(df, allowMissingColumns = true))
}

// ---------------------------------------------------------------------------
// Higher-order factory functions
// ---------------------------------------------------------------------------

/** Return a `DataFrame => DataFrame` that calls [[packToStruct]]. */
def makePackToStructTransform(
    keyCols: Seq[String],
    structColName: String = "data"
): DataFrame => DataFrame =
  df => packToStruct(df, keyCols, structColName)

/** Return a `DataFrame => DataFrame` that calls [[packToVariant]]. */
def makePackToVariantTransform(
    keyCols: Seq[String],
    variantColName: String = "data"
): DataFrame => DataFrame =
  df => packToVariant(df, keyCols, variantColName)

/** Return a `DataFrame => DataFrame` transform that applies the stateful join.
  *
  * The returned callable expects a unified streaming DataFrame (output of
  * [[unionStreams]]).  It groups by `keyCols`, runs `transformWithState`, and
  * (for `OutputMode.Variant`) converts internal JSON-string columns to native
  * `VARIANT` values via `parse_json`.
  *
  * @param keyCols      Join-key column names.
  * @param inputs       List of [[StreamInput]] objects.
  * @param outputMode   Built-in [[OutputMode]] or a custom [[OutputFormatter]].
  * @param outputSchema Explicit output schema. Inferred from `outputMode`
  *                     when `None` (for built-in modes). Required for custom
  *                     formatters.
  * @param timeMode     Spark time mode string: `"None"` (default),
  *                     `"ProcessingTime"`, or `"EventTime"`.
  */
def makeTransformWithState(
    keyCols: Seq[String],
    inputs: Seq[StreamInput],
    outputMode: Either[OutputMode, OutputFormatter] = Left(OutputMode.Struct),
    outputSchema: Option[StructType] = None,
    timeMode: String = "None"
): DataFrame => DataFrame = {
  val (internalSchema, applyVariantPost) = outputMode match {
    case Right(_) =>
      require(
        outputSchema.isDefined,
        "outputSchema is required when outputMode is a custom OutputFormatter"
      )
      (outputSchema.get, false)
    case Left(om) =>
      val finalSchema = outputSchema.getOrElse(om match {
        case OutputMode.Flat    => buildFlatSchema(keyCols, inputs)
        case OutputMode.Struct  => buildStructSchema(keyCols, inputs)
        case OutputMode.Variant => buildVariantSchema(keyCols, inputs)
      })
      val intSchema = om match {
        case OutputMode.Variant => buildVariantSchemaInternal(keyCols, inputs)
        case _                  => finalSchema
      }
      (intSchema, om == OutputMode.Variant)
  }

  val processor = new StreamingJoinProcessor(keyCols, inputs, internalSchema, outputMode)

  val timeModeParsed = timeMode match {
    case "None"            => TimeMode.None()
    case "ProcessingTime"  => TimeMode.ProcessingTime()
    case "EventTime"       => TimeMode.EventTime()
    case other             => throw new IllegalArgumentException(s"Unknown timeMode: $other")
  }

  df: DataFrame => {
    val keySchema   = StructType(keyCols.map(k => df.schema(k)))
    val keyEncoder  = org.apache.spark.sql.Encoders.row(keySchema)
    val inputEncoder = org.apache.spark.sql.Encoders.row(df.schema)
    val outputEncoder = org.apache.spark.sql.Encoders.row(internalSchema)

    val grouped = df.groupByKey { row =>
      Row.fromSeq(keyCols.map(k => row.getAs[Any](k)))
    }(keyEncoder, inputEncoder)

    var result = grouped
      .transformWithState(processor, timeModeParsed, org.apache.spark.sql.streaming.OutputMode.Update())(outputEncoder)
      .toDF(internalSchema.fieldNames: _*)

    if (applyVariantPost) {
      for (inp <- inputs) {
        result = result.withColumn(inp.name, parse_json(col(inp.name)))
      }
    }
    result
  }
}

/** Perform a stateful streaming join across multiple input streams.
  *
  * This is the primary high-level entry point.  It:
  *
  *  1. Applies any per-stream `transform` to each DataFrame.
  *  2. Tags each stream with its type name via [[tagStream]].
  *  3. Unions all tagged streams via [[unionStreams]].
  *  4. Applies [[makeTransformWithState]] to produce the joined stream.
  *
  * @param inputs       List of [[StreamInput]] objects.
  * @param keyCols      Join-key column names.
  * @param outputMode   Built-in [[OutputMode]] or custom [[OutputFormatter]].
  * @param outputSchema Explicit output schema (inferred when `None` for
  *                     built-in modes; required for custom formatters).
  * @param timeMode     Spark time mode: `"None"` (default), `"ProcessingTime"`,
  *                     or `"EventTime"`.
  * @return Streaming DataFrame of joined records.
  */
def statefulStreamingJoin(
    inputs: Seq[StreamInput],
    keyCols: Seq[String],
    outputMode: Either[OutputMode, OutputFormatter] = Left(OutputMode.Struct),
    outputSchema: Option[StructType] = None,
    timeMode: String = "None"
): DataFrame = {
  val tagged = inputs.map(inp => tagStream(inp.effectiveDf, inp.name))
  val unified = unionStreams(tagged: _*)
  makeTransformWithState(keyCols, inputs, outputMode, outputSchema, timeMode)(unified)
}
