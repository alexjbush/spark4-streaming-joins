import org.apache.spark.sql.{DataFrame, Encoders, Row}
import org.apache.spark.sql.functions.{col, lit, parse_json, struct, to_json}
import org.apache.spark.sql.streaming.TimeMode
import org.apache.spark.sql.types._

import scala.collection.mutable
import scala.jdk.CollectionConverters._

package object spark4streamingjoins {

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
    (a: Map[String, Any], b: Map[String, Any]) => {
      var idx     = 0
      var decided = false
      var result  = includeEqual
      while (idx < cols.length && !decided) {
        val c   = cols(idx)
        val av  = a.get(c).orNull
        val bv  = b.get(c).orNull
        val cmp = compareValues(av, bv)
        if (cmp != 0) {
          result  = cmp > 0
          decided = true
        }
        idx += 1
      }
      result
    }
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

  private[spark4streamingjoins] def dataFields(inp: StreamInput, keyCols: Seq[String]): StructType =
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
    val variantFs = inputs.map(inp => StructField(inp.name, VariantType, nullable = true))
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
    // Extract only serializable data — avoid capturing DataFrame references
    val inputNames: Seq[String] = inputs.map(_.name)

    (keyValues: Map[String, Any], currentState: Map[String, Seq[Map[String, Any]]]) => {
      val typeRecordLists: Seq[Seq[Option[Map[String, Any]]]] = inputNames.map { name =>
        val records = currentState.getOrElse(name, Seq.empty)
        if (records.isEmpty) Seq(None) else records.map(Some(_))
      }
      cartesian(typeRecordLists).iterator.map { combo =>
        val dataByType: Map[String, Option[Map[String, Any]]] = inputNames.zip(combo).toMap
        val rowMap = mutable.Map[String, Any](keyValues.toSeq: _*)
        for (name <- inputNames) {
          val data = dataByType.getOrElse(name, None).getOrElse(Map.empty)
          for ((origName, value) <- data) {
            val outName = colMap.getOrElse((name, origName), origName)
            rowMap(outName) = value
          }
        }
        val values = schema.fields.map(f => rowMap.getOrElse(f.name, null))
        new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(values, schema)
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
    // Extract only serializable data — avoid capturing DataFrame references
    val inputMetas: Seq[(String, Option[Int])] = inputs.map(inp => inp.name -> inp.maxCount)

    def makeDataRow(rec: Map[String, Any], dataSchema: StructType): Row = {
      val values = dataSchema.fields.map(f => rec.getOrElse(f.name, null))
      new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(values, dataSchema)
    }

    (keyValues: Map[String, Any], currentState: Map[String, Seq[Map[String, Any]]]) => {
      val rowMap = mutable.Map[String, Any](keyValues.toSeq: _*)
      for ((name, maxCount) <- inputMetas) {
        val records    = currentState.getOrElse(name, Seq.empty)
        val dataSchema = dataSchemas(name)
        maxCount match {
          case None =>
            rowMap(name) =
              if (records.isEmpty) null
              else records.map(rec => makeDataRow(rec, dataSchema)).toSeq
          case Some(_) =>
            rowMap(name) =
              if (records.isEmpty) null
              else makeDataRow(records.head, dataSchema)
        }
      }
      val values = schema.fields.map(f => rowMap.getOrElse(f.name, null))
      Iterator.single(new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(values, schema))
    }
  }

  /** Return a VARIANT output formatter (emits JSON strings internally). */
  def makeVariantOutput(
      keyCols: Seq[String],
      inputs: Seq[StreamInput],
      outputSchema: Option[StructType] = None
  ): OutputFormatter = {
    val schema = outputSchema.getOrElse(buildVariantSchemaInternal(keyCols, inputs))
    // Extract only serializable data — avoid capturing DataFrame references
    val inputMetas: Seq[(String, Option[Int])] = inputs.map(inp => inp.name -> inp.maxCount)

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
      for ((name, maxCount) <- inputMetas) {
        val records = currentState.getOrElse(name, Seq.empty)
        rowMap(name) = maxCount match {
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
      val keySchema     = StructType(keyCols.map(k => df.schema(k)))
      val keyEncoder    = Encoders.row(keySchema)
      implicit val outputEncoder: org.apache.spark.sql.Encoder[Row] = Encoders.row(internalSchema)

      val grouped = df.groupByKey(
        { row: Row => Row.fromSeq(keyCols.map(k => row.getAs[Any](k))) },
        keyEncoder
      )

      val base = grouped
        .transformWithState(processor, timeModeParsed, org.apache.spark.sql.streaming.OutputMode.Update())
        .toDF(internalSchema.fieldNames: _*)

      if (applyVariantPost)
        inputs.foldLeft(base) { (acc, inp) => acc.withColumn(inp.name, parse_json(col(inp.name))) }
      else
        base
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
}
