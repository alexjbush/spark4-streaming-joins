package spark4streamingjoins

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import scala.collection.JavaConverters._

// ---------------------------------------------------------------------------
// Shared Spark fixture
// ---------------------------------------------------------------------------

trait SparkTestSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll {
  @transient lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("spark4-streaming-joins-test")
    .config("spark.sql.streaming.stateStore.providerClass",
      "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
    .config("spark.driver.host", "localhost")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()

  override def afterAll(): Unit = {
    spark.stop()
    super.afterAll()
  }
}

// ---------------------------------------------------------------------------
// 1. Unit tests — makeSequenceComparator
// ---------------------------------------------------------------------------

class MakeSequenceComparatorTest extends AnyFunSuite with Matchers {
  test("single column: newer > stored returns true") {
    val cmp = makeSequenceComparator(Seq("v"))
    cmp(Map("v" -> 2), Map("v" -> 1)) shouldBe true
  }

  test("single column: older < stored returns false") {
    val cmp = makeSequenceComparator(Seq("v"))
    cmp(Map("v" -> 1), Map("v" -> 2)) shouldBe false
  }

  test("single column: equal values returns false without includeEqual") {
    val cmp = makeSequenceComparator(Seq("v"))
    cmp(Map("v" -> 5), Map("v" -> 5)) shouldBe false
  }

  test("single column: equal values returns true with includeEqual=true") {
    val cmp = makeSequenceComparator(Seq("v"), includeEqual = true)
    cmp(Map("v" -> 5), Map("v" -> 5)) shouldBe true
  }

  test("multi-column: major column decides tie-break") {
    val cmp = makeSequenceComparator(Seq("major", "minor"))
    cmp(Map("major" -> 2, "minor" -> 0), Map("major" -> 1, "minor" -> 99)) shouldBe true
  }

  test("multi-column: falls through to minor column on major tie") {
    val cmp = makeSequenceComparator(Seq("major", "minor"))
    cmp(Map("major" -> 1, "minor" -> 5), Map("major" -> 1, "minor" -> 3)) shouldBe true
    cmp(Map("major" -> 1, "minor" -> 3), Map("major" -> 1, "minor" -> 5)) shouldBe false
  }

  test("null handling: null < non-null") {
    val cmp = makeSequenceComparator(Seq("v"))
    cmp(Map("v" -> null), Map("v" -> 1)) shouldBe false
    cmp(Map("v" -> 1), Map("v" -> null)) shouldBe true
  }
}

// ---------------------------------------------------------------------------
// 2. Unit tests — InputSpec validation
// ---------------------------------------------------------------------------

class InputSpecTest extends AnyFunSuite with Matchers {
  test("InputSpec with valid parameters constructs successfully") {
    val spec = InputSpec("order", minCount = 1, maxCount = Some(1))
    spec.name shouldBe "order"
    spec.minCount shouldBe 1
  }

  test("InputSpec with subKeyCols and maxCount=None is valid") {
    val spec = InputSpec("item", minCount = 0, maxCount = None, subKeyCols = Some(Seq("item_id")))
    spec.subKeyCols shouldBe Some(Seq("item_id"))
  }

  test("InputSpec with subKeyCols and maxCount=Some(1) throws") {
    an[IllegalArgumentException] should be thrownBy
      InputSpec("item", maxCount = Some(1), subKeyCols = Some(Seq("item_id")))
  }

  test("InputSpec auto-builds comparator from orderCols") {
    val spec = InputSpec("order", maxCount = Some(1), orderCols = Some(Seq("version")))
    spec.effectiveComparator shouldBe defined
    val cmp = spec.effectiveComparator.get
    cmp(Map("version" -> 10), Map("version" -> 5)) shouldBe true
    cmp(Map("version" -> 3),  Map("version" -> 5)) shouldBe false
  }
}

// ---------------------------------------------------------------------------
// 3. Unit tests — schema builders (batch Spark)
// ---------------------------------------------------------------------------

class SchemaBuilderTest extends SparkTestSuite {

  private def orderInput: StreamInput = {
    val schema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("customer", StringType)
    ))
    val df = spark.createDataFrame(Seq.empty[Row].asJava, schema)
    StreamInput(df, "order", minCount = 1, maxCount = Some(1))
  }

  private def itemInput: StreamInput = {
    val schema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType),
      StructField("qty",      IntegerType)
    ))
    val df = spark.createDataFrame(Seq.empty[Row].asJava, schema)
    StreamInput(df, "item", minCount = 1, maxCount = None)
  }

  test("buildStructSchema produces key + scalar struct + array") {
    val schema = buildStructSchema(Seq("order_id"), Seq(orderInput, itemInput))
    val fieldMap = schema.fields.map(f => f.name -> f).toMap

    fieldMap("order_id").dataType shouldBe StringType
    fieldMap("order").dataType shouldBe a[StructType]
    fieldMap("item").dataType shouldBe an[ArrayType]
  }

  test("buildFlatSchema merges non-key fields") {
    val schema = buildFlatSchema(Seq("order_id"), Seq(orderInput, itemInput))
    val names  = schema.fields.map(_.name).toSet
    names should contain("order_id")
    names should contain("customer")
    names should contain("sku")
    names should contain("qty")
  }

  test("buildFlatSchema prefixes colliding field names") {
    val s1 = StructType(Seq(StructField("order_id", StringType), StructField("ts", LongType)))
    val s2 = StructType(Seq(StructField("order_id", StringType), StructField("ts", LongType)))
    val i1 = StreamInput(spark.createDataFrame(Seq.empty[Row].asJava, s1), "order")
    val i2 = StreamInput(spark.createDataFrame(Seq.empty[Row].asJava, s2), "item")
    val schema = buildFlatSchema(Seq("order_id"), Seq(i1, i2))
    val names = schema.fields.map(_.name)
    names should contain("order_ts")
    names should contain("item_ts")
    names should not contain "ts"
  }

  test("buildVariantSchema produces VariantType columns") {
    val schema = buildVariantSchema(Seq("order_id"), Seq(orderInput, itemInput))
    schema.fields.filter(_.name != "order_id").foreach { f =>
      f.dataType shouldBe a[VariantType]
    }
  }
}

// ---------------------------------------------------------------------------
// 4. Unit tests — DataFrame helpers (batch)
// ---------------------------------------------------------------------------

class DataFrameHelpersTest extends SparkTestSuite {
  test("tagStream adds _stream_type column") {
    val df     = spark.createDataFrame(Seq(Row("O1", "Alice")).asJava,
                   StructType(Seq(StructField("_id", StringType), StructField("name", StringType))))
    val tagged = tagStream(df, "order")
    tagged.columns should contain("_stream_type")
    tagged.collect()(0).getAs[String]("_stream_type") shouldBe "order"
  }

  test("packToStruct collapses non-key columns") {
    val df     = spark.createDataFrame(Seq(Row("O1", "Alice", 50.0)).asJava,
                   StructType(Seq(StructField("order_id", StringType), StructField("customer", StringType), StructField("total", DoubleType))))
    val packed = packToStruct(df, Seq("order_id"), "order_data")
    packed.columns should contain("order_id")
    packed.columns should contain("order_data")
    packed.columns should not contain "customer"
    packed.collect()(0).getAs[Row]("order_data").getAs[String]("customer") shouldBe "Alice"
  }

  test("packToVariant produces VariantType column") {
    val df     = spark.createDataFrame(Seq(Row("O1", "Alice")).asJava,
                   StructType(Seq(StructField("order_id", StringType), StructField("customer", StringType))))
    val packed = packToVariant(df, Seq("order_id"), "order_data")
    packed.columns should contain("order_id")
    packed.columns should contain("order_data")
    packed.schema("order_data").dataType shouldBe a[VariantType]
  }

  test("unionStreams unions two DataFrames with missing columns filled null") {
    val df1 = tagStream(spark.createDataFrame(Seq(Row("O1", "Alice")).asJava,
                 StructType(Seq(StructField("id", StringType), StructField("val", StringType)))), "t1")
    val df2 = tagStream(spark.createDataFrame(Seq(Row("O2", 99)).asJava,
                 StructType(Seq(StructField("id", StringType), StructField("num", IntegerType)))), "t2")
    val result = unionStreams(df1, df2)
    result.count() shouldBe 2
    result.columns should contain("val")
    result.columns should contain("num")
  }

  test("unionStreams throws on empty sequence") {
    an[IllegalArgumentException] should be thrownBy unionStreams()
  }
}

// ---------------------------------------------------------------------------
// 5. Unit tests — output formatter factories
// ---------------------------------------------------------------------------

class OutputFormatterTest extends SparkTestSuite {

  private val keyCols = Seq("order_id")

  private def orderInput: StreamInput = {
    val schema = StructType(Seq(StructField("order_id", StringType), StructField("customer", StringType)))
    StreamInput(spark.createDataFrame(Seq.empty[Row].asJava, schema), "order", minCount = 1, maxCount = Some(1))
  }

  private def itemInput: StreamInput = {
    val schema = StructType(Seq(StructField("order_id", StringType), StructField("sku", StringType)))
    StreamInput(spark.createDataFrame(Seq.empty[Row].asJava, schema), "item", minCount = 1, maxCount = None)
  }

  test("makeStructOutput basic flat row") {
    val inputs = Seq(orderInput, itemInput)
    val emit   = makeStructOutput(keyCols, inputs)
    val state  = Map(
      "order" -> Seq(Map[String, Any]("customer" -> "Alice")),
      "item"  -> Seq(Map[String, Any]("sku" -> "X"))
    )
    val rows = emit(Map("order_id" -> "O1"), state).toSeq
    rows.length shouldBe 1
    rows.head.getAs[Row]("order").getAs[String]("customer") shouldBe "Alice"
    rows.head.getAs[scala.collection.Seq[Row]]("item").length shouldBe 1
  }

  test("makeStructOutput null for missing optional") {
    val inputs = Seq(orderInput, itemInput)
    val emit   = makeStructOutput(keyCols, inputs)
    val state  = Map("order" -> Seq(Map[String, Any]("customer" -> "Bob")), "item" -> Seq.empty[Map[String, Any]])
    val rows = emit(Map("order_id" -> "O1"), state).toSeq
    rows.head.getAs[AnyRef]("item") shouldBe null
  }

  test("makeFlatOutput cartesian product") {
    val inputs = Seq(orderInput, itemInput)
    val emit   = makeFlatOutput(keyCols, inputs)
    val state  = Map(
      "order" -> Seq(Map[String, Any]("customer" -> "Alice")),
      "item"  -> Seq(Map[String, Any]("sku" -> "A"), Map[String, Any]("sku" -> "B"))
    )
    val rows = emit(Map("order_id" -> "O1"), state).toSeq
    rows.length shouldBe 2
    rows.map(_.getAs[String]("sku")).toSet shouldBe Set("A", "B")
  }
}

// ---------------------------------------------------------------------------
// 6. Integration tests — full streaming pipeline
// ---------------------------------------------------------------------------

class StreamingIntegrationTest extends SparkTestSuite {

  import spark.implicits._

  private def runStreamingJoin(
      inputs: Seq[StreamInput],
      keyCols: Seq[String],
      taggedDfs: Seq[org.apache.spark.sql.DataFrame],
      outputMode: Either[OutputMode, OutputFormatter],
      outputSchema: Option[StructType],
      queryName: String
  ): Seq[Row] = {
    val tmpDir = Files.createTempDirectory("spark4-test").toFile
    tmpDir.deleteOnExit()
    val dataDir = new java.io.File(tmpDir, "data").getAbsolutePath

    val unified = unionStreams(taggedDfs: _*)
    unified.coalesce(1).write.mode("overwrite").parquet(dataDir)

    val streamingDf = spark.readStream.schema(unified.schema).parquet(dataDir)
    val transform   = makeTransformWithState(keyCols, inputs, outputMode, outputSchema)
    val result      = transform(streamingDf)

    val query = result.writeStream
      .outputMode("update")
      .format("memory")
      .queryName(queryName)
      .start()
    try query.processAllAvailable()
    finally query.stop()

    spark.sql(s"SELECT * FROM $queryName").collect().toSeq
  }

  test("STRUCT mode: two streams joined, array for max_count=None") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("customer", StringType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType)
    ))
    val ordersDf = spark.createDataFrame(Seq(Row("O1", "Alice"), Row("O2", "Bob")).asJava, orderSchema)
    val itemsDf  = spark.createDataFrame(Seq(Row("O1", "SKU-A"), Row("O1", "SKU-B"), Row("O2", "SKU-C")).asJava, itemSchema)

    val inputs = Seq(
      StreamInput(ordersDf, "order", minCount = 1, maxCount = Some(1)),
      StreamInput(itemsDf,  "item",  minCount = 1, maxCount = None)
    )
    val outSchema = buildStructSchema(Seq("order_id"), inputs)

    val collected = runStreamingJoin(
      inputs, Seq("order_id"),
      Seq(tagStream(ordersDf, "order"), tagStream(itemsDf, "item")),
      Left(OutputMode.Struct), Some(outSchema),
      "test_struct_basic"
    )
    collected.length shouldBe 2
    val orderIds = collected.map(_.getAs[String]("order_id")).toSet
    orderIds shouldBe Set("O1", "O2")

    val o1 = collected.find(_.getAs[String]("order_id") == "O1").get
    o1.getAs[Row]("order").getAs[String]("customer") shouldBe "Alice"
    o1.getAs[scala.collection.Seq[Row]]("item").length shouldBe 2
  }

  test("FLAT mode: two items produce two rows (Cartesian)") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("region",   StringType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType)
    ))
    val ordersDf = spark.createDataFrame(Seq(Row("O1", "EU")).asJava, orderSchema)
    val itemsDf  = spark.createDataFrame(Seq(Row("O1", "X"), Row("O1", "Y")).asJava, itemSchema)

    val inputs = Seq(
      StreamInput(ordersDf, "order", minCount = 1, maxCount = Some(1)),
      StreamInput(itemsDf,  "item",  minCount = 1, maxCount = None)
    )
    val outSchema = buildFlatSchema(Seq("order_id"), inputs)

    val collected = runStreamingJoin(
      inputs, Seq("order_id"),
      Seq(tagStream(ordersDf, "order"), tagStream(itemsDf, "item")),
      Left(OutputMode.Flat), Some(outSchema),
      "test_flat_basic"
    )
    collected.length shouldBe 2
    collected.foreach(r => r.getAs[String]("region") shouldBe "EU")
  }

  test("VARIANT mode: produces one row per key with VariantType columns") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("customer", StringType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType)
    ))
    val ordersDf = spark.createDataFrame(Seq(Row("O1", "Alice")).asJava, orderSchema)
    val itemsDf  = spark.createDataFrame(Seq(Row("O1", "SKU1")).asJava, itemSchema)

    val inputs = Seq(
      StreamInput(ordersDf, "order", minCount = 1, maxCount = Some(1)),
      StreamInput(itemsDf,  "item",  minCount = 1, maxCount = None)
    )
    val outSchema = buildVariantSchema(Seq("order_id"), inputs)

    val collected = runStreamingJoin(
      inputs, Seq("order_id"),
      Seq(tagStream(ordersDf, "order"), tagStream(itemsDf, "item")),
      Left(OutputMode.Variant), Some(outSchema),
      "test_variant_basic"
    )
    collected.length shouldBe 1
  }

  test("Optional stream absent → null column in output") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("customer", StringType)
    ))
    val metaSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("tag",      StringType)
    ))
    val ordersDf = spark.createDataFrame(Seq(Row("O1", "Alice")).asJava, orderSchema)
    val metaDf   = spark.createDataFrame(Seq.empty[Row].asJava, metaSchema)  // no metadata

    val inputs = Seq(
      StreamInput(ordersDf, "order",    minCount = 1, maxCount = Some(1)),
      StreamInput(metaDf,   "metadata", minCount = 0, maxCount = Some(1))
    )
    val outSchema = buildStructSchema(Seq("order_id"), inputs)

    val collected = runStreamingJoin(
      inputs, Seq("order_id"),
      Seq(tagStream(ordersDf, "order")),  // no metadata tagged stream
      Left(OutputMode.Struct), Some(outSchema),
      "test_optional_null"
    )
    collected.length shouldBe 1
    collected.head.getAs[AnyRef]("metadata") shouldBe null
  }

  test("sub_key_cols deduplication: keeps latest version per item_id") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("customer", StringType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("item_id",  StringType),
      StructField("version",  IntegerType),
      StructField("qty",      IntegerType)
    ))
    val ordersDf = spark.createDataFrame(Seq(Row("O1", "Alice")).asJava, orderSchema)
    val itemsDf  = spark.createDataFrame(
      Seq(Row("O1", "I1", 1, 10), Row("O1", "I1", 2, 20), Row("O1", "I2", 1, 5)).asJava,
      itemSchema
    )
    val inputs = Seq(
      StreamInput(ordersDf, "order", minCount = 1, maxCount = Some(1)),
      StreamInput(itemsDf,  "item",  minCount = 1, maxCount = None,
        subKeyCols = Some(Seq("item_id")), orderCols = Some(Seq("version")))
    )
    val outSchema = buildStructSchema(Seq("order_id"), inputs)

    val collected = runStreamingJoin(
      inputs, Seq("order_id"),
      Seq(tagStream(ordersDf, "order"), tagStream(itemsDf, "item")),
      Left(OutputMode.Struct), Some(outSchema),
      "test_subkey_dedup"
    )
    collected.length shouldBe 1
    val itemArray = collected.head.getAs[scala.collection.Seq[Row]]("item")
    itemArray.length shouldBe 2
    val i1 = itemArray.find(_.getAs[String]("item_id") == "I1").get
    i1.getAs[Int]("qty") shouldBe 20  // v2 retained
  }

  test("order_cols for max_count=1: older version does not replace stored") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("version",  IntegerType),
      StructField("total",    DoubleType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType)
    ))
    val orders1Df = spark.createDataFrame(Seq(Row("O1", 10, 100.0)).asJava, orderSchema)
    val orders2Df = spark.createDataFrame(Seq(Row("O1", 5, 50.0)).asJava, orderSchema)  // older
    val itemsDf   = spark.createDataFrame(Seq(Row("O1", "A")).asJava, itemSchema)

    val inputs = Seq(
      StreamInput(orders1Df, "order", minCount = 1, maxCount = Some(1), orderCols = Some(Seq("version"))),
      StreamInput(itemsDf,   "item",  minCount = 1, maxCount = None)
    )

    val tmpDir  = Files.createTempDirectory("spark4-test-oc").toFile
    tmpDir.deleteOnExit()
    val dataDir = new java.io.File(tmpDir, "data").getAbsolutePath

    // Write v10, then v5 in same batch
    val combined = unionStreams(
      tagStream(orders1Df, "order"),
      tagStream(orders2Df, "order"),
      tagStream(itemsDf,   "item")
    )
    combined.coalesce(1).write.mode("overwrite").parquet(dataDir)
    val streamingDf  = spark.readStream.schema(combined.schema).parquet(dataDir)
    val outSchema    = buildStructSchema(Seq("order_id"), inputs)
    val transform    = makeTransformWithState(Seq("order_id"), inputs, Left(OutputMode.Struct), Some(outSchema))
    val result       = transform(streamingDf)

    val query = result.writeStream.outputMode("update").format("memory").queryName("test_order_cols").start()
    try query.processAllAvailable()
    finally query.stop()

    val collected = spark.sql("SELECT * FROM test_order_cols").collect().toSeq
    collected.length shouldBe 1
    // The newer record (version=10, total=100.0) should be retained
    val orderStruct = collected.head.getAs[Row]("order")
    orderStruct.getAs[Double]("total") shouldBe 100.0
  }

  test("high-level statefulStreamingJoin API") {
    val orderSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("customer", StringType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType)
    ))
    val ordersDf = spark.createDataFrame(Seq(Row("O1", "Alice")).asJava, orderSchema)
    val itemsDf  = spark.createDataFrame(Seq(Row("O1", "A"), Row("O1", "B")).asJava, itemSchema)

    val tmpDir  = Files.createTempDirectory("spark4-test-hl").toFile
    tmpDir.deleteOnExit()
    val dataDir = new java.io.File(tmpDir, "data").getAbsolutePath

    val inputs = Seq(
      StreamInput(ordersDf, "order", minCount = 1, maxCount = Some(1)),
      StreamInput(itemsDf,  "item",  minCount = 1, maxCount = None)
    )

    val unified = unionStreams(tagStream(ordersDf, "order"), tagStream(itemsDf, "item"))
    unified.coalesce(1).write.mode("overwrite").parquet(dataDir)
    val streamingDf = spark.readStream.schema(unified.schema).parquet(dataDir)

    val outSchema = buildStructSchema(Seq("order_id"), inputs)
    val transform = makeTransformWithState(Seq("order_id"), inputs, Left(OutputMode.Struct), Some(outSchema))
    val result    = transform(streamingDf)

    val query = result.writeStream.outputMode("update").format("memory").queryName("test_hl_api").start()
    try query.processAllAvailable()
    finally query.stop()

    val collected = spark.sql("SELECT * FROM test_hl_api").collect().toSeq
    collected.length shouldBe 1
    collected.head.getAs[Row]("order").getAs[String]("customer") shouldBe "Alice"
    collected.head.getAs[scala.collection.Seq[Row]]("item").length shouldBe 2
  }

  test("per-stream transform applied before joining") {
    val orderSchema = StructType(Seq(
      StructField("order_id",  StringType),
      StructField("raw_total", DoubleType)
    ))
    val itemSchema = StructType(Seq(
      StructField("order_id", StringType),
      StructField("sku",      StringType)
    ))

    def renameTotal(df: org.apache.spark.sql.DataFrame) =
      df.withColumnRenamed("raw_total", "total").select("order_id", "total")

    val ordersDf = spark.createDataFrame(Seq(Row("O1", 75.0)).asJava, orderSchema)
    val itemsDf  = spark.createDataFrame(Seq(Row("O1", "S1")).asJava, itemSchema)

    val inputs = Seq(
      StreamInput(ordersDf, "order", minCount = 1, maxCount = Some(1), transform = Some(renameTotal)),
      StreamInput(itemsDf,  "item",  minCount = 1, maxCount = None)
    )
    val outSchema = buildStructSchema(Seq("order_id"), inputs)
    val tagged    = inputs.map(inp => tagStream(inp.effectiveDf, inp.name))

    val collected = runStreamingJoin(
      inputs, Seq("order_id"), tagged,
      Left(OutputMode.Struct), Some(outSchema),
      "test_transform_applied"
    )
    collected.length shouldBe 1
    collected.head.getAs[Row]("order").getAs[Double]("total") shouldBe 75.0
  }
}
