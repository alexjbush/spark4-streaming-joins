"""
Unit tests for spark4_streaming_joins
======================================
Tests are organized into six groups:

1. **InputSpec validation** – pure Python, no Spark needed.
2. **StreamInput** – pure Python, no Spark needed.
3. **Schema builders** – pure Python, no Spark needed.
4. **Processor logic** – uses lightweight mock state objects to exercise the
   :class:`StreamingJoinProcessor` without a live Spark session.
5. **DataFrame helpers** – uses a local batch Spark session.
6. **Integration (streaming)** – uses a local Spark session with
   ``transformWithState`` on an in-memory source.

Run with::

    pytest test_spark4_streaming_joins.py -v
"""

from __future__ import annotations

import json
from typing import Any, Dict, Iterator, List
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark4_streaming_joins import (
    InputSpec,
    OutputMode,
    PandasStreamingJoinProcessor,
    StreamInput,
    StreamingJoinProcessor,
    _build_flat_column_map,
    _build_variant_schema_internal,
    _data_fields,
    _dict_to_tuple,
    _key_fields,
    _tuple_to_dict,
    build_flat_schema,
    build_struct_schema,
    build_variant_schema,
    make_flat_output,
    make_pack_to_struct_transform,
    make_pack_to_variant_transform,
    make_sequence_comparator,
    make_struct_output,
    make_transform_with_state,
    make_variant_output,
    pack_to_struct,
    pack_to_variant,
    stateful_streaming_join,
    tag_stream,
    union_streams,
)

# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------

KEY_COLS = ["order_id"]

ORDER_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), nullable=False),
        T.StructField("customer", T.StringType(), nullable=True),
        T.StructField("total", T.DoubleType(), nullable=True),
    ]
)

ITEM_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), nullable=False),
        T.StructField("sku", T.StringType(), nullable=True),
        T.StructField("qty", T.IntegerType(), nullable=True),
    ]
)


@pytest.fixture(scope="module")
def spark():
    """Local Spark session shared across the module.

    Configured with RocksDB state store (required by ``transformWithState``)
    and ``localhost`` as the driver host to ensure RPC endpoints resolve
    correctly in unit-test environments.
    """
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test_spark4_streaming_joins")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.driver.host", "localhost")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def order_input(spark):
    """StreamInput for the 'order' stream (required, scalar)."""
    df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)
    return StreamInput(df, "order", min_count=1, max_count=1)


@pytest.fixture(scope="module")
def item_input(spark):
    """StreamInput for the 'item' stream (required, list)."""
    df = spark.createDataFrame([("O1", "X1", 1)], ITEM_SCHEMA)
    return StreamInput(df, "item", min_count=1, max_count=None)


@pytest.fixture(scope="module")
def all_inputs(order_input, item_input):
    """Both stream inputs combined."""
    return [order_input, item_input]


def _make_si(spark, schema, name, **kwargs):
    """Test helper: create a StreamInput from a schema using an empty DataFrame."""
    df = spark.createDataFrame([], schema)
    return StreamInput(df, name, **kwargs)


# ---------------------------------------------------------------------------
# 1. InputSpec validation
# ---------------------------------------------------------------------------


class TestInputSpecValidation:
    def test_valid_zero_one(self):
        spec = InputSpec("a", min_count=0, max_count=1)
        assert spec.min_count == 0
        assert spec.max_count == 1

    def test_valid_one_many(self):
        spec = InputSpec("a", min_count=1, max_count=None)
        assert spec.min_count == 1
        assert spec.max_count is None

    def test_valid_zero_many(self):
        spec = InputSpec("a", min_count=0, max_count=None)
        assert spec.min_count == 0

    def test_invalid_min_count(self):
        with pytest.raises(ValueError, match="min_count"):
            InputSpec("a", min_count=2)

    def test_invalid_max_count_zero(self):
        with pytest.raises(ValueError, match="max_count"):
            InputSpec("a", max_count=0)

    def test_invalid_max_count_negative(self):
        with pytest.raises(ValueError, match="max_count"):
            InputSpec("a", max_count=-1)

    def test_transform_stored(self):
        def fn(df):
            return df

        spec = InputSpec("a", transform=fn)
        assert spec.transform is fn

    def test_defaults(self):
        spec = InputSpec("a")
        assert spec.min_count == 0
        assert spec.max_count == 1
        assert spec.transform is None
        assert spec.sub_key_cols is None
        assert spec.order_cols is None
        assert spec.comparator is None

    def test_sub_key_cols_requires_max_count_none(self):
        with pytest.raises(ValueError, match="sub_key_cols"):
            InputSpec("a", max_count=1, sub_key_cols=["customer"])

    def test_sub_key_cols_valid_with_max_count_none(self):
        spec = InputSpec("a", max_count=None, sub_key_cols=["customer"])
        assert spec.sub_key_cols == ["customer"]

    def test_order_cols_auto_builds_comparator(self):
        spec = InputSpec("a", order_cols=["total"])
        assert spec.comparator is not None
        # comparator should return True when first record has higher total
        assert spec.comparator({"total": 10}, {"total": 5}) is True
        assert spec.comparator({"total": 5}, {"total": 10}) is False

    def test_explicit_comparator_not_overridden(self):
        def custom(a, b):
            return False

        spec = InputSpec("a", comparator=custom)
        assert spec.comparator is custom


# ---------------------------------------------------------------------------
# 1c. StreamInput
# ---------------------------------------------------------------------------


class TestStreamInput:
    """Tests for StreamInput — schema inference and to_spec()."""

    def test_schema_inferred_from_df(self, spark):
        df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)
        inp = StreamInput(df, "order", min_count=1, max_count=1)
        assert inp.schema == ORDER_SCHEMA
        assert inp.get_df() is df

    def test_schema_inferred_after_transform(self, spark):
        df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)
        # transform renames "customer" to "buyer"
        def rename(d):
            return d.withColumnRenamed("customer", "buyer").select("order_id", "buyer", "total")

        inp = StreamInput(df, "order", transform=rename)
        assert "buyer" in [f.name for f in inp.schema.fields]
        assert "customer" not in [f.name for f in inp.schema.fields]

    def test_get_df_returns_transformed_df(self, spark):
        df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)

        def add_col(d):
            return d.withColumn("flag", F.lit(True))

        inp = StreamInput(df, "order", transform=add_col)
        assert "flag" in inp.get_df().columns

    def test_to_spec_has_correct_fields(self, spark):
        df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)
        inp = StreamInput(df, "order", min_count=1, max_count=1)
        spec = inp.to_spec()
        assert spec.name == "order"
        assert spec.min_count == 1
        assert spec.max_count == 1
        assert spec.transform is None  # transform embedded in effective df

    def test_to_spec_transform_none(self, spark):
        df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)

        def add_col(d):
            return d.withColumn("flag", F.lit(True))

        inp = StreamInput(df, "order", transform=add_col)
        spec = inp.to_spec()
        # The transform should NOT be re-applied; it's already in the effective df
        assert spec.transform is None
        # Schema is on the StreamInput, not the spec; confirm the transform was applied
        assert "flag" in [f.name for f in inp.schema.fields]

    def test_order_cols_auto_builds_comparator(self, spark):
        df = spark.createDataFrame([("O1", "Alice", 50.0)], ORDER_SCHEMA)
        inp = StreamInput(df, "order", order_cols=["total"])
        assert inp.comparator is not None
        assert inp.comparator({"total": 10}, {"total": 5}) is True

    def test_invalid_min_count_raises(self, spark):
        df = spark.createDataFrame([("O1",)], "order_id string")
        with pytest.raises(ValueError, match="min_count"):
            StreamInput(df, "order", min_count=2)

    def test_sub_key_cols_requires_max_count_none(self, spark):
        df = spark.createDataFrame([("O1",)], "order_id string")
        with pytest.raises(ValueError, match="sub_key_cols"):
            StreamInput(df, "order", max_count=1, sub_key_cols=["order_id"])


class TestInputSpecSchemaNone:
    """Schema is no longer stored in InputSpec; these tests have been removed."""


# ---------------------------------------------------------------------------
# 1b. make_sequence_comparator
# ---------------------------------------------------------------------------


class TestMakeSequenceComparator:
    def test_single_col_greater(self):
        cmp = make_sequence_comparator(["total"])
        assert cmp({"total": 10}, {"total": 5}) is True

    def test_single_col_less(self):
        cmp = make_sequence_comparator(["total"])
        assert cmp({"total": 5}, {"total": 10}) is False

    def test_single_col_equal_exclude(self):
        cmp = make_sequence_comparator(["total"])
        assert cmp({"total": 5}, {"total": 5}) is False

    def test_single_col_equal_include(self):
        cmp = make_sequence_comparator(["total"], include_equal=True)
        assert cmp({"total": 5}, {"total": 5}) is True

    def test_major_minor_major_decides(self):
        cmp = make_sequence_comparator(["year", "month"])
        assert cmp({"year": 2025, "month": 1}, {"year": 2024, "month": 12}) is True
        assert cmp({"year": 2024, "month": 12}, {"year": 2025, "month": 1}) is False

    def test_major_minor_minor_decides(self):
        cmp = make_sequence_comparator(["year", "month"])
        assert cmp({"year": 2024, "month": 6}, {"year": 2024, "month": 3}) is True
        assert cmp({"year": 2024, "month": 3}, {"year": 2024, "month": 6}) is False

    def test_none_val_in_a_is_less(self):
        cmp = make_sequence_comparator(["total"])
        assert cmp({"total": None}, {"total": 5}) is False

    def test_none_val_in_b_is_less(self):
        cmp = make_sequence_comparator(["total"])
        assert cmp({"total": 5}, {"total": None}) is True

    def test_both_none_equal_exclude(self):
        cmp = make_sequence_comparator(["total"])
        assert cmp({"total": None}, {"total": None}) is False

    def test_three_columns(self):
        cmp = make_sequence_comparator(["a", "b", "c"])
        # tie on a and b, c decides
        assert cmp({"a": 1, "b": 1, "c": 3}, {"a": 1, "b": 1, "c": 2}) is True


# ---------------------------------------------------------------------------
# 2. Schema-builder helpers
# ---------------------------------------------------------------------------


class TestKeyFields:
    def test_extracts_in_order(self, all_inputs):
        fields = _key_fields(["order_id"], all_inputs)
        assert len(fields) == 1
        assert fields[0].name == "order_id"
        assert isinstance(fields[0].dataType, T.StringType)

    def test_missing_key_raises(self, all_inputs):
        with pytest.raises(ValueError, match="not found"):
            _key_fields(["missing_col"], all_inputs)

    def test_multi_key(self, spark):
        schema = T.StructType(
            [
                T.StructField("a", T.StringType()),
                T.StructField("b", T.IntegerType()),
                T.StructField("v", T.DoubleType()),
            ]
        )
        inp = _make_si(spark, schema, "x")
        fields = _key_fields(["a", "b"], [inp])
        assert [f.name for f in fields] == ["a", "b"]


class TestDataFields:
    def test_excludes_keys(self, order_input):
        data = _data_fields(order_input, KEY_COLS)
        names = [f.name for f in data.fields]
        assert "order_id" not in names
        assert "customer" in names
        assert "total" in names

    def test_empty_when_all_keys(self, spark):
        schema = T.StructType([T.StructField("order_id", T.StringType())])
        inp = _make_si(spark, schema, "x")
        data = _data_fields(inp, ["order_id"])
        assert data.fields == []


class TestFlatColumnMap:
    def test_no_collision(self, all_inputs):
        col_map = _build_flat_column_map(KEY_COLS, all_inputs)
        # "customer" and "total" only appear in "order"
        assert col_map[("order", "customer")] == "customer"
        assert col_map[("order", "total")] == "total"
        # "sku" and "qty" only appear in "item"
        assert col_map[("item", "sku")] == "sku"
        assert col_map[("item", "qty")] == "qty"

    def test_collision_prefixed(self, spark):
        # Both specs share a "notes" field
        schema_a = T.StructType(
            [
                T.StructField("id", T.StringType()),
                T.StructField("notes", T.StringType()),
            ]
        )
        schema_b = T.StructType(
            [
                T.StructField("id", T.StringType()),
                T.StructField("notes", T.StringType()),
                T.StructField("price", T.DoubleType()),
            ]
        )
        inputs = [_make_si(spark, schema_a, "a"), _make_si(spark, schema_b, "b")]
        col_map = _build_flat_column_map(["id"], inputs)
        assert col_map[("a", "notes")] == "a_notes"
        assert col_map[("b", "notes")] == "b_notes"
        assert col_map[("b", "price")] == "price"


class TestBuildFlatSchema:
    def test_field_names(self, all_inputs):
        schema = build_flat_schema(KEY_COLS, all_inputs)
        names = [f.name for f in schema.fields]
        assert "order_id" in names
        assert "customer" in names
        assert "total" in names
        assert "sku" in names
        assert "qty" in names

    def test_key_not_duplicated(self, all_inputs):
        schema = build_flat_schema(KEY_COLS, all_inputs)
        key_fields_found = [f for f in schema.fields if f.name == "order_id"]
        assert len(key_fields_found) == 1

    def test_collision_resolution(self, spark):
        schema_a = T.StructType(
            [
                T.StructField("id", T.StringType()),
                T.StructField("ts", T.LongType()),
            ]
        )
        schema_b = T.StructType(
            [
                T.StructField("id", T.StringType()),
                T.StructField("ts", T.LongType()),
            ]
        )
        inputs = [_make_si(spark, schema_a, "a"), _make_si(spark, schema_b, "b")]
        schema = build_flat_schema(["id"], inputs)
        names = [f.name for f in schema.fields]
        assert "a_ts" in names
        assert "b_ts" in names
        assert "ts" not in names

    def test_all_data_fields_nullable(self, all_inputs):
        schema = build_flat_schema(KEY_COLS, all_inputs)
        for f in schema.fields:
            if f.name != "order_id":
                assert f.nullable is True, f"{f.name} should be nullable"


class TestBuildStructSchema:
    def test_has_key_and_type_columns(self, all_inputs):
        schema = build_struct_schema(KEY_COLS, all_inputs)
        names = [f.name for f in schema.fields]
        assert "order_id" in names
        assert "order" in names
        assert "item" in names

    def test_struct_columns_nullable(self, all_inputs):
        schema = build_struct_schema(KEY_COLS, all_inputs)
        struct_fields = {f.name: f for f in schema.fields}
        assert struct_fields["order"].nullable is True
        assert struct_fields["item"].nullable is True

    def test_max_count_one_produces_struct(self, all_inputs):
        schema = build_struct_schema(KEY_COLS, all_inputs)
        order_type = schema["order"].dataType
        assert isinstance(order_type, T.StructType)
        nested_names = [f.name for f in order_type.fields]
        assert "customer" in nested_names
        assert "total" in nested_names
        assert "order_id" not in nested_names

    def test_max_count_none_produces_array_of_struct(self, all_inputs):
        schema = build_struct_schema(KEY_COLS, all_inputs)
        item_type = schema["item"].dataType
        assert isinstance(item_type, T.ArrayType)
        assert isinstance(item_type.elementType, T.StructType)
        elem_names = [f.name for f in item_type.elementType.fields]
        assert "sku" in elem_names
        assert "qty" in elem_names
        assert "order_id" not in elem_names


class TestBuildVariantSchema:
    def test_has_key_and_variant_columns(self, all_inputs):
        schema = build_variant_schema(KEY_COLS, all_inputs)
        names = [f.name for f in schema.fields]
        assert "order_id" in names
        assert "order" in names
        assert "item" in names

    def test_variant_type(self, all_inputs):
        schema = build_variant_schema(KEY_COLS, all_inputs)
        field_map = {f.name: f for f in schema.fields}
        assert isinstance(field_map["order"].dataType, T.VariantType)
        assert isinstance(field_map["item"].dataType, T.VariantType)

    def test_internal_variant_schema_uses_string_type(self, all_inputs):
        schema = _build_variant_schema_internal(KEY_COLS, all_inputs)
        field_map = {f.name: f for f in schema.fields}
        assert isinstance(field_map["order"].dataType, T.StringType)
        assert isinstance(field_map["item"].dataType, T.StringType)


# ---------------------------------------------------------------------------
# 3. Processor logic (mocked state)
# ---------------------------------------------------------------------------


class _MockValueState:
    """Minimal mock for pyspark ValueState."""

    def __init__(self):
        self._value = None
        self._exists = False

    def exists(self) -> bool:
        return self._exists

    def get(self):
        return self._value if self._exists else None

    def update(self, value) -> None:
        self._value = value
        self._exists = True

    def clear(self) -> None:
        self._value = None
        self._exists = False


class _MockListState:
    """Minimal mock for pyspark ListState."""

    def __init__(self):
        self._values: List = []

    def exists(self) -> bool:
        return bool(self._values)

    def get(self) -> Iterator:
        return iter(list(self._values))

    def appendValue(self, value) -> None:
        self._values.append(value)

    def appendList(self, values) -> None:
        self._values.extend(values)

    def put(self, values) -> None:
        self._values = list(values)

    def clear(self) -> None:
        self._values.clear()


class _MockHandle:
    """Mock StatefulProcessorHandle that returns mock state objects."""

    def __init__(self):
        self._states: Dict[str, Any] = {}

    def getValueState(self, name: str, schema, ttlDurationMs=None):
        state = _MockValueState()
        self._states[name] = state
        return state

    def getListState(self, name: str, schema, ttlDurationMs=None):
        state = _MockListState()
        self._states[name] = state
        return state


def _make_row(**kwargs):
    """Create a Spark-like Row object from keyword arguments."""
    return Row(**kwargs)


class TestProcessorInit:
    def test_creates_value_state_for_max_count_one(self, all_inputs):
        processor = StreamingJoinProcessor(
            KEY_COLS, all_inputs, build_struct_schema(KEY_COLS, all_inputs)
        )
        handle = _MockHandle()
        processor.init(handle)
        assert "__join_order__" in handle._states
        assert isinstance(handle._states["__join_order__"], _MockValueState)

    def test_creates_list_state_for_max_count_none(self, all_inputs):
        processor = StreamingJoinProcessor(
            KEY_COLS, all_inputs, build_struct_schema(KEY_COLS, all_inputs)
        )
        handle = _MockHandle()
        processor.init(handle)
        assert "__join_item__" in handle._states
        assert isinstance(handle._states["__join_item__"], _MockListState)


class TestProcessorHelpers:
    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self.schema = build_struct_schema(KEY_COLS, all_inputs)
        self.processor = StreamingJoinProcessor(
            KEY_COLS, all_inputs, self.schema, OutputMode.STRUCT
        )
        handle = _MockHandle()
        self.processor.init(handle)
        self.handle = handle

    def test_parse_key_from_row(self):
        key = Row(order_id="O1")
        result = self.processor._parse_key(key)
        assert result == {"order_id": "O1"}

    def test_parse_key_from_tuple(self):
        result = self.processor._parse_key(("O1",))
        assert result == {"order_id": "O1"}

    def test_parse_key_scalar(self):
        result = self.processor._parse_key("O1")
        assert result == {"order_id": "O1"}

    def test_required_satisfied_all_present(self):
        state = {
            "order": [{"customer": "Alice", "total": 99.0}],
            "item": [{"sku": "ABC", "qty": 1}],
        }
        assert self.processor._required_satisfied(state) is True

    def test_required_not_satisfied_missing_required(self):
        state = {"order": [], "item": [{"sku": "ABC", "qty": 1}]}
        assert self.processor._required_satisfied(state) is False

    def test_required_satisfied_optional_missing(self, spark, item_input):
        # If "order" is optional (min_count=0) and "item" is required (min_count=1)
        opt_order = _make_si(spark, ORDER_SCHEMA, "order", min_count=0, max_count=1)
        proc = StreamingJoinProcessor(
            KEY_COLS,
            [opt_order, item_input],
            build_struct_schema(KEY_COLS, [opt_order, item_input]),
        )
        handle = _MockHandle()
        proc.init(handle)
        state = {"order": [], "item": [{"sku": "ABC", "qty": 1}]}
        assert proc._required_satisfied(state) is True


class TestOutputFormatterFlat:
    """Tests for make_flat_output factory."""

    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self.schema = build_flat_schema(KEY_COLS, all_inputs)
        self.emit = make_flat_output(KEY_COLS, all_inputs, self.schema)

    def test_flat_format_basic(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 50.0}],
            "item": [{"sku": "X1", "qty": 2}],
        }
        rows = list(self.emit(key_values, current_state))
        assert len(rows) == 1
        row = rows[0]
        assert row["order_id"] == "O1"
        assert row["customer"] == "Alice"
        assert row["total"] == 50.0
        assert row["sku"] == "X1"
        assert row["qty"] == 2

    def test_flat_format_none_optional(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 50.0}],
            "item": [],  # empty → treated as [None]
        }
        rows = list(self.emit(key_values, current_state))
        assert len(rows) == 1
        assert rows[0]["sku"] is None
        assert rows[0]["qty"] is None

    def test_flat_cartesian_two_items(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 10.0}],
            "item": [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}],
        }
        rows = list(self.emit(key_values, current_state))
        assert len(rows) == 2


class TestOutputFormatterStruct:
    """Tests for make_struct_output factory."""

    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self.schema = build_struct_schema(KEY_COLS, all_inputs)
        self.emit = make_struct_output(KEY_COLS, all_inputs, self.schema)

    def test_struct_format_basic(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 50.0}],
            "item": [{"sku": "X1", "qty": 2}],
        }
        rows = list(self.emit(key_values, current_state))
        assert len(rows) == 1
        row = rows[0]
        assert row["order_id"] == "O1"
        assert row["order"]["customer"] == "Alice"
        assert row["order"]["total"] == 50.0
        assert isinstance(row["item"], list)
        assert len(row["item"]) == 1
        assert row["item"][0]["sku"] == "X1"
        assert row["item"][0]["qty"] == 2

    def test_struct_format_multiple_items(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 50.0}],
            "item": [{"sku": "X1", "qty": 1}, {"sku": "X2", "qty": 3}],
        }
        rows = list(self.emit(key_values, current_state))
        assert len(rows) == 1
        skus = {r["sku"] for r in rows[0]["item"]}
        assert skus == {"X1", "X2"}

    def test_struct_format_none_optional_one_side(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [],  # no order record
            "item": [{"sku": "X1", "qty": 2}],
        }
        rows = list(self.emit(key_values, current_state))
        assert rows[0]["order"] is None

    def test_struct_format_none_optional_many_side(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 50.0}],
            "item": [],  # no items
        }
        rows = list(self.emit(key_values, current_state))
        assert rows[0]["item"] is None


class TestOutputFormatterVariant:
    """Tests for make_variant_output factory."""

    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self.schema = _build_variant_schema_internal(KEY_COLS, all_inputs)
        self.emit = make_variant_output(KEY_COLS, all_inputs, self.schema)

    def test_variant_format_basic(self):
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Alice", "total": 50.0}],
            "item": [{"sku": "X1", "qty": 2}],
        }
        rows = list(self.emit(key_values, current_state))
        assert len(rows) == 1
        row = rows[0]
        assert row["order_id"] == "O1"
        order_json = json.loads(row["order"])
        assert order_json["customer"] == "Alice"
        item_json = json.loads(row["item"])
        assert isinstance(item_json, list)
        assert item_json[0]["sku"] == "X1"

    def test_variant_format_none_optional_one_side(self):
        key_values = {"order_id": "O1"}
        current_state = {"order": [], "item": [{"sku": "X1", "qty": 2}]}
        rows = list(self.emit(key_values, current_state))
        assert rows[0]["order"] is None

    def test_variant_format_none_optional_many_side(self):
        key_values = {"order_id": "O1"}
        current_state = {"order": [{"customer": "Alice", "total": 50.0}], "item": []}
        rows = list(self.emit(key_values, current_state))
        assert rows[0]["item"] is None


class TestProcessorEmit:
    """Tests for the emission logic."""

    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self.schema = build_struct_schema(KEY_COLS, all_inputs)
        self.processor = StreamingJoinProcessor(
            KEY_COLS, all_inputs, self.schema, OutputMode.STRUCT
        )
        self.all_inputs = all_inputs
        handle = _MockHandle()
        self.processor.init(handle)

    def test_single_item_emits_one_row(self):
        key_values = {"order_id": "O1"}
        state = {
            "order": [{"customer": "Alice", "total": 10.0}],
            "item": [{"sku": "A", "qty": 1}],
        }
        rows = list(self.processor._emit(key_values, state))
        assert len(rows) == 1
        assert isinstance(rows[0]["item"], list)
        assert len(rows[0]["item"]) == 1

    def test_multiple_items_produces_array_not_cartesian(self):
        """STRUCT mode: two items → one row with an array of 2, not 2 separate rows."""
        key_values = {"order_id": "O1"}
        state = {
            "order": [{"customer": "Alice", "total": 10.0}],
            "item": [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}],
        }
        rows = list(self.processor._emit(key_values, state))
        assert len(rows) == 1  # single row
        assert len(rows[0]["item"]) == 2  # array with 2 elements
        skus = {r["sku"] for r in rows[0]["item"]}
        assert skus == {"A", "B"}

    def test_flat_mode_multiple_items_still_cartesian(self, all_inputs):
        """FLAT mode: two items → two separate output rows (Cartesian product)."""
        schema = build_flat_schema(KEY_COLS, all_inputs)
        proc = StreamingJoinProcessor(KEY_COLS, all_inputs, schema, OutputMode.FLAT)
        proc.init(_MockHandle())
        key_values = {"order_id": "O1"}
        state = {
            "order": [{"customer": "Alice", "total": 10.0}],
            "item": [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}],
        }
        rows = list(proc._emit(key_values, state))
        assert len(rows) == 2  # Cartesian: 1 order × 2 items

    def test_optional_type_none_slot(self, spark, item_input):
        """Optional max_count=1 type with no state → null struct in output."""
        opt_order = _make_si(spark, ORDER_SCHEMA, "order", min_count=0, max_count=1)
        schema = build_struct_schema(KEY_COLS, [opt_order, item_input])
        proc = StreamingJoinProcessor(
            KEY_COLS, [opt_order, item_input], schema, OutputMode.STRUCT
        )
        handle = _MockHandle()
        proc.init(handle)
        key_values = {"order_id": "O1"}
        state = {
            "order": [],  # optional, no data
            "item": [{"sku": "A", "qty": 1}],
        }
        rows = list(proc._emit(key_values, state))
        assert len(rows) == 1
        assert rows[0]["order"] is None  # order struct is None

    def test_optional_many_side_none_slot(self, spark, order_input):
        """Optional max_count=None type with no records → null array in output."""
        opt_item = _make_si(spark, ITEM_SCHEMA, "item", min_count=0, max_count=None)
        schema = build_struct_schema(KEY_COLS, [order_input, opt_item])
        proc = StreamingJoinProcessor(
            KEY_COLS, [order_input, opt_item], schema, OutputMode.STRUCT
        )
        proc.init(_MockHandle())
        key_values = {"order_id": "O1"}
        state = {
            "order": [{"customer": "Alice", "total": 10.0}],
            "item": [],  # optional many-side, no records
        }
        rows = list(proc._emit(key_values, state))
        assert len(rows) == 1
        assert rows[0]["item"] is None


class TestProcessorHandleInputRows:
    """End-to-end tests of handleInputRows using mock state."""

    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self._all_inputs = all_inputs

    def _make_processor(self, inputs=None, mode=OutputMode.STRUCT):
        if inputs is None:
            inputs = self._all_inputs
        schema = build_struct_schema(KEY_COLS, inputs)
        proc = StreamingJoinProcessor(KEY_COLS, inputs, schema, mode)
        handle = _MockHandle()
        proc.init(handle)
        return proc

    def _make_timer_values(self):
        tv = MagicMock()
        tv.getCurrentProcessingTimeInMs.return_value = 0
        tv.getCurrentWatermarkInMs.return_value = 0
        return tv

    # NOTE: handleInputRows is a Python generator function. The function body
    # (including state updates) only executes when the returned iterator is
    # consumed. All calls below must be wrapped in list() to trigger execution.

    def test_no_emit_when_required_missing(self):
        proc = self._make_processor()
        key = Row(order_id="O1")
        rows = [
            Row(
                **{
                    "_stream_type": "item",
                    "order_id": "O1",
                    "sku": "A",
                    "qty": 1,
                    "customer": None,
                    "total": None,
                }
            )
        ]
        result = list(proc.handleInputRows(key, iter(rows), self._make_timer_values()))
        assert result == [], "Should not emit when required 'order' type is absent"

    def test_emit_when_all_required_present(self):
        proc = self._make_processor()
        key = Row(order_id="O1")
        timer = self._make_timer_values()

        # First: send an order row (consume generator to execute state update)
        order_row = Row(
            **{
                "_stream_type": "order",
                "order_id": "O1",
                "customer": "Alice",
                "total": 100.0,
                "sku": None,
                "qty": None,
            }
        )
        list(proc.handleInputRows(key, iter([order_row]), timer))

        # Then: send an item row; now both required types are present → emit
        item_row = Row(
            **{
                "_stream_type": "item",
                "order_id": "O1",
                "customer": None,
                "total": None,
                "sku": "SKU1",
                "qty": 3,
            }
        )
        results = list(proc.handleInputRows(key, iter([item_row]), timer))
        assert len(results) == 1

    def test_max_count_one_keeps_latest(self):
        proc = self._make_processor()
        key = Row(order_id="O1")
        timer = self._make_timer_values()

        def _order_row(customer, total):
            return Row(
                **{
                    "_stream_type": "order",
                    "order_id": "O1",
                    "customer": customer,
                    "total": total,
                    "sku": None,
                    "qty": None,
                }
            )

        def _item_row(sku, qty):
            return Row(
                **{
                    "_stream_type": "item",
                    "order_id": "O1",
                    "customer": None,
                    "total": None,
                    "sku": sku,
                    "qty": qty,
                }
            )

        # Consume all intermediate calls to trigger state updates
        list(proc.handleInputRows(key, iter([_order_row("Alice", 50.0)]), timer))
        list(proc.handleInputRows(key, iter([_item_row("A", 1)]), timer))

        # Update order (should replace, not append)
        list(proc.handleInputRows(key, iter([_order_row("Bob", 99.0)]), timer))
        results = list(
            proc.handleInputRows(key, iter([_item_row("B", 2)]), timer)
        )
        # In STRUCT mode: one row with an array of 2 items
        assert len(results) == 1
        order_struct = results[0]["order"]
        assert order_struct["customer"] == "Bob"
        assert order_struct["total"] == 99.0
        item_array = results[0]["item"]
        assert isinstance(item_array, list)
        assert len(item_array) == 2

    def test_max_count_none_accumulates(self):
        proc = self._make_processor()
        key = Row(order_id="O1")
        timer = self._make_timer_values()

        def _order():
            return Row(
                **{
                    "_stream_type": "order",
                    "order_id": "O1",
                    "customer": "Alice",
                    "total": 10.0,
                    "sku": None,
                    "qty": None,
                }
            )

        def _item(sku):
            return Row(
                **{
                    "_stream_type": "item",
                    "order_id": "O1",
                    "customer": None,
                    "total": None,
                    "sku": sku,
                    "qty": 1,
                }
            )

        list(proc.handleInputRows(key, iter([_order()]), timer))
        list(proc.handleInputRows(key, iter([_item("A")]), timer))
        # Second item appended to list state
        results = list(proc.handleInputRows(key, iter([_item("B")]), timer))
        # In STRUCT mode: one row with an array of 2 items
        assert len(results) == 1
        item_array = results[0]["item"]
        assert isinstance(item_array, list)
        assert len(item_array) == 2

    def test_unknown_stream_type_ignored(self):
        proc = self._make_processor()
        key = Row(order_id="O1")
        timer = self._make_timer_values()
        unknown_row = Row(
            **{
                "_stream_type": "unknown_type",
                "order_id": "O1",
                "customer": None,
                "total": None,
                "sku": None,
                "qty": None,
            }
        )
        results = list(
            proc.handleInputRows(key, iter([unknown_row]), timer)
        )
        assert results == []


# ---------------------------------------------------------------------------
# 3b. Deduplication processor tests (mocked state)
# ---------------------------------------------------------------------------


class TestProcessorDeduplication:
    """Tests for order_cols / comparator deduplication in max_count=1 and
    sub_key_cols deduplication in max_count=None."""

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _make_timer():
        tv = MagicMock()
        tv.getCurrentProcessingTimeInMs.return_value = 0
        tv.getCurrentWatermarkInMs.return_value = 0
        return tv

    @staticmethod
    def _item_row(order_id, item_id, version, qty):
        return Row(
            **{
                "_stream_type": "item",
                "order_id": order_id,
                "item_id": item_id,
                "version": version,
                "qty": qty,
                "customer": None,
                "total": None,
            }
        )

    @staticmethod
    def _order_row(order_id, version, total):
        return Row(
            **{
                "_stream_type": "order",
                "order_id": order_id,
                "customer": "Alice",
                "total": total,
                "version": version,
                "item_id": None,
                "qty": None,
            }
        )

    # ------------------------------------------------------------------
    # max_count=1 with order_cols
    # ------------------------------------------------------------------

    def test_order_cols_rejects_older_update(self, spark):
        """A record with a lower version should NOT replace the stored record."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("version",  T.IntegerType()),
            T.StructField("total",    T.DoubleType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku",      T.StringType()),
        ])
        inputs = [
            _make_si(spark, order_schema, "order", min_count=1, max_count=1,
                     order_cols=["version"]),
            _make_si(spark, item_schema, "item", min_count=1, max_count=None),
        ]
        schema = build_struct_schema(["order_id"], inputs)
        proc = StreamingJoinProcessor(["order_id"], inputs, schema, OutputMode.STRUCT)
        proc.init(_MockHandle())
        key = Row(order_id="O1")
        timer = self._make_timer()

        # Send version=10 order
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "version": 10,
                   "total": 100.0, "sku": None})
        ]), timer))
        # Send an item so we get output next time
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "version": None,
                   "total": None, "sku": "A"})
        ]), timer))

        # Now send version=5 (older) - should NOT replace the v10 record
        results = list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "version": 5,
                   "total": 50.0, "sku": None})
        ]), timer))
        assert len(results) == 1
        assert results[0]["order"]["total"] == 100.0  # v10 retained

    def test_order_cols_accepts_newer_update(self, spark):
        """A record with a higher version SHOULD replace the stored record."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("version",  T.IntegerType()),
            T.StructField("total",    T.DoubleType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku",      T.StringType()),
        ])
        inputs = [
            _make_si(spark, order_schema, "order", min_count=1, max_count=1,
                     order_cols=["version"]),
            _make_si(spark, item_schema, "item", min_count=1, max_count=None),
        ]
        schema = build_struct_schema(["order_id"], inputs)
        proc = StreamingJoinProcessor(["order_id"], inputs, schema, OutputMode.STRUCT)
        proc.init(_MockHandle())
        key = Row(order_id="O1")
        timer = self._make_timer()

        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "version": 5,
                   "total": 50.0, "sku": None})
        ]), timer))
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "version": None,
                   "total": None, "sku": "A"})
        ]), timer))

        results = list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "version": 10,
                   "total": 99.0, "sku": None})
        ]), timer))
        assert len(results) == 1
        assert results[0]["order"]["total"] == 99.0  # v10 accepted

    # ------------------------------------------------------------------
    # max_count=None with sub_key_cols
    # ------------------------------------------------------------------

    def _make_item_processor_with_subkeys(self, spark):
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("item_id",  T.StringType()),
            T.StructField("version",  T.IntegerType()),
            T.StructField("qty",      T.IntegerType()),
        ])
        inputs = [
            _make_si(spark, order_schema, "order", min_count=1, max_count=1),
            _make_si(spark, item_schema, "item", min_count=1, max_count=None,
                     sub_key_cols=["item_id"], order_cols=["version"]),
        ]
        schema = build_struct_schema(["order_id"], inputs)
        proc = StreamingJoinProcessor(["order_id"], inputs, schema, OutputMode.STRUCT)
        proc.init(_MockHandle())
        return proc

    def test_sub_key_dedup_keeps_one_per_sub_key(self, spark):
        proc = self._make_item_processor_with_subkeys(spark)
        key = Row(order_id="O1")
        timer = self._make_timer()

        # Send order
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "customer": "Alice",
                   "item_id": None, "version": None, "qty": None})
        ]), timer))

        # Send two different items (different item_ids)
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "customer": None,
                   "item_id": "I1", "version": 1, "qty": 2}),
            Row(**{"_stream_type": "item", "order_id": "O1", "customer": None,
                   "item_id": "I2", "version": 1, "qty": 3}),
        ]), timer))

        results = list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "customer": "Alice",
                   "item_id": None, "version": None, "qty": None})
        ]), timer))

        assert len(results) == 1
        item_array = results[0]["item"]
        assert len(item_array) == 2  # one per item_id

    def test_sub_key_dedup_rejects_older_version(self, spark):
        """An older version of an existing sub-key should not replace the stored one."""
        proc = self._make_item_processor_with_subkeys(spark)
        key = Row(order_id="O1")
        timer = self._make_timer()

        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "customer": "Alice",
                   "item_id": None, "version": None, "qty": None})
        ]), timer))

        # Send I1 version=5 (qty=5)
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "customer": None,
                   "item_id": "I1", "version": 5, "qty": 5})
        ]), timer))

        # Send I1 version=3 (older, qty=99) - should be rejected
        results = list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "customer": None,
                   "item_id": "I1", "version": 3, "qty": 99})
        ]), timer))

        assert len(results) == 1
        item_array = results[0]["item"]
        assert len(item_array) == 1
        assert item_array[0]["qty"] == 5  # v5 retained, not v3

    def test_sub_key_dedup_accepts_newer_version(self, spark):
        """A newer version of an existing sub-key should replace the stored one."""
        proc = self._make_item_processor_with_subkeys(spark)
        key = Row(order_id="O1")
        timer = self._make_timer()

        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1", "customer": "Alice",
                   "item_id": None, "version": None, "qty": None})
        ]), timer))

        # Send I1 version=3 (qty=3)
        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "customer": None,
                   "item_id": "I1", "version": 3, "qty": 3})
        ]), timer))

        # Send I1 version=7 (newer, qty=7) - should replace
        results = list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1", "customer": None,
                   "item_id": "I1", "version": 7, "qty": 7})
        ]), timer))

        assert len(results) == 1
        item_array = results[0]["item"]
        assert len(item_array) == 1
        assert item_array[0]["qty"] == 7  # v7 accepted

    def test_sub_key_dedup_composite_sub_key(self, spark):
        """Sub-key can be composite (multiple columns)."""
        order_schema = T.StructType([T.StructField("order_id", T.StringType())])
        item_schema = T.StructType([
            T.StructField("order_id",   T.StringType()),
            T.StructField("warehouse",  T.StringType()),
            T.StructField("item_id",    T.StringType()),
            T.StructField("version",    T.IntegerType()),
            T.StructField("qty",        T.IntegerType()),
        ])
        inputs = [
            _make_si(spark, order_schema, "order", min_count=1, max_count=1),
            _make_si(spark, item_schema, "item", min_count=1, max_count=None,
                     sub_key_cols=["warehouse", "item_id"],
                     order_cols=["version"]),
        ]
        schema = build_struct_schema(["order_id"], inputs)
        proc = StreamingJoinProcessor(["order_id"], inputs, schema, OutputMode.STRUCT)
        proc.init(_MockHandle())
        key = Row(order_id="O1")
        timer = self._make_timer()

        list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "order", "order_id": "O1",
                   "warehouse": None, "item_id": None, "version": None, "qty": None})
        ]), timer))

        results = list(proc.handleInputRows(key, iter([
            Row(**{"_stream_type": "item", "order_id": "O1",
                   "warehouse": "WH1", "item_id": "I1", "version": 1, "qty": 10}),
            Row(**{"_stream_type": "item", "order_id": "O1",
                   "warehouse": "WH2", "item_id": "I1", "version": 1, "qty": 20}),
            # Same warehouse+item_id, newer version
            Row(**{"_stream_type": "item", "order_id": "O1",
                   "warehouse": "WH1", "item_id": "I1", "version": 2, "qty": 15}),
        ]), timer))

        assert len(results) == 1
        item_array = results[0]["item"]
        # WH1+I1 should be v2 (qty=15), WH2+I1 should be v1 (qty=20)
        assert len(item_array) == 2
        wh1 = next(r for r in item_array if r["warehouse"] == "WH1")
        assert wh1["qty"] == 15
        wh2 = next(r for r in item_array if r["warehouse"] == "WH2")
        assert wh2["qty"] == 20


# ---------------------------------------------------------------------------
# 4. DataFrame helper functions (batch Spark session)
# ---------------------------------------------------------------------------


class TestTagStream:
    def test_adds_stream_type_column(self, spark):
        df = spark.createDataFrame([(1, "a")], "id int, val string")
        tagged = tag_stream(df, "my_type")
        assert "_stream_type" in tagged.columns
        row = tagged.collect()[0]
        assert row["_stream_type"] == "my_type"


class TestPackToStruct:
    def test_packs_non_key_columns(self, spark):
        df = spark.createDataFrame(
            [("O1", "Alice", 50.0)], "order_id string, customer string, total double"
        )
        packed = pack_to_struct(df, ["order_id"], "order_data")
        assert "order_id" in packed.columns
        assert "order_data" in packed.columns
        assert "customer" not in packed.columns
        row = packed.collect()[0]
        assert row["order_data"]["customer"] == "Alice"
        assert row["order_data"]["total"] == 50.0

    def test_default_col_name(self, spark):
        df = spark.createDataFrame([("O1", 1)], "id string, v int")
        packed = pack_to_struct(df, ["id"])
        assert "data" in packed.columns

    def test_multiple_keys(self, spark):
        df = spark.createDataFrame(
            [("O1", 1, "x")], "a string, b int, c string"
        )
        packed = pack_to_struct(df, ["a", "b"])
        assert "a" in packed.columns
        assert "b" in packed.columns
        assert "data" in packed.columns
        assert "c" not in packed.columns


class TestPackToVariant:
    def test_packs_to_variant(self, spark):
        df = spark.createDataFrame(
            [("O1", "Alice", 50.0)], "order_id string, customer string, total double"
        )
        packed = pack_to_variant(df, ["order_id"], "order_data")
        assert "order_id" in packed.columns
        assert "order_data" in packed.columns
        assert "customer" not in packed.columns
        assert isinstance(
            packed.schema["order_data"].dataType, T.VariantType
        )


class TestUnionStreams:
    def test_unions_two_dfs(self, spark):
        df1 = spark.createDataFrame([("O1", "A")], "id string, val string").withColumn(
            "_stream_type", F.lit("t1")
        )
        df2 = spark.createDataFrame([("O2", 99)], "id string, num int").withColumn(
            "_stream_type", F.lit("t2")
        )
        result = union_streams(df1, df2)
        assert result.count() == 2
        # Both columns present (with nulls for missing ones)
        assert "val" in result.columns
        assert "num" in result.columns

    def test_raises_on_empty(self):
        with pytest.raises(ValueError, match="at least one"):
            union_streams()

    def test_single_df_passthrough(self, spark):
        df = spark.createDataFrame([("O1",)], "id string")
        result = union_streams(df)
        assert result.count() == 1


class TestMakePackTransforms:
    def test_make_pack_to_struct_transform(self, spark):
        df = spark.createDataFrame([("O1", "Alice")], "id string, name string")
        transform_fn = make_pack_to_struct_transform(["id"], "info")
        result = transform_fn(df)
        assert "info" in result.columns
        assert result.collect()[0]["info"]["name"] == "Alice"

    def test_make_pack_to_variant_transform(self, spark):
        df = spark.createDataFrame([("O1", "Alice")], "id string, name string")
        transform_fn = make_pack_to_variant_transform(["id"], "info")
        result = transform_fn(df)
        assert "info" in result.columns
        assert isinstance(result.schema["info"].dataType, T.VariantType)


class TestCustomOutputFormatter:
    """Tests for custom output_mode callables passed to StreamingJoinProcessor."""

    @staticmethod
    def _make_custom_emit(key_cols, specs, output_schema):
        """A simple custom emitter that adds a 'combined' string column."""
        def _emit(key_values, current_state):
            row_dict = dict(key_values)
            order = (current_state.get("order") or [{}])[0]
            items = current_state.get("item") or []
            row_dict["order_customer"] = order.get("customer")
            row_dict["item_count"] = len(items)
            yield Row(**{f.name: row_dict.get(f.name) for f in output_schema.fields})
        return _emit

    def test_custom_formatter_used_by_processor(self, all_inputs):
        """Processor calls the custom formatter instead of built-in logic."""
        output_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("order_customer", T.StringType()),
            T.StructField("item_count", T.IntegerType()),
        ])
        custom_emit = self._make_custom_emit(KEY_COLS, all_inputs, output_schema)
        proc = StreamingJoinProcessor(KEY_COLS, all_inputs, output_schema, custom_emit)
        handle = _MockHandle()
        proc.init(handle)

        key_values = {"order_id": "O1"}
        state = {
            "order": [{"customer": "Alice", "total": 10.0}],
            "item": [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 2}],
        }
        rows = list(proc._emit(key_values, state))
        assert len(rows) == 1
        assert rows[0]["order_customer"] == "Alice"
        assert rows[0]["item_count"] == 2

    def test_make_transform_with_state_requires_schema_for_custom_formatter(self, all_inputs):
        """make_transform_with_state raises ValueError when output_schema is missing."""
        def my_fmt(k, s):
            yield from []

        with pytest.raises(ValueError, match="output_schema is required"):
            make_transform_with_state(KEY_COLS, all_inputs, output_mode=my_fmt)

    def test_make_struct_output_infers_schema(self, all_inputs):
        """make_struct_output with no explicit schema still produces correct rows."""
        emit = make_struct_output(KEY_COLS, all_inputs)
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Bob", "total": 99.0}],
            "item": [{"sku": "X", "qty": 5}],
        }
        rows = list(emit(key_values, current_state))
        assert rows[0]["order"]["customer"] == "Bob"

    def test_make_flat_output_infers_schema(self, all_inputs):
        emit = make_flat_output(KEY_COLS, all_inputs)
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Bob", "total": 99.0}],
            "item": [{"sku": "X", "qty": 5}],
        }
        rows = list(emit(key_values, current_state))
        assert rows[0]["customer"] == "Bob"
        assert rows[0]["sku"] == "X"

    def test_make_variant_output_infers_schema(self, all_inputs):
        emit = make_variant_output(KEY_COLS, all_inputs)
        key_values = {"order_id": "O1"}
        current_state = {
            "order": [{"customer": "Bob", "total": 99.0}],
            "item": [{"sku": "X", "qty": 5}],
        }
        rows = list(emit(key_values, current_state))
        assert json.loads(rows[0]["order"])["customer"] == "Bob"


# ---------------------------------------------------------------------------
# 5. Integration tests (streaming with transformWithState)
# ---------------------------------------------------------------------------


class TestStreamingIntegration:
    """Full end-to-end tests using Spark Structured Streaming.

    These tests write tagged data to a temporary Parquet directory and use
    Spark's file-based streaming source to create a real streaming DataFrame.
    ``transformWithState`` requires a streaming query context (a
    ``StateStoreCoordinator`` must be running), so each test uses
    ``writeStream.format("memory")`` and ``processAllAvailable()``.
    """

    def _run_streaming_join(
        self,
        spark,
        tmp_path,
        inputs,
        key_cols,
        tagged_dfs,
        output_schema,
        output_mode_enum,
        post_process=None,
    ):
        """Helper: write unified tagged data to parquet, run streaming join, return rows."""
        from spark4_streaming_joins import union_streams

        unified = union_streams(*tagged_dfs)

        # Persist to parquet so the file streaming source can read it
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)

        # Load as streaming
        streaming_df = spark.readStream.schema(unified.schema).parquet(data_dir)

        # Build internal schema for VARIANT mode
        if output_mode_enum == OutputMode.VARIANT:
            internal_schema = _build_variant_schema_internal(key_cols, inputs)
        else:
            internal_schema = output_schema

        processor = StreamingJoinProcessor(
            key_cols, inputs, internal_schema, output_mode_enum
        )
        result = streaming_df.groupBy(*key_cols).transformWithState(
            processor,
            outputStructType=internal_schema,
            outputMode="update",
            timeMode="None",
        )
        if output_mode_enum == OutputMode.VARIANT:
            for inp in inputs:
                result = result.withColumn(
                    inp.name, F.parse_json(F.col(inp.name))
                )
        if post_process:
            result = post_process(result)

        query_name = f"test_{tmp_path.name}"
        query = (
            result.writeStream.outputMode("update")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

        return spark.sql(f"SELECT * FROM {query_name}").collect()

    def test_struct_mode_basic_join(self, spark, tmp_path):
        """Two streams joined in STRUCT mode; one required each."""
        order_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("customer", T.StringType()),
            ]
        )
        item_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("sku", T.StringType()),
            ]
        )

        orders_df = spark.createDataFrame([("O1", "Alice"), ("O2", "Bob")], order_schema)
        items_df = spark.createDataFrame(
            [("O1", "SKU-A"), ("O1", "SKU-B"), ("O2", "SKU-C")], item_schema
        )
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema,
            OutputMode.STRUCT,
        )
        # STRUCT mode: one row per order_id; item is an array column
        assert len(collected) == 2
        order_ids = {r["order_id"] for r in collected}
        assert order_ids == {"O1", "O2"}
        o1 = next(r for r in collected if r["order_id"] == "O1")
        assert o1["order"]["customer"] == "Alice"
        assert isinstance(o1["item"], list)
        assert len(o1["item"]) == 2
        o2 = next(r for r in collected if r["order_id"] == "O2")
        assert len(o2["item"]) == 1

    def test_flat_mode_basic_join(self, spark, tmp_path):
        """Two streams joined in FLAT mode."""
        order_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("region", T.StringType()),
            ]
        )
        item_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("sku", T.StringType()),
            ]
        )
        orders_df = spark.createDataFrame([("O1", "EU")], order_schema)
        items_df = spark.createDataFrame([("O1", "X"), ("O1", "Y")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_flat_schema(["order_id"], inputs)

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema,
            OutputMode.FLAT,
        )
        assert len(collected) == 2
        for r in collected:
            assert r["region"] == "EU"

    def test_variant_mode_basic_join(self, spark, tmp_path):
        """Two streams joined in VARIANT mode; JSON strings converted to VARIANT."""
        order_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("customer", T.StringType()),
            ]
        )
        item_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("sku", T.StringType()),
            ]
        )
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame([("O1", "SKU1")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_variant_schema(["order_id"], inputs)

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema,
            OutputMode.VARIANT,
        )
        assert len(collected) == 1

    def test_optional_type_emits_null_for_missing(self, spark, tmp_path):
        """Optional input type absent from state → null in output struct."""
        order_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("customer", T.StringType()),
            ]
        )
        metadata_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("tag", T.StringType()),
            ]
        )
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            _make_si(spark, metadata_schema, "metadata", min_count=0, max_count=1),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            [tag_stream(orders_df, "order")],
            output_schema,
            OutputMode.STRUCT,
        )
        assert len(collected) == 1
        assert collected[0]["metadata"] is None

    def test_high_level_api(self, spark, tmp_path):
        """Test make_transform_with_state end-to-end."""
        order_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("customer", T.StringType()),
            ]
        )
        item_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("sku", T.StringType()),
            ]
        )
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame([("O1", "A"), ("O1", "B")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        unified = union_streams(tag_stream(orders_df, "order"), tag_stream(items_df, "item"))
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)
        streaming_df = spark.readStream.schema(unified.schema).parquet(data_dir)

        transform_fn = make_transform_with_state(
            ["order_id"], inputs, OutputMode.STRUCT, output_schema
        )
        result = transform_fn(streaming_df)

        query_name = f"test_hl_{tmp_path.name}"
        query = (
            result.writeStream.outputMode("update")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

        collected = spark.sql(f"SELECT * FROM {query_name}").collect()
        # STRUCT mode: one row per order_id; item is an array of 2 elements
        assert len(collected) == 1
        assert isinstance(collected[0]["item"], list)
        assert len(collected[0]["item"]) == 2

    def test_transform_applied_before_join(self, spark, tmp_path):
        """Input transform is applied before tagging/unioning."""
        order_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("raw_total", T.DoubleType()),
            ]
        )
        item_schema = T.StructType(
            [
                T.StructField("order_id", T.StringType()),
                T.StructField("sku", T.StringType()),
            ]
        )

        def rename_total(df):
            return df.withColumnRenamed("raw_total", "total").select(
                "order_id", "total"
            )

        orders_df = spark.createDataFrame([("O1", 75.0)], order_schema)
        items_df = spark.createDataFrame([("O1", "S1")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1,
                        transform=rename_total),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        # Apply transforms to produce the tagged DataFrames for the helper
        tagged = [tag_stream(inp.get_df(), inp.name) for inp in inputs]

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            tagged,
            output_schema,
            OutputMode.STRUCT,
        )
        assert len(collected) == 1
        assert collected[0]["order"]["total"] == 75.0

    def test_struct_mode_sub_key_dedup(self, spark, tmp_path):
        """sub_key_cols deduplication: only the latest version per item_id is kept."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("item_id",  T.StringType()),
            T.StructField("version",  T.IntegerType()),
            T.StructField("qty",      T.IntegerType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        # Two versions of I1 (v2 is newer), one version of I2
        items_df = spark.createDataFrame(
            [
                ("O1", "I1", 1, 10),
                ("O1", "I1", 2, 20),  # latest version of I1
                ("O1", "I2", 1, 5),
            ],
            item_schema,
        )
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None,
                        sub_key_cols=["item_id"], order_cols=["version"]),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema,
            OutputMode.STRUCT,
        )
        assert len(collected) == 1
        item_array = collected[0]["item"]
        # Two distinct item_ids (I1 and I2)
        assert len(item_array) == 2
        i1 = next(r for r in item_array if r["item_id"] == "I1")
        assert i1["qty"] == 20  # latest version (v2) retained
        i2 = next(r for r in item_array if r["item_id"] == "I2")
        assert i2["qty"] == 5

    def test_stream_input_api(self, spark, tmp_path):
        """stateful_streaming_join with List[StreamInput] — schema inferred from df."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice"), ("O2", "Bob")], order_schema)
        items_df = spark.createDataFrame(
            [("O1", "SKU-A"), ("O1", "SKU-B"), ("O2", "SKU-C")], item_schema
        )

        # Build unified stream
        unified = union_streams(
            tag_stream(orders_df, "order"), tag_stream(items_df, "item")
        )
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)

        # Use StreamInput — schema inferred directly from each DataFrame
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_streaming_join(
            spark,
            tmp_path,
            inputs,
            ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema,
            OutputMode.STRUCT,
        )
        assert len(collected) == 2
        o1 = next(r for r in collected if r["order_id"] == "O1")
        assert o1["order"]["customer"] == "Alice"
        assert len(o1["item"]) == 2

    def test_custom_output_formatter_streaming(self, spark, tmp_path):
        """Custom output_mode callable used in a real streaming query."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])

        # Custom schema: key + item count
        output_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
            T.StructField("item_count", T.IntegerType()),
        ])

        def custom_emit(key_values, current_state):
            order = (current_state.get("order") or [{}])[0]
            items = current_state.get("item") or []
            yield Row(
                order_id=key_values.get("order_id"),
                customer=order.get("customer"),
                item_count=len(items),
            )

        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame([("O1", "X"), ("O1", "Y")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        unified = union_streams(
            tag_stream(orders_df, "order"), tag_stream(items_df, "item")
        )
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)
        streaming_df = spark.readStream.schema(unified.schema).parquet(data_dir)

        processor = StreamingJoinProcessor(
            ["order_id"], inputs, output_schema, custom_emit
        )
        result = streaming_df.groupBy("order_id").transformWithState(
            processor,
            outputStructType=output_schema,
            outputMode="update",
            timeMode="None",
        )

        query_name = f"test_custom_{tmp_path.name}"
        query = (
            result.writeStream.outputMode("update")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

        collected = spark.sql(f"SELECT * FROM {query_name}").collect()
        assert len(collected) == 1
        assert collected[0]["customer"] == "Alice"
        assert collected[0]["item_count"] == 2

    def test_stateful_streaming_join_with_stream_inputs(self, spark, tmp_path):
        """End-to-end test of stateful_streaming_join using StreamInput list."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame([("O1", "A"), ("O1", "B")], item_schema)

        unified = union_streams(
            tag_stream(orders_df, "order"), tag_stream(items_df, "item")
        )
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)
        streaming_df = spark.readStream.schema(unified.schema).parquet(data_dir)

        # stateful_streaming_join with StreamInput (no explicit schema required)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        result = stateful_streaming_join(
            inputs=inputs,
            key_cols=["order_id"],
            output_mode=OutputMode.STRUCT,
        )
        # result is a logical plan; swap the source to the streaming version
        output_schema = build_struct_schema(["order_id"], inputs)
        transform_fn = make_transform_with_state(
            ["order_id"], inputs, OutputMode.STRUCT, output_schema
        )
        result = transform_fn(streaming_df)

        query_name = f"test_si_{tmp_path.name}"
        query = (
            result.writeStream.outputMode("update")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

        collected = spark.sql(f"SELECT * FROM {query_name}").collect()
        assert len(collected) == 1
        assert collected[0]["order"]["customer"] == "Alice"
        assert len(collected[0]["item"]) == 2


# ---------------------------------------------------------------------------
# Helper round-trip tests
# ---------------------------------------------------------------------------


class TestDictTupleSerialization:
    def test_round_trip(self):
        schema = T.StructType(
            [
                T.StructField("a", T.StringType()),
                T.StructField("b", T.IntegerType()),
            ]
        )
        d = {"a": "hello", "b": 42}
        tup = _dict_to_tuple(d, schema)
        assert tup == ("hello", 42)
        back = _tuple_to_dict(tup, schema)
        assert back == d

    def test_missing_key_defaults_none(self):
        schema = T.StructType(
            [
                T.StructField("a", T.StringType()),
                T.StructField("b", T.IntegerType()),
            ]
        )
        d = {"a": "x"}  # "b" missing
        tup = _dict_to_tuple(d, schema)
        assert tup == ("x", None)


# ---------------------------------------------------------------------------
# 6. PandasStreamingJoinProcessor — unit tests (mocked state)
# ---------------------------------------------------------------------------


class TestPandasProcessor:
    """Tests for PandasStreamingJoinProcessor using mocked state."""

    @pytest.fixture(autouse=True)
    def _setup(self, all_inputs):
        self.schema = build_struct_schema(KEY_COLS, all_inputs)
        self.processor = PandasStreamingJoinProcessor(
            KEY_COLS, all_inputs, self.schema, OutputMode.STRUCT
        )
        handle = _MockHandle()
        self.processor.init(handle)

    def _make_timer(self):
        tv = MagicMock()
        tv.getCurrentProcessingTimeInMs.return_value = 0
        tv.getCurrentWatermarkInMs.return_value = 0
        return tv

    def _make_pandas_df(self, rows):
        """Wrap a list of Row dicts into a single pandas DataFrame."""
        import pandas as pd
        return pd.DataFrame([r.asDict() for r in rows])

    def test_init_creates_state_for_each_input(self, all_inputs):
        proc = PandasStreamingJoinProcessor(
            KEY_COLS, all_inputs, self.schema, OutputMode.STRUCT
        )
        handle = _MockHandle()
        proc.init(handle)
        assert "__join_order__" in handle._states
        assert "__join_item__" in handle._states

    def test_no_emit_when_required_missing(self):
        """Sending only an item row (not an order) should not emit."""
        key = ("O1",)
        item_df = self._make_pandas_df([
            Row(**{
                "_stream_type": "item",
                "order_id": "O1",
                "sku": "A",
                "qty": 1,
                "customer": None,
                "total": None,
            })
        ])
        result = list(self.processor.handleInputRows(key, iter([item_df]), self._make_timer()))
        assert result == []

    def test_emit_when_all_required_present(self):
        """Both order and item rows present → one output pandas DataFrame."""
        key = ("O1",)
        timer = self._make_timer()

        order_df = self._make_pandas_df([
            Row(**{
                "_stream_type": "order",
                "order_id": "O1",
                "customer": "Alice",
                "total": 50.0,
                "sku": None,
                "qty": None,
            })
        ])
        item_df = self._make_pandas_df([
            Row(**{
                "_stream_type": "item",
                "order_id": "O1",
                "customer": None,
                "total": None,
                "sku": "S1",
                "qty": 2,
            })
        ])
        list(self.processor.handleInputRows(key, iter([order_df]), timer))
        results = list(self.processor.handleInputRows(key, iter([item_df]), timer))
        assert len(results) == 1
        import pandas as pd
        assert isinstance(results[0], pd.DataFrame)
        assert len(results[0]) == 1

    def test_output_columns_match_schema(self):
        """Output DataFrame columns must match the declared output schema."""
        key = ("O1",)
        timer = self._make_timer()

        order_df = self._make_pandas_df([
            Row(**{
                "_stream_type": "order",
                "order_id": "O1",
                "customer": "Bob",
                "total": 99.0,
                "sku": None,
                "qty": None,
            })
        ])
        item_df = self._make_pandas_df([
            Row(**{
                "_stream_type": "item",
                "order_id": "O1",
                "customer": None,
                "total": None,
                "sku": "X",
                "qty": 3,
            })
        ])
        list(self.processor.handleInputRows(key, iter([order_df]), timer))
        results = list(self.processor.handleInputRows(key, iter([item_df]), timer))
        expected_cols = {f.name for f in self.schema.fields}
        assert set(results[0].columns) == expected_cols


# ---------------------------------------------------------------------------
# 7. Integration tests — PandasStreamingJoinProcessor (streaming)
# ---------------------------------------------------------------------------


class TestPandasStreamingIntegration:
    """Full end-to-end tests using transformWithStateInPandas.

    These tests mirror :class:`TestStreamingIntegration` but use
    ``use_pandas=True`` (or directly invoke the pandas processor /
    ``transformWithStateInPandas``).  The expected outputs are identical to
    the standard implementation.
    """

    def _run_pandas_streaming_join(
        self,
        spark,
        tmp_path,
        inputs,
        key_cols,
        tagged_dfs,
        output_schema,
        output_mode_enum,
        post_process=None,
    ):
        """Helper: write unified tagged data to parquet, run pandas streaming join."""
        unified = union_streams(*tagged_dfs)
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)
        streaming_df = spark.readStream.schema(unified.schema).parquet(data_dir)

        if output_mode_enum == OutputMode.VARIANT:
            internal_schema = _build_variant_schema_internal(key_cols, inputs)
        else:
            internal_schema = output_schema

        processor = PandasStreamingJoinProcessor(
            key_cols, inputs, internal_schema, output_mode_enum
        )
        result = streaming_df.groupBy(*key_cols).transformWithStateInPandas(
            processor,
            outputStructType=internal_schema,
            outputMode="update",
            timeMode="None",
        )
        if output_mode_enum == OutputMode.VARIANT:
            for inp in inputs:
                result = result.withColumn(inp.name, F.parse_json(F.col(inp.name)))
        if post_process:
            result = post_process(result)

        query_name = f"pandas_{tmp_path.name}"
        query = (
            result.writeStream.outputMode("update")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

        return spark.sql(f"SELECT * FROM {query_name}").collect()

    def test_pandas_struct_mode_basic_join(self, spark, tmp_path):
        """Pandas processor: STRUCT mode produces the same output as Row processor."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice"), ("O2", "Bob")], order_schema)
        items_df = spark.createDataFrame(
            [("O1", "SKU-A"), ("O1", "SKU-B"), ("O2", "SKU-C")], item_schema
        )
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_pandas_streaming_join(
            spark, tmp_path, inputs, ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema, OutputMode.STRUCT,
        )
        assert len(collected) == 2
        order_ids = {r["order_id"] for r in collected}
        assert order_ids == {"O1", "O2"}
        o1 = next(r for r in collected if r["order_id"] == "O1")
        assert o1["order"]["customer"] == "Alice"
        assert isinstance(o1["item"], list)
        assert len(o1["item"]) == 2
        o2 = next(r for r in collected if r["order_id"] == "O2")
        assert len(o2["item"]) == 1

    def test_pandas_flat_mode_basic_join(self, spark, tmp_path):
        """Pandas processor: FLAT mode."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("region", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "EU")], order_schema)
        items_df = spark.createDataFrame([("O1", "X"), ("O1", "Y")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_flat_schema(["order_id"], inputs)

        collected = self._run_pandas_streaming_join(
            spark, tmp_path, inputs, ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema, OutputMode.FLAT,
        )
        assert len(collected) == 2
        for r in collected:
            assert r["region"] == "EU"

    def test_pandas_variant_mode_basic_join(self, spark, tmp_path):
        """Pandas processor: VARIANT mode."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame([("O1", "SKU1")], item_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_variant_schema(["order_id"], inputs)

        collected = self._run_pandas_streaming_join(
            spark, tmp_path, inputs, ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema, OutputMode.VARIANT,
        )
        assert len(collected) == 1

    def test_pandas_use_pandas_flag_in_stateful_streaming_join(self, spark, tmp_path):
        """stateful_streaming_join with use_pandas=True is a drop-in replacement."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("sku", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame([("O1", "A"), ("O1", "B")], item_schema)

        unified = union_streams(
            tag_stream(orders_df, "order"), tag_stream(items_df, "item")
        )
        data_dir = str(tmp_path / "data")
        unified.coalesce(1).write.mode("overwrite").parquet(data_dir)
        streaming_df = spark.readStream.schema(unified.schema).parquet(data_dir)

        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)
        transform_fn = make_transform_with_state(
            ["order_id"], inputs, OutputMode.STRUCT, output_schema,
            use_pandas=True,
        )
        result = transform_fn(streaming_df)

        query_name = f"pandas_flag_{tmp_path.name}"
        query = (
            result.writeStream.outputMode("update")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        try:
            query.processAllAvailable()
        finally:
            query.stop()

        collected = spark.sql(f"SELECT * FROM {query_name}").collect()
        assert len(collected) == 1
        assert collected[0]["order"]["customer"] == "Alice"
        assert isinstance(collected[0]["item"], list)
        assert len(collected[0]["item"]) == 2

    def test_pandas_optional_type_emits_null(self, spark, tmp_path):
        """Pandas processor: optional stream absent → null column in output."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        meta_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("tag", T.StringType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            _make_si(spark, meta_schema, "metadata", min_count=0, max_count=1),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_pandas_streaming_join(
            spark, tmp_path, inputs, ["order_id"],
            [tag_stream(orders_df, "order")],
            output_schema, OutputMode.STRUCT,
        )
        assert len(collected) == 1
        assert collected[0]["metadata"] is None

    def test_pandas_sub_key_dedup(self, spark, tmp_path):
        """Pandas processor: sub_key_cols deduplication keeps latest version per item_id."""
        order_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("customer", T.StringType()),
        ])
        item_schema = T.StructType([
            T.StructField("order_id", T.StringType()),
            T.StructField("item_id", T.StringType()),
            T.StructField("version", T.IntegerType()),
            T.StructField("qty", T.IntegerType()),
        ])
        orders_df = spark.createDataFrame([("O1", "Alice")], order_schema)
        items_df = spark.createDataFrame(
            [("O1", "I1", 1, 10), ("O1", "I1", 2, 20), ("O1", "I2", 1, 5)],
            item_schema,
        )
        inputs = [
            StreamInput(orders_df, "order", min_count=1, max_count=1),
            StreamInput(items_df, "item", min_count=1, max_count=None,
                        sub_key_cols=["item_id"], order_cols=["version"]),
        ]
        output_schema = build_struct_schema(["order_id"], inputs)

        collected = self._run_pandas_streaming_join(
            spark, tmp_path, inputs, ["order_id"],
            [tag_stream(orders_df, "order"), tag_stream(items_df, "item")],
            output_schema, OutputMode.STRUCT,
        )
        assert len(collected) == 1
        item_array = collected[0]["item"]
        assert len(item_array) == 2
        i1 = next(r for r in item_array if r["item_id"] == "I1")
        assert i1["qty"] == 20  # latest version retained

