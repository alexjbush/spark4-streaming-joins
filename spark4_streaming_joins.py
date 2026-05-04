"""
spark4_streaming_joins
======================
A PySpark 4 library for multi-input stateful streaming joins using the
``transformWithState`` and ``transformWithStateInPandas`` APIs.

Public surface
--------------
Classes
    InputSpec           – per-input-type configuration (no schema field; schema
                          is always inferred from the DataFrame via StreamInput)
    StreamInput         – combines a DataFrame with its InputSpec configuration;
                          schema is inferred automatically from the DataFrame
    OutputMode          – built-in output layout sentinels (FLAT, STRUCT, VARIANT)
    StreamingJoinProcessor – core :class:`StatefulProcessor` subclass
    PandasStreamingJoinProcessor – :class:`StatefulProcessor` subclass for use
                          with ``transformWithStateInPandas``; rows are
                          exchanged as :class:`pandas.DataFrame` objects

Comparator helpers
    make_sequence_comparator – build a major-to-minor column comparator

Schema helpers
    build_flat_schema   – schema for OutputMode.FLAT
    build_struct_schema – schema for OutputMode.STRUCT
    build_variant_schema – schema for OutputMode.VARIANT

Output formatter factories (return ``(key_values, current_state) → Iterator[Row]`` callables)
    make_flat_output    – built-in FLAT formatter factory
    make_struct_output  – built-in STRUCT formatter factory
    make_variant_output – built-in VARIANT formatter factory (internal JSON-string repr)

DataFrame helpers
    tag_stream          – add ``_stream_type`` column
    pack_to_struct      – collapse non-key columns into a StructType column
    pack_to_variant     – collapse non-key columns into a VariantType column
    union_streams       – unionByName across all tagged input DataFrames

Higher-order factory functions (return df → df callables)
    make_pack_to_struct_transform
    make_pack_to_variant_transform
    make_transform_with_state

High-level entry point
    stateful_streaming_join
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from itertools import product as _cartesian
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.stateful_processor import (
    StatefulProcessor,
    StatefulProcessorHandle,
    TimerValues,
)
from pyspark.sql.types import Row

# ---------------------------------------------------------------------------
# Internal constants
# ---------------------------------------------------------------------------

_STREAM_TYPE_COL: str = "_stream_type"


# ---------------------------------------------------------------------------
# Public enumerations
# ---------------------------------------------------------------------------


class OutputMode(str, Enum):
    """Controls how the joined record is structured in the output stream.

    FLAT
        All fields from all input types are merged into a single flat row.
        Field-name collisions across types are resolved by prefixing the
        conflicting fields with the input-type name (``{type}_{field}``).

    STRUCT
        The output contains the shared key columns plus one nullable
        :class:`~pyspark.sql.types.StructType` column per input type
        (named after the type).

    VARIANT
        The output contains the shared key columns plus one
        :class:`~pyspark.sql.types.VariantType` column per input type
        (Spark 4+, named after the type).

    Users may also pass a custom **output formatter** callable instead of one
    of these enum values.  A formatter has the signature::

        (key_values: dict, current_state: dict) -> Iterator[Row]

    where *key_values* is ``{col: value}`` for the grouping key columns and
    *current_state* is ``{spec_name: [record_dict, ...]}`` for every declared
    input type.  Use the factory functions :func:`make_flat_output`,
    :func:`make_struct_output`, or :func:`make_variant_output` to obtain a
    pre-built formatter, or provide any callable that matches the signature.
    """

    FLAT = "flat"
    STRUCT = "struct"
    VARIANT = "variant"


# Type alias for a custom output formatter callable.
# Signature: (key_values, current_state) -> Iterator[Row]
# key_values    – {col: value} for the grouping key columns
# current_state – {spec_name: [record_dict, ...]} (always a list, even for max_count=1)
OutputFormatter = Callable[
    [Dict[str, Any], Dict[str, List[Dict[str, Any]]]],
    Iterator[Row],
]


# ---------------------------------------------------------------------------
# Public comparator helpers
# ---------------------------------------------------------------------------


def make_sequence_comparator(
    cols: List[str],
    include_equal: bool = False,
) -> Callable[[Dict[str, Any], Dict[str, Any]], bool]:
    """Return a comparator ``(a, b) -> bool`` that evaluates columns in
    major-to-minor order, returning ``True`` when *a* should be considered
    "newer than" *b*.

    Columns are compared left-to-right (major to minor).  For each column
    position the comparison short-circuits as soon as a definitive ordering
    is found:

    * ``a[col] > b[col]`` → return ``True``
    * ``a[col] < b[col]`` → return ``False``
    * equal → move to the next column

    ``None`` values compare as less-than any non-``None`` value.

    Parameters
    ----------
    cols:
        Column names ordered from most-significant (major) to
        least-significant (minor).
    include_equal:
        When ``True``, returns ``True`` when all listed columns are equal
        (i.e. "same-or-newer").  Useful for eventual-consistency scenarios
        where re-applying an identical record is acceptable.

    Returns
    -------
    callable ``(a: dict, b: dict) -> bool``

    Examples
    --------
    >>> is_newer = make_sequence_comparator(["year", "month", "day"])
    >>> is_newer({"year": 2024, "month": 3, "day": 5},
    ...          {"year": 2024, "month": 2, "day": 28})
    True
    >>> is_newer({"year": 2023, "month": 12, "day": 31},
    ...          {"year": 2024, "month": 1, "day": 1})
    False
    """

    def _compare(
        a: Dict[str, Any], b: Dict[str, Any]
    ) -> bool:
        for col in cols:
            a_val = a.get(col)
            b_val = b.get(col)
            if a_val is None and b_val is None:
                continue
            if a_val is None:
                return False  # b is greater
            if b_val is None:
                return True   # a is greater
            if a_val > b_val:
                return True
            if a_val < b_val:
                return False
        return include_equal  # all columns equal

    return _compare


# ---------------------------------------------------------------------------
# Configuration dataclass
# ---------------------------------------------------------------------------


@dataclass
class InputSpec:
    """Configuration for one input stream participating in the join.

    Parameters
    ----------
    name:
        Unique string identifier for this stream (used as the value written
        into the ``_stream_type`` tag column and as the struct/variant column
        name in the output).
    min_count:
        Minimum number of records that must be present in state (per key)
        before a joined result is emitted.  ``0`` = optional, ``1`` = required.
    max_count:
        Maximum records retained per key.
        ``1`` keeps only the latest record (``ValueState`` semantics).
        ``None`` retains one deduplicated record per sub-key combination
        (when ``sub_key_cols`` is set) or an unbounded list (``ListState``
        semantics) when ``sub_key_cols`` is not set.
        In :attr:`OutputMode.STRUCT` and :attr:`OutputMode.VARIANT`, a
        ``max_count=None`` spec produces an **array** column rather than a
        scalar struct.
    transform:
        Optional callable ``(DataFrame) -> DataFrame`` applied to the raw
        input DataFrame *before* it is tagged and merged into the unified
        stream.  Useful for renaming columns or adding derived fields.
    sub_key_cols:
        Columns within the data (non-group-key) that form a secondary key for
        deduplication.  Requires ``max_count=None``.  When set, the processor
        keeps exactly one record per unique sub-key value combination (the
        "latest" record, as determined by ``comparator``).  Without
        ``sub_key_cols``, all records are appended to the list without
        deduplication.
    order_cols:
        Columns used to determine which record is "newer" when deduplicating.
        If provided without an explicit ``comparator``, a default
        major-to-minor :func:`make_sequence_comparator` is built
        automatically.  For ``max_count=1`` this determines whether an
        incoming record should replace the stored one; for ``max_count=None``
        (with ``sub_key_cols``) it determines whether an incoming record
        replaces the stored record for a given sub-key.
    comparator:
        Callable ``(new: dict, stored: dict) -> bool`` returning ``True``
        when *new* should replace *stored*.  If ``None`` and ``order_cols``
        is provided, a comparator is built automatically via
        :func:`make_sequence_comparator`.  If both are ``None``, no
        deduplication is applied: for ``max_count=1`` the last-seen record
        wins; for ``max_count=None`` records are simply accumulated.
    """

    name: str
    min_count: int = 0
    max_count: Optional[int] = 1
    transform: Optional[Callable[[DataFrame], DataFrame]] = None
    sub_key_cols: Optional[List[str]] = None
    order_cols: Optional[List[str]] = None
    comparator: Optional[Callable[[Dict[str, Any], Dict[str, Any]], bool]] = None

    def __post_init__(self) -> None:
        if self.min_count not in (0, 1):
            raise ValueError(
                f"InputSpec.min_count must be 0 or 1, got {self.min_count!r}"
            )
        if self.max_count is not None and self.max_count < 1:
            raise ValueError(
                f"InputSpec.max_count must be None or >= 1, got {self.max_count!r}"
            )
        if self.sub_key_cols is not None and self.max_count is not None:
            raise ValueError(
                "InputSpec.sub_key_cols requires max_count=None"
            )
        if self.order_cols is not None and self.comparator is None:
            self.comparator = make_sequence_comparator(self.order_cols)


# ---------------------------------------------------------------------------
# Combined stream-input (DataFrame + spec params in one object)
# ---------------------------------------------------------------------------


@dataclass
class StreamInput:
    """Combines a streaming DataFrame with its join configuration.

    The schema is automatically inferred from the DataFrame (after applying
    the optional ``transform``), so you do not need to provide it explicitly.

    This is the preferred high-level way to declare inputs for
    :func:`stateful_streaming_join`.

    Parameters
    ----------
    df:
        The streaming (or batch) DataFrame for this input.
    name:
        Unique identifier for this stream.  Used as the ``_stream_type`` tag
        value and as the nested column name in ``STRUCT``/``VARIANT`` output.
    min_count:
        ``0`` = optional, ``1`` = required (same as :class:`InputSpec`).
    max_count:
        ``1`` = scalar ``ValueState``, ``None`` = ``ListState``
        (same as :class:`InputSpec`).
    transform:
        Optional ``DataFrame → DataFrame`` applied before joining.  The
        schema is inferred from the DataFrame **after** this transform, so
        you do not need to declare a separate post-transform schema.
    sub_key_cols:
        Secondary-key columns for deduplication (requires ``max_count=None``).
    order_cols:
        Columns for major-to-minor ordering / deduplication.  A
        :func:`make_sequence_comparator` is built automatically when
        provided without an explicit ``comparator``.
    comparator:
        Custom ``(new: dict, stored: dict) → bool`` comparator.

    Examples
    --------
    >>> from spark4_streaming_joins import StreamInput, stateful_streaming_join
    >>>
    >>> result = stateful_streaming_join(
    ...     inputs=[
    ...         StreamInput(orders_df,  "order", min_count=1, max_count=1),
    ...         StreamInput(items_df,   "item",  min_count=1, max_count=None),
    ...     ],
    ...     key_cols=["order_id"],
    ... )
    """

    df: DataFrame
    name: str
    min_count: int = 0
    max_count: Optional[int] = 1
    transform: Optional[Callable[[DataFrame], DataFrame]] = None
    sub_key_cols: Optional[List[str]] = None
    order_cols: Optional[List[str]] = None
    comparator: Optional[Callable[[Dict[str, Any], Dict[str, Any]], bool]] = None

    # Computed in __post_init__; not an __init__ parameter.
    _effective_df: DataFrame = field(init=False, repr=False, compare=False)
    _schema: T.StructType = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        # Apply transform eagerly (plan-only, no computation) to get effective df.
        self._effective_df = (
            self.transform(self.df) if self.transform is not None else self.df
        )
        # Cache the schema so it survives pickling (see __getstate__).
        self._schema = self._effective_df.schema
        # Run the same cardinality / sub-key validations as InputSpec.
        if self.min_count not in (0, 1):
            raise ValueError(
                f"StreamInput.min_count must be 0 or 1, got {self.min_count!r}"
            )
        if self.max_count is not None and self.max_count < 1:
            raise ValueError(
                f"StreamInput.max_count must be None or >= 1, got {self.max_count!r}"
            )
        if self.sub_key_cols is not None and self.max_count is not None:
            raise ValueError("StreamInput.sub_key_cols requires max_count=None")
        if self.order_cols is not None and self.comparator is None:
            self.comparator = make_sequence_comparator(self.order_cols)

    def __getstate__(self) -> Dict[str, Any]:
        # DataFrames hold a SparkContext reference and cannot be pickled.
        # Drop them so that StreamInput (and objects that capture it in
        # closures, e.g. StreamingJoinProcessor) can be serialised to workers.
        # The schema is preserved via the separately cached ``_schema`` field.
        state = self.__dict__.copy()
        state["df"] = None
        state["_effective_df"] = None
        return state

    def __setstate__(self, state: Dict[str, Any]) -> None:
        self.__dict__.update(state)

    @property
    def schema(self) -> T.StructType:
        """Effective Spark schema of the DataFrame after applying ``transform``."""
        return self._schema

    def get_df(self) -> DataFrame:
        """Return the DataFrame with ``transform`` already applied."""
        return self._effective_df

    def to_spec(self) -> InputSpec:
        """Convert to an :class:`InputSpec` with configuration from this ``StreamInput``.

        The ``transform`` is set to ``None`` in the produced spec because it
        has already been applied to the DataFrame returned by :meth:`get_df`.
        """
        return InputSpec(
            name=self.name,
            min_count=self.min_count,
            max_count=self.max_count,
            transform=None,
            sub_key_cols=self.sub_key_cols,
            order_cols=self.order_cols,
            comparator=self.comparator,
        )


# ---------------------------------------------------------------------------
# Internal schema / column-name helpers
# ---------------------------------------------------------------------------


def _key_fields(key_cols: List[str], inputs: List["StreamInput"]) -> List[T.StructField]:
    """Return the :class:`~pyspark.sql.types.StructField` objects for *key_cols*,
    sourced from the first input that declares each key column."""
    key_field_map: Dict[str, T.StructField] = {}
    for inp in inputs:
        for f in inp.schema.fields:
            if f.name in key_cols and f.name not in key_field_map:
                key_field_map[f.name] = f
    missing = [k for k in key_cols if k not in key_field_map]
    if missing:
        raise ValueError(
            f"Key column(s) {missing} not found in any input schema"
        )
    return [key_field_map[k] for k in key_cols]


def _data_fields(inp: "StreamInput", key_cols: List[str]) -> T.StructType:
    """Return the sub-schema of *non-key* fields for ``inp``."""
    return T.StructType(
        [f for f in inp.schema.fields if f.name not in key_cols]
    )


def _build_flat_column_map(
    key_cols: List[str], inputs: List["StreamInput"]
) -> Dict[Tuple[str, str], str]:
    """Return a mapping ``(input_name, field_name) -> output_column_name``.

    Non-key field names that appear in more than one input are disambiguated
    by prefixing with the input name: ``{input_name}_{field_name}``.
    Key columns are excluded from the map.
    """
    name_counts: Dict[str, int] = {}
    for inp in inputs:
        for f in inp.schema.fields:
            if f.name not in key_cols:
                name_counts[f.name] = name_counts.get(f.name, 0) + 1
    collision_fields = {name for name, cnt in name_counts.items() if cnt > 1}

    col_map: Dict[Tuple[str, str], str] = {}
    for inp in inputs:
        for f in inp.schema.fields:
            if f.name in key_cols:
                continue
            out_name = (
                f"{inp.name}_{f.name}"
                if f.name in collision_fields
                else f.name
            )
            col_map[(inp.name, f.name)] = out_name
    return col_map


def _dict_to_tuple(data: Dict[str, Any], schema: T.StructType) -> tuple:
    """Serialize a dict to a tuple ordered by *schema* field positions."""
    return tuple(data.get(f.name) for f in schema.fields)


def _tuple_to_dict(tup: tuple, schema: T.StructType) -> Dict[str, Any]:
    """Deserialize a state tuple to a dict keyed by *schema* field names."""
    return {f.name: tup[i] for i, f in enumerate(schema.fields)}


# ---------------------------------------------------------------------------
# Public schema-building functions
# ---------------------------------------------------------------------------


def build_flat_schema(key_cols: List[str], inputs: List["StreamInput"]) -> T.StructType:
    """Build the output schema for :attr:`OutputMode.FLAT`.

    All non-key fields from every input type are flattened into a single row.
    Duplicate field names are disambiguated with a ``{type}_{field}`` prefix.

    Parameters
    ----------
    key_cols:
        Names of the join key columns (shared across all input types).
    inputs:
        List of :class:`StreamInput` objects.

    Returns
    -------
    :class:`~pyspark.sql.types.StructType`
    """
    col_map = _build_flat_column_map(key_cols, inputs)
    key_fields_list = _key_fields(key_cols, inputs)
    seen_out: Dict[str, T.StructField] = {}
    for inp in inputs:
        for f in inp.schema.fields:
            if f.name in key_cols:
                continue
            out_name = col_map[(inp.name, f.name)]
            if out_name not in seen_out:
                seen_out[out_name] = T.StructField(
                    out_name, f.dataType, nullable=True
                )
    return T.StructType(key_fields_list + list(seen_out.values()))


def build_struct_schema(key_cols: List[str], inputs: List["StreamInput"]) -> T.StructType:
    """Build the output schema for :attr:`OutputMode.STRUCT`.

    The output contains the key columns plus one nullable column per input
    type:

    * ``max_count=1`` specs produce a nullable
      :class:`~pyspark.sql.types.StructType` column.
    * ``max_count=None`` specs produce a nullable
      :class:`~pyspark.sql.types.ArrayType` of
      :class:`~pyspark.sql.types.StructType` column (one element per
      retained record).

    Parameters
    ----------
    key_cols:
        Names of the join key columns.
    inputs:
        List of :class:`StreamInput` objects.

    Returns
    -------
    :class:`~pyspark.sql.types.StructType`
    """
    key_fields_list = _key_fields(key_cols, inputs)
    data_struct_fields: List[T.StructField] = []
    for inp in inputs:
        element_type = _data_fields(inp, key_cols)
        if inp.max_count is None:
            col_type: T.DataType = T.ArrayType(element_type, containsNull=False)
        else:
            col_type = element_type
        data_struct_fields.append(T.StructField(inp.name, col_type, nullable=True))
    return T.StructType(key_fields_list + data_struct_fields)


def build_variant_schema(key_cols: List[str], inputs: List["StreamInput"]) -> T.StructType:
    """Build the output schema for :attr:`OutputMode.VARIANT`.

    The output contains the key columns plus one
    :class:`~pyspark.sql.types.VariantType` column per input type.

    .. note::
        ``VariantType`` requires Spark 4+.  Internally, the
        :class:`StreamingJoinProcessor` emits JSON strings for variant columns
        and :func:`make_transform_with_state` applies
        :func:`pyspark.sql.functions.parse_json` as a post-processing step to
        produce native ``VARIANT`` values.

    Parameters
    ----------
    key_cols:
        Names of the join key columns.
    inputs:
        List of :class:`StreamInput` objects.

    Returns
    -------
    :class:`~pyspark.sql.types.StructType`
    """
    key_fields_list = _key_fields(key_cols, inputs)
    variant_fields = [
        T.StructField(inp.name, T.VariantType(), nullable=True) for inp in inputs
    ]
    return T.StructType(key_fields_list + variant_fields)


def _build_variant_schema_internal(
    key_cols: List[str], inputs: List["StreamInput"]
) -> T.StructType:
    """Like :func:`build_variant_schema` but uses ``StringType`` for variant
    columns so the processor can yield plain JSON strings."""
    key_fields_list = _key_fields(key_cols, inputs)
    variant_fields = [
        T.StructField(inp.name, T.StringType(), nullable=True) for inp in inputs
    ]
    return T.StructType(key_fields_list + variant_fields)


# ---------------------------------------------------------------------------
# Output formatter factory functions
# ---------------------------------------------------------------------------


def make_flat_output(
    key_cols: List[str],
    inputs: List["StreamInput"],
    output_schema: Optional[T.StructType] = None,
) -> "OutputFormatter":
    """Return a FLAT output formatter callable.

    The returned callable has the signature
    ``(key_values: dict, current_state: dict) -> Iterator[Row]`` and emits
    one row per Cartesian-product combination of all per-type record lists.

    This is the default formatter used by :attr:`OutputMode.FLAT`.  You can
    use it as a starting point for a custom formatter by calling it and then
    post-processing the yielded rows, or replace it entirely with your own
    callable.

    Parameters
    ----------
    key_cols:
        Names of the grouping key columns.
    inputs:
        List of :class:`StreamInput` objects.
    output_schema:
        Explicit output schema.  If ``None``, inferred via
        :func:`build_flat_schema`.

    Returns
    -------
    callable ``(key_values, current_state) -> Iterator[Row]``
    """
    actual_schema: T.StructType = output_schema or build_flat_schema(key_cols, inputs)
    flat_col_map: Dict[Tuple[str, str], str] = _build_flat_column_map(key_cols, inputs)

    def _emit(
        key_values: Dict[str, Any],
        current_state: Dict[str, List[Dict[str, Any]]],
    ) -> Iterator[Row]:
        type_record_lists: List[List[Optional[Dict[str, Any]]]] = []
        for inp in inputs:
            records: List[Optional[Dict[str, Any]]] = (
                current_state.get(inp.name) or [None]
            )
            type_record_lists.append(records)
        names = [inp.name for inp in inputs]
        for combo in _cartesian(*type_record_lists):
            data_by_type: Dict[str, Optional[Dict[str, Any]]] = dict(
                zip(names, combo)
            )
            row_dict: Dict[str, Any] = dict(key_values)
            for inp in inputs:
                data = data_by_type.get(inp.name) or {}
                for orig_name, value in data.items():
                    out_name = flat_col_map.get((inp.name, orig_name), orig_name)
                    row_dict[out_name] = value
            yield Row(
                **{f.name: row_dict.get(f.name) for f in actual_schema.fields}
            )

    return _emit


def make_struct_output(
    key_cols: List[str],
    inputs: List["StreamInput"],
    output_schema: Optional[T.StructType] = None,
) -> "OutputFormatter":
    """Return a STRUCT output formatter callable.

    The returned callable has the signature
    ``(key_values: dict, current_state: dict) -> Iterator[Row]`` and emits
    **one** row per key.  ``max_count=1`` specs produce a scalar struct
    column; ``max_count=None`` specs produce an array column.

    This is the default formatter used by :attr:`OutputMode.STRUCT`.

    Parameters
    ----------
    key_cols:
        Names of the grouping key columns.
    inputs:
        List of :class:`StreamInput` objects.
    output_schema:
        Explicit output schema.  If ``None``, inferred via
        :func:`build_struct_schema`.

    Returns
    -------
    callable ``(key_values, current_state) -> Iterator[Row]``
    """
    actual_schema: T.StructType = output_schema or build_struct_schema(key_cols, inputs)
    data_schemas: Dict[str, T.StructType] = {
        inp.name: _data_fields(inp, key_cols) for inp in inputs
    }

    def _emit(
        key_values: Dict[str, Any],
        current_state: Dict[str, List[Dict[str, Any]]],
    ) -> Iterator[Row]:
        row_dict: Dict[str, Any] = dict(key_values)
        for inp in inputs:
            records = current_state.get(inp.name, [])
            data_schema = data_schemas[inp.name]
            if inp.max_count is None:
                row_dict[inp.name] = (
                    [
                        Row(
                            **{
                                f.name: rec.get(f.name)
                                for f in data_schema.fields
                            }
                        )
                        for rec in records
                    ]
                    if records
                    else None
                )
            else:
                data = records[0] if records else None
                row_dict[inp.name] = (
                    Row(
                        **{f.name: data.get(f.name) for f in data_schema.fields}
                    )
                    if data is not None
                    else None
                )
        yield Row(
            **{f.name: row_dict.get(f.name) for f in actual_schema.fields}
        )

    return _emit


def make_variant_output(
    key_cols: List[str],
    inputs: List["StreamInput"],
    output_schema: Optional[T.StructType] = None,
) -> "OutputFormatter":
    """Return a VARIANT output formatter callable (internal JSON-string representation).

    The returned callable has the signature
    ``(key_values: dict, current_state: dict) -> Iterator[Row]`` and emits
    **one** row per key where each spec column is a JSON string.
    :func:`make_transform_with_state` applies
    :func:`~pyspark.sql.functions.parse_json` to convert these to native
    ``VARIANT`` values.

    This is the internal formatter used by :attr:`OutputMode.VARIANT`.

    Parameters
    ----------
    key_cols:
        Names of the grouping key columns.
    inputs:
        List of :class:`StreamInput` objects.
    output_schema:
        Explicit output schema (using ``StringType`` for spec columns).
        If ``None``, inferred via :func:`_build_variant_schema_internal`.

    Returns
    -------
    callable ``(key_values, current_state) -> Iterator[Row]``
    """
    actual_schema: T.StructType = (
        output_schema or _build_variant_schema_internal(key_cols, inputs)
    )

    def _emit(
        key_values: Dict[str, Any],
        current_state: Dict[str, List[Dict[str, Any]]],
    ) -> Iterator[Row]:
        row_dict: Dict[str, Any] = dict(key_values)
        for inp in inputs:
            records = current_state.get(inp.name, [])
            if inp.max_count is None:
                row_dict[inp.name] = json.dumps(records) if records else None
            else:
                data = records[0] if records else None
                row_dict[inp.name] = json.dumps(data) if data is not None else None
        yield Row(
            **{f.name: row_dict.get(f.name) for f in actual_schema.fields}
        )

    return _emit


def _is_custom_formatter(output_mode: Any) -> bool:
    """Return True when output_mode is a user-supplied callable (not an OutputMode enum)."""
    return callable(output_mode) and not isinstance(output_mode, OutputMode)


# ---------------------------------------------------------------------------
# Core stateful processor
# ---------------------------------------------------------------------------


class StreamingJoinProcessor(StatefulProcessor):
    """Stateful processor that joins multiple input stream types per key.

    Designed for Spark 4's ``transformWithState`` API.  For each grouping key
    it maintains state for every declared input type, enforces the configured
    cardinality constraints, and emits joined records whenever all *required*
    input types are present.

    Emission semantics
    ~~~~~~~~~~~~~~~~~~
    Each time a batch of rows arrives for a key:

    1. Incoming rows are grouped by ``_stream_type``.
    2. State is updated with optional deduplication:

       * ``max_count=1``: replaces the stored record.  If a ``comparator`` is
         configured the replacement only happens when the incoming record is
         considered "newer".
       * ``max_count=None`` with ``sub_key_cols``: maintains one record per
         sub-key combination.  Incoming records replace the stored record for
         their sub-key when the ``comparator`` judges them to be newer (or
         unconditionally when no comparator is set).
       * ``max_count=None`` without ``sub_key_cols``: appends all incoming
         records to the list (no deduplication).

    3. If every input type with ``min_count=1`` has at least one record in
       state, the current join state is emitted.
    4. Output format:

       * :attr:`OutputMode.FLAT`: one output row per Cartesian-product
         combination of all per-type record lists.
       * :attr:`OutputMode.STRUCT` / :attr:`OutputMode.VARIANT`: **one**
         output row per key.  ``max_count=1`` specs produce a scalar struct /
         variant; ``max_count=None`` specs produce an **array** of structs /
         variants.

    Parameters
    ----------
    key_cols:
        Names of the grouping (join-key) columns.
    inputs:
        List of :class:`StreamInput` objects describing each input stream type.
        Schema is inferred from each ``StreamInput``'s DataFrame.
    output_schema:
        The schema for rows yielded by :meth:`handleInputRows`.  Should be
        produced by :func:`build_flat_schema`, :func:`build_struct_schema`,
        or the internal ``_build_variant_schema_internal``.
    output_mode:
        Controls how joined records are formatted.
    """

    def __init__(
        self,
        key_cols: List[str],
        inputs: List["StreamInput"],
        output_schema: T.StructType,
        output_mode: Union[OutputMode, "OutputFormatter"] = OutputMode.STRUCT,
    ) -> None:
        self._key_cols: List[str] = key_cols
        self._spec_list: List["StreamInput"] = inputs
        self._specs: Dict[str, "StreamInput"] = {s.name: s for s in inputs}
        self._output_schema: T.StructType = output_schema
        # data schemas per input (computed once, used for tuple ↔ dict conversion)
        self._data_schemas: Dict[str, T.StructType] = {
            inp.name: _data_fields(inp, key_cols) for inp in inputs
        }
        # populated in init()
        self._states: Dict[str, Any] = {}

        # Determine the emit function.
        # A custom formatter is any callable that is NOT an OutputMode enum value.
        if _is_custom_formatter(output_mode):
            self._output_mode: Optional[OutputMode] = None
            self._emit_fn: "OutputFormatter" = output_mode
        else:
            om = OutputMode(output_mode)
            self._output_mode = om
            if om == OutputMode.FLAT:
                self._emit_fn = make_flat_output(key_cols, inputs, output_schema)
            elif om == OutputMode.STRUCT:
                self._emit_fn = make_struct_output(key_cols, inputs, output_schema)
            else:  # VARIANT
                self._emit_fn = make_variant_output(key_cols, inputs, output_schema)

    # ------------------------------------------------------------------
    # StatefulProcessor interface
    # ------------------------------------------------------------------

    def init(self, handle: StatefulProcessorHandle) -> None:
        """Initialise one state variable per input type."""
        for spec in self._spec_list:
            state_name = f"__join_{spec.name}__"
            data_schema = self._data_schemas[spec.name]
            if spec.max_count == 1:
                self._states[spec.name] = handle.getValueState(
                    state_name, data_schema
                )
            else:
                self._states[spec.name] = handle.getListState(
                    state_name, data_schema
                )

    def handleInputRows(
        self,
        key: Any,
        rows: Iterator[Any],
        timerValues: TimerValues,
    ) -> Iterator[tuple]:
        """Process incoming rows for *key* and optionally emit joined records."""
        # ── 1. Collect incoming rows by type ─────────────────────────────
        new_rows_by_type: Dict[str, List[tuple]] = {}
        for row in rows:
            row_dict = row.asDict() if hasattr(row, "asDict") else dict(row)
            stream_type: str = row_dict.get(_STREAM_TYPE_COL, "")
            if stream_type not in self._specs:
                continue
            data_tuple = _dict_to_tuple(
                row_dict, self._data_schemas[stream_type]
            )
            new_rows_by_type.setdefault(stream_type, []).append(data_tuple)

        # ── 2. Update state ───────────────────────────────────────────────
        for stream_type, data_tuples in new_rows_by_type.items():
            spec = self._specs[stream_type]
            state = self._states[stream_type]
            data_schema = self._data_schemas[stream_type]
            if spec.max_count == 1:
                self._update_value_state(spec, state, data_schema, data_tuples)
            elif spec.sub_key_cols:
                self._update_list_state_with_dedup(
                    spec, state, data_schema, data_tuples
                )
            else:
                state.appendList(data_tuples)

        # ── 3. Collect current state into memory ─────────────────────────
        current_state = self._collect_current_state()

        # ── 4. Check cardinality constraints ─────────────────────────────
        if not self._required_satisfied(current_state):
            return

        # ── 5. Emit joined rows ───────────────────────────────────────────
        key_values = self._parse_key(key)
        yield from self._emit(key_values, current_state)

    def close(self) -> None:
        pass

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _update_value_state(
        self,
        spec: "StreamInput",
        state: Any,
        data_schema: T.StructType,
        data_tuples: List[tuple],
    ) -> None:
        """Update a ``max_count=1`` state variable, respecting the comparator."""
        comparator = spec.comparator
        if comparator is None:
            # No ordering: keep the last-seen record in the batch
            state.update(data_tuples[-1])
            return

        # Pick the "best" record among the incoming batch first
        best_tuple = data_tuples[0]
        best_record = _tuple_to_dict(best_tuple, data_schema)
        for data_tuple in data_tuples[1:]:
            candidate = _tuple_to_dict(data_tuple, data_schema)
            if comparator(candidate, best_record):
                best_tuple = data_tuple
                best_record = candidate

        # Compare the best incoming record against the stored one
        if state.exists():
            current_tup = state.get()
            if current_tup is not None:
                current_record = _tuple_to_dict(current_tup, data_schema)
                if comparator(best_record, current_record):
                    state.update(best_tuple)
                return
        state.update(best_tuple)

    def _update_list_state_with_dedup(
        self,
        spec: "StreamInput",
        state: Any,
        data_schema: T.StructType,
        data_tuples: List[tuple],
    ) -> None:
        """Update a ``max_count=None`` state variable with sub-key deduplication.

        Maintains one record per unique ``sub_key_cols`` combination,
        replacing the stored record when the incoming one is judged newer by
        the configured ``comparator`` (or unconditionally when no comparator
        is set).
        """
        sub_key_cols = spec.sub_key_cols  # guaranteed non-None by caller
        comparator = spec.comparator

        # Build a lookup table: sub_key → stored tuple
        existing: Dict[tuple, tuple] = {}
        if state.exists():
            for tup in state.get():
                rec = _tuple_to_dict(tup, data_schema)
                sub_key = tuple(rec.get(k) for k in sub_key_cols)
                existing[sub_key] = tup

        # Process each incoming record
        for data_tuple in data_tuples:
            new_record = _tuple_to_dict(data_tuple, data_schema)
            sub_key = tuple(new_record.get(k) for k in sub_key_cols)
            if sub_key in existing:
                if comparator is None:
                    # No ordering: always overwrite
                    existing[sub_key] = data_tuple
                else:
                    stored_record = _tuple_to_dict(existing[sub_key], data_schema)
                    if comparator(new_record, stored_record):
                        existing[sub_key] = data_tuple
            else:
                existing[sub_key] = data_tuple

        state.put(list(existing.values()))

    def _collect_current_state(
        self,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Read all state variables into memory as lists of dicts."""
        result: Dict[str, List[Dict[str, Any]]] = {}
        for spec in self._spec_list:
            state = self._states[spec.name]
            schema = self._data_schemas[spec.name]
            rows: List[Dict[str, Any]] = []
            if state.exists():
                if spec.max_count == 1:
                    tup = state.get()
                    if tup is not None:
                        rows = [_tuple_to_dict(tup, schema)]
                else:
                    rows = [
                        _tuple_to_dict(tup, schema) for tup in state.get()
                    ]
            result[spec.name] = rows
        return result

    def _required_satisfied(
        self, current_state: Dict[str, List[Dict[str, Any]]]
    ) -> bool:
        """Return ``True`` if every required input type has at least one record."""
        for spec in self._spec_list:
            if spec.min_count >= 1 and not current_state.get(spec.name):
                return False
        return True

    def _parse_key(self, key: Any) -> Dict[str, Any]:
        """Convert the key value to a dict keyed by ``_key_cols``."""
        if hasattr(key, "asDict"):
            return key.asDict()
        if isinstance(key, (tuple, list)):
            return dict(zip(self._key_cols, key))
        # single-column key
        return {self._key_cols[0]: key}

    def _emit(
        self,
        key_values: Dict[str, Any],
        current_state: Dict[str, List[Dict[str, Any]]],
    ) -> Iterator[Row]:
        """Delegate to the stored emit function (built-in or custom)."""
        yield from self._emit_fn(key_values, current_state)


# ---------------------------------------------------------------------------
# Pandas stateful processor (transformWithStateInPandas)
# ---------------------------------------------------------------------------

_PANDAS_INT_TYPES = (
    T.ByteType,
    T.ShortType,
    T.IntegerType,
    T.LongType,
)


def _cast_pandas_int_fields(
    row_dict: Dict[str, Any], schema: T.StructType
) -> Dict[str, Any]:
    """Return a copy of *row_dict* with float values cast to ``int`` for
    integer-typed fields.

    When streaming DataFrames are unioned with ``allowMissingColumns=True``
    and then partitioned through ``transformWithStateInPandas``, pandas
    promotes integer columns to ``float64`` in rows where other streams have
    ``NULL`` for those columns.  Arrow cannot round-trip ``float`` values
    through an ``IntegerType`` state schema, so we normalise here.
    """
    if not any(isinstance(f.dataType, _PANDAS_INT_TYPES) for f in schema.fields):
        return row_dict  # fast-path: no int columns
    result = dict(row_dict)
    for fld in schema.fields:
        if isinstance(fld.dataType, _PANDAS_INT_TYPES):
            val = result.get(fld.name)
            if isinstance(val, float) and not __import__("math").isnan(val):
                result[fld.name] = int(val)
    return result


class PandasStreamingJoinProcessor(StreamingJoinProcessor):
    """Stateful processor variant for use with ``transformWithStateInPandas``.

    This class has the identical join semantics and state-management logic as
    :class:`StreamingJoinProcessor`, but ``handleInputRows`` exchanges data as
    :class:`pandas.DataFrame` objects rather than :class:`~pyspark.sql.types.Row`
    objects, which is required by the ``transformWithStateInPandas`` API.

    All constructor parameters, state initialisation, deduplication, and output
    formatting are inherited unchanged.  The only difference is how rows enter
    and leave the method.

    Parameters
    ----------
    key_cols:
        Names of the grouping (join-key) columns.
    inputs:
        List of :class:`StreamInput` objects.
    output_schema:
        Schema for rows yielded by :meth:`handleInputRows`.
    output_mode:
        Controls how joined records are formatted.
    """

    def handleInputRows(  # type: ignore[override]
        self,
        key: Any,
        rows: Iterator[Any],  # Iterator[pd.DataFrame]
        timerValues: TimerValues,
    ) -> Iterator[Any]:  # Iterator[pd.DataFrame]
        """Process incoming pandas DataFrames for *key* and optionally emit
        joined records as a pandas DataFrame."""
        import pandas as pd

        known_types: set = set(self._specs.keys())

        # ── 1. Collect incoming rows by type ─────────────────────────────
        new_rows_by_type: Dict[str, List[tuple]] = {}
        for df in rows:
            # Detect the stream-type column.  When Arrow serialises the
            # DataFrame for the Python worker it may rename columns whose
            # names begin with '_' to a positional token (e.g. '_stream_type'
            # → '_2').  We locate the column by checking which column's
            # non-null values are all recognised stream-type names.
            stream_type_col: Optional[str] = None
            if _STREAM_TYPE_COL in df.columns:
                stream_type_col = _STREAM_TYPE_COL
            else:
                for col_name in df.columns:
                    col_vals = set(df[col_name].dropna().astype(str).unique())
                    if col_vals and col_vals.issubset(known_types):
                        stream_type_col = col_name
                        break
            if stream_type_col is None:
                continue

            for _, row_series in df.iterrows():
                # pandas represents None as NaN for numeric dtypes; normalise.
                row_dict: Dict[str, Any] = {
                    k: (
                        None
                        if (
                            v is None
                            or (isinstance(v, float) and pd.isna(v))
                        )
                        else v
                    )
                    for k, v in row_series.to_dict().items()
                }
                stream_type: str = row_dict.get(stream_type_col, "")
                if stream_type not in self._specs:
                    continue
                # Re-map the (possibly renamed) stream-type column so that
                # _dict_to_tuple can find data fields by their original names.
                if stream_type_col != _STREAM_TYPE_COL:
                    row_dict[_STREAM_TYPE_COL] = row_dict.pop(stream_type_col)
                # pandas promotes int columns to float64 when NaN values are
                # present (union of streams).  Cast back to int so that Arrow
                # can round-trip the values through the state store schema and
                # produce the correct output types.
                data_schema = self._data_schemas[stream_type]
                row_dict = _cast_pandas_int_fields(row_dict, data_schema)
                data_tuple = _dict_to_tuple(row_dict, data_schema)
                new_rows_by_type.setdefault(stream_type, []).append(data_tuple)

        # ── 2. Update state ───────────────────────────────────────────────
        for stream_type, data_tuples in new_rows_by_type.items():
            spec = self._specs[stream_type]
            state = self._states[stream_type]
            data_schema = self._data_schemas[stream_type]
            if spec.max_count == 1:
                self._update_value_state(spec, state, data_schema, data_tuples)
            elif spec.sub_key_cols:
                self._update_list_state_with_dedup(
                    spec, state, data_schema, data_tuples
                )
            else:
                state.appendList(data_tuples)

        # ── 3. Collect current state into memory ─────────────────────────
        current_state = self._collect_current_state()

        # ── 4. Check cardinality constraints ─────────────────────────────
        if not self._required_satisfied(current_state):
            return

        # ── 5. Emit joined rows as a pandas DataFrame ─────────────────────
        key_values = self._parse_key(key)
        output_rows = list(self._emit_fn(key_values, current_state))
        if output_rows:
            col_names = [f.name for f in self._output_schema.fields]
            output_dicts = [
                {c: row_obj.asDict(recursive=True).get(c) for c in col_names}
                for row_obj in output_rows
            ]
            yield pd.DataFrame(output_dicts, columns=col_names)



# ---------------------------------------------------------------------------
# DataFrame helper functions
# ---------------------------------------------------------------------------


def tag_stream(df: DataFrame, type_name: str) -> DataFrame:
    """Add a ``_stream_type`` literal column to *df*.

    Parameters
    ----------
    df:
        Input DataFrame (batch or streaming).
    type_name:
        Value to write into the ``_stream_type`` column.

    Returns
    -------
    :class:`~pyspark.sql.DataFrame`
    """
    return df.withColumn(_STREAM_TYPE_COL, F.lit(type_name))


def pack_to_struct(
    df: DataFrame,
    key_cols: List[str],
    struct_col_name: str = "data",
) -> DataFrame:
    """Collapse all non-key columns of *df* into a single
    :class:`~pyspark.sql.types.StructType` column.

    Parameters
    ----------
    df:
        Input DataFrame.
    key_cols:
        Column names to *exclude* from the struct (they remain as top-level
        columns in the result).
    struct_col_name:
        Name of the resulting struct column.

    Returns
    -------
    :class:`~pyspark.sql.DataFrame`
        ``key_cols`` columns plus one struct column named *struct_col_name*.

    Examples
    --------
    >>> packed = pack_to_struct(orders_df, key_cols=["order_id"], struct_col_name="order")
    """
    data_cols = [c for c in df.columns if c not in key_cols]
    struct_expr = F.struct(*[F.col(c) for c in data_cols]).alias(struct_col_name)
    return df.select(*[F.col(k) for k in key_cols], struct_expr)


def pack_to_variant(
    df: DataFrame,
    key_cols: List[str],
    variant_col_name: str = "data",
) -> DataFrame:
    """Collapse all non-key columns of *df* into a
    :class:`~pyspark.sql.types.VariantType` column (Spark 4+).

    Uses :func:`~pyspark.sql.functions.to_json` +
    :func:`~pyspark.sql.functions.parse_json` to produce a native ``VARIANT``
    value.

    Parameters
    ----------
    df:
        Input DataFrame.
    key_cols:
        Column names to *exclude* from the variant.
    variant_col_name:
        Name of the resulting variant column.

    Returns
    -------
    :class:`~pyspark.sql.DataFrame`
        ``key_cols`` columns plus one ``VARIANT`` column named *variant_col_name*.
    """
    data_cols = [c for c in df.columns if c not in key_cols]
    json_str = F.to_json(F.struct(*[F.col(c) for c in data_cols]))
    variant_expr = F.parse_json(json_str).alias(variant_col_name)
    return df.select(*[F.col(k) for k in key_cols], variant_expr)


def union_streams(*dfs: DataFrame) -> DataFrame:
    """Union multiple DataFrames with ``unionByName(allowMissingColumns=True)``.

    Each DataFrame should already carry a ``_stream_type`` column (added via
    :func:`tag_stream`).  Missing columns are filled with ``null``.

    Parameters
    ----------
    *dfs:
        Two or more DataFrames to union.

    Returns
    -------
    :class:`~pyspark.sql.DataFrame`

    Raises
    ------
    ValueError
        If no DataFrames are supplied.
    """
    if not dfs:
        raise ValueError("union_streams requires at least one DataFrame")
    result = dfs[0]
    for df in dfs[1:]:
        result = result.unionByName(df, allowMissingColumns=True)
    return result


# ---------------------------------------------------------------------------
# Higher-order factory functions (return df → df callables)
# ---------------------------------------------------------------------------


def make_pack_to_struct_transform(
    key_cols: List[str],
    struct_col_name: str = "data",
) -> Callable[[DataFrame], DataFrame]:
    """Return a ``DataFrame → DataFrame`` transform that calls :func:`pack_to_struct`.

    Useful as the ``transform`` argument of :class:`InputSpec`.

    Parameters
    ----------
    key_cols:
        Columns to keep outside the struct.
    struct_col_name:
        Name of the output struct column.

    Returns
    -------
    callable ``(DataFrame) -> DataFrame``

    Examples
    --------
    >>> inp = StreamInput(
    ...     orders_df, "order",
    ...     transform=make_pack_to_struct_transform(["order_id"], "order_data"),
    ... )
    """

    def _transform(df: DataFrame) -> DataFrame:
        return pack_to_struct(df, key_cols, struct_col_name)

    return _transform


def make_pack_to_variant_transform(
    key_cols: List[str],
    variant_col_name: str = "data",
) -> Callable[[DataFrame], DataFrame]:
    """Return a ``DataFrame → DataFrame`` transform that calls :func:`pack_to_variant`.

    Useful as the ``transform`` argument of :class:`InputSpec`.

    Parameters
    ----------
    key_cols:
        Columns to keep outside the variant.
    variant_col_name:
        Name of the output variant column.

    Returns
    -------
    callable ``(DataFrame) -> DataFrame``
    """

    def _transform(df: DataFrame) -> DataFrame:
        return pack_to_variant(df, key_cols, variant_col_name)

    return _transform


def make_transform_with_state(
    key_cols: List[str],
    inputs: List["StreamInput"],
    output_mode: Union[OutputMode, "OutputFormatter"] = OutputMode.STRUCT,
    output_schema: Optional[T.StructType] = None,
    time_mode: str = "None",
    use_pandas: bool = False,
) -> Callable[[DataFrame], DataFrame]:
    """Return a ``DataFrame → DataFrame`` transform that applies the stateful join.

    The returned callable expects a *unified* streaming DataFrame that has
    already been tagged and unioned (i.e. the output of
    :func:`union_streams`).  It groups by *key_cols*, applies
    ``transformWithState`` (or ``transformWithStateInPandas`` when
    *use_pandas* is ``True``), and — for :attr:`OutputMode.VARIANT` —
    converts the internal JSON-string columns to native ``VARIANT`` columns via
    :func:`~pyspark.sql.functions.parse_json`.

    Parameters
    ----------
    key_cols:
        Names of the grouping / join-key columns.
    inputs:
        List of :class:`StreamInput` objects describing each input stream.
        Schema is inferred from each ``StreamInput``'s DataFrame.
    output_mode:
        How joined records are laid out.  Accepts one of the built-in
        :class:`OutputMode` enum values **or** a custom
        :data:`OutputFormatter` callable
        ``(key_values: dict, current_state: dict) -> Iterator[Row]``.
        When a custom formatter is supplied, *output_schema* **must** also be
        provided so that ``transformWithState`` knows the row structure.
    output_schema:
        Explicit output schema.  If ``None``, inferred from *output_mode*
        and *inputs* using the appropriate ``build_*_schema`` function.
        **Required** when *output_mode* is a custom callable.
    time_mode:
        Spark ``transformWithState`` time mode: ``"None"`` (default),
        ``"ProcessingTime"``, or ``"EventTime"``.
    use_pandas:
        When ``True``, use :class:`PandasStreamingJoinProcessor` with
        ``transformWithStateInPandas`` instead of the default
        :class:`StreamingJoinProcessor` with ``transformWithState``.
        Both implementations produce identical output; choose the pandas
        variant when you prefer pandas-native row exchange.

    Returns
    -------
    callable ``(DataFrame) -> DataFrame``
    """
    is_custom = _is_custom_formatter(output_mode)

    if is_custom:
        if output_schema is None:
            raise ValueError(
                "output_schema is required when output_mode is a custom formatter callable. "
                "Either provide an explicit output_schema= or use one of the built-in "
                "OutputMode values (OutputMode.STRUCT, OutputMode.FLAT, OutputMode.VARIANT)."
            )
        internal_schema = output_schema
        apply_variant_postprocess = False
    else:
        om = OutputMode(output_mode)
        # Determine the final (user-visible) schema
        if output_schema is None:
            if om == OutputMode.FLAT:
                final_schema = build_flat_schema(key_cols, inputs)
            elif om == OutputMode.STRUCT:
                final_schema = build_struct_schema(key_cols, inputs)
            else:
                final_schema = build_variant_schema(key_cols, inputs)
        else:
            final_schema = output_schema

        # For VARIANT, the processor emits JSON strings; use StringType internally
        internal_schema = (
            _build_variant_schema_internal(key_cols, inputs)
            if om == OutputMode.VARIANT
            else final_schema
        )
        apply_variant_postprocess = om == OutputMode.VARIANT

    if use_pandas:
        processor: StatefulProcessor = PandasStreamingJoinProcessor(
            key_cols, inputs, internal_schema, output_mode
        )
    else:
        processor = StreamingJoinProcessor(key_cols, inputs, internal_schema, output_mode)

    def _transform(df: DataFrame) -> DataFrame:
        grouped = df.groupBy(*[F.col(k) for k in key_cols])
        if use_pandas:
            result: DataFrame = grouped.transformWithStateInPandas(
                processor,
                outputStructType=internal_schema,
                outputMode="update",
                timeMode=time_mode,
            )
        else:
            result = grouped.transformWithState(
                processor,
                outputStructType=internal_schema,
                outputMode="update",
                timeMode=time_mode,
            )
        if apply_variant_postprocess:
            for inp in inputs:
                result = result.withColumn(
                    inp.name, F.parse_json(F.col(inp.name))
                )
        return result

    return _transform


# ---------------------------------------------------------------------------
# High-level entry point
# ---------------------------------------------------------------------------


def stateful_streaming_join(
    inputs: Union[List["StreamInput"], Dict[str, DataFrame]],
    key_cols: List[str],
    specs: Optional[List[InputSpec]] = None,
    output_mode: Union[OutputMode, "OutputFormatter"] = OutputMode.STRUCT,
    output_schema: Optional[T.StructType] = None,
    time_mode: str = "None",
    use_pandas: bool = False,
) -> DataFrame:
    """Perform a stateful streaming join across multiple input streams.

    This is the primary high-level API.  It accepts either a list of
    :class:`StreamInput` objects (**recommended**) or the legacy
    ``streams`` dict + ``specs`` list pair.

    Internally it:

    1. Applies any per-spec ``transform`` callables to the raw DataFrames.
    2. Tags each stream with its type name via :func:`tag_stream`.
    3. Unions all tagged streams with :func:`union_streams`.
    4. Applies :func:`make_transform_with_state` to produce the joined stream.

    Parameters
    ----------
    inputs:
        **Preferred form** — a list of :class:`StreamInput` objects, each
        bundling a DataFrame with its join configuration.  Schema is
        inferred automatically from each DataFrame, so you do not need to
        provide it separately.

        **Legacy form** — a ``{spec_name: DataFrame}`` mapping.  When this
        form is used, *specs* must also be provided.  Each key must match
        the ``name`` of exactly one entry in *specs*.
    key_cols:
        Names of the join-key columns (present in all input streams).
    specs:
        List of :class:`InputSpec` objects describing each input stream.
        Required only when *inputs* is a dict.
    output_mode:
        How joined records are laid out in the output.  Accepts one of the
        built-in :class:`OutputMode` enum values or a custom
        :data:`OutputFormatter` callable.
    output_schema:
        Explicit output schema (optional; inferred when ``None`` for
        built-in output modes).  **Required** when *output_mode* is a
        custom callable.
    time_mode:
        Spark ``transformWithState`` time mode.
    use_pandas:
        When ``True``, delegates to ``transformWithStateInPandas`` via
        :class:`PandasStreamingJoinProcessor`.  The output is identical to
        the default (``False``) behaviour; choose the pandas variant when
        you prefer pandas-native row exchange.

    Returns
    -------
    :class:`~pyspark.sql.DataFrame`
        Streaming DataFrame of joined records.

    Raises
    ------
    ValueError
        If a DataFrame is missing for any declared spec, or if *specs* is
        not provided when using the legacy dict form.

    Examples
    --------
    **Preferred — using StreamInput (schema inferred automatically):**

    >>> from spark4_streaming_joins import StreamInput, OutputMode, stateful_streaming_join
    >>>
    >>> result = stateful_streaming_join(
    ...     inputs=[
    ...         StreamInput(orders_df, "order", min_count=1, max_count=1),
    ...         StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ...     ],
    ...     key_cols=["order_id"],
    ...     output_mode=OutputMode.STRUCT,
    ... )

    **Using the pandas implementation (drop-in replacement):**

    >>> result = stateful_streaming_join(
    ...     inputs=[
    ...         StreamInput(orders_df, "order", min_count=1, max_count=1),
    ...         StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ...     ],
    ...     key_cols=["order_id"],
    ...     output_mode=OutputMode.STRUCT,
    ...     use_pandas=True,
    ... )

    **Legacy — using streams dict + InputSpec list:**

    >>> from pyspark.sql import types as T
    >>> from spark4_streaming_joins import InputSpec, OutputMode, stateful_streaming_join
    >>>
    >>> specs = [
    ...     InputSpec("order", order_schema, min_count=1, max_count=1),
    ...     InputSpec("item",  item_schema,  min_count=1, max_count=None),
    ... ]
    >>> result = stateful_streaming_join(
    ...     streams={"order": orders_df, "item": items_df},
    ...     key_cols=["order_id"],
    ...     specs=specs,
    ...     output_mode=OutputMode.STRUCT,
    ... )
    """
    # ── Normalise input to (stream_inputs, tagged_dfs) ────────────────────────
    if isinstance(inputs, list):
        # New API: List[StreamInput]
        stream_inputs: List[StreamInput] = inputs
        tagged: List[DataFrame] = [
            tag_stream(inp.get_df(), inp.name) for inp in stream_inputs
        ]
    else:
        # Legacy API: streams dict + specs list
        streams: Dict[str, DataFrame] = inputs
        if specs is None:
            raise ValueError(
                "specs must be provided when inputs is a dict of DataFrames. "
                "Use a list of StreamInput objects to avoid providing specs separately."
            )
        stream_inputs = []
        for spec in specs:
            df = streams.get(spec.name)
            if df is None:
                raise ValueError(
                    f"No DataFrame provided for InputSpec '{spec.name}'"
                )
            stream_inputs.append(
                StreamInput(
                    df=df,
                    name=spec.name,
                    min_count=spec.min_count,
                    max_count=spec.max_count,
                    transform=spec.transform,
                    sub_key_cols=spec.sub_key_cols,
                    # comparator is already built from order_cols by InputSpec.__post_init__
                    comparator=spec.comparator,
                )
            )
        tagged = [tag_stream(inp.get_df(), inp.name) for inp in stream_inputs]

    unified = union_streams(*tagged)
    transform_fn = make_transform_with_state(
        key_cols, stream_inputs, output_mode, output_schema, time_mode,
        use_pandas=use_pandas,
    )
    return transform_fn(unified)
