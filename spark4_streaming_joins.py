"""
spark4_streaming_joins
======================
A PySpark 4 library for multi-input stateful streaming joins using the
``transformWithState`` API.

Public surface
--------------
Classes
    InputSpec           – per-input-type configuration
    OutputMode          – how the joined record is laid out
    StreamingJoinProcessor – core :class:`StatefulProcessor` subclass

Comparator helpers
    make_sequence_comparator – build a major-to-minor column comparator

Schema helpers
    build_flat_schema   – schema for OutputMode.FLAT
    build_struct_schema – schema for OutputMode.STRUCT
    build_variant_schema – schema for OutputMode.VARIANT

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
from dataclasses import dataclass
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
    """

    FLAT = "flat"
    STRUCT = "struct"
    VARIANT = "variant"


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
    schema:
        Full :class:`~pyspark.sql.types.StructType` of the input stream,
        *including* the key columns.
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
    schema: T.StructType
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
# Internal schema / column-name helpers
# ---------------------------------------------------------------------------


def _key_fields(key_cols: List[str], specs: List[InputSpec]) -> List[T.StructField]:
    """Return the :class:`~pyspark.sql.types.StructField` objects for *key_cols*,
    sourced from the first spec that declares each key column."""
    key_field_map: Dict[str, T.StructField] = {}
    for spec in specs:
        for f in spec.schema.fields:
            if f.name in key_cols and f.name not in key_field_map:
                key_field_map[f.name] = f
    missing = [k for k in key_cols if k not in key_field_map]
    if missing:
        raise ValueError(
            f"Key column(s) {missing} not found in any InputSpec schema"
        )
    return [key_field_map[k] for k in key_cols]


def _data_fields(spec: InputSpec, key_cols: List[str]) -> T.StructType:
    """Return the sub-schema of *non-key* fields for ``spec``."""
    return T.StructType(
        [f for f in spec.schema.fields if f.name not in key_cols]
    )


def _build_flat_column_map(
    key_cols: List[str], specs: List[InputSpec]
) -> Dict[Tuple[str, str], str]:
    """Return a mapping ``(spec_name, field_name) -> output_column_name``.

    Non-key field names that appear in more than one spec are disambiguated
    by prefixing with the spec name: ``{spec_name}_{field_name}``.
    Key columns are excluded from the map.
    """
    name_counts: Dict[str, int] = {}
    for spec in specs:
        for f in spec.schema.fields:
            if f.name not in key_cols:
                name_counts[f.name] = name_counts.get(f.name, 0) + 1
    collision_fields = {name for name, cnt in name_counts.items() if cnt > 1}

    col_map: Dict[Tuple[str, str], str] = {}
    for spec in specs:
        for f in spec.schema.fields:
            if f.name in key_cols:
                continue
            out_name = (
                f"{spec.name}_{f.name}"
                if f.name in collision_fields
                else f.name
            )
            col_map[(spec.name, f.name)] = out_name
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


def build_flat_schema(key_cols: List[str], specs: List[InputSpec]) -> T.StructType:
    """Build the output schema for :attr:`OutputMode.FLAT`.

    All non-key fields from every input type are flattened into a single row.
    Duplicate field names are disambiguated with a ``{type}_{field}`` prefix.

    Parameters
    ----------
    key_cols:
        Names of the join key columns (shared across all input types).
    specs:
        List of :class:`InputSpec` objects.

    Returns
    -------
    :class:`~pyspark.sql.types.StructType`
    """
    col_map = _build_flat_column_map(key_cols, specs)
    key_fields_list = _key_fields(key_cols, specs)
    seen_out: Dict[str, T.StructField] = {}
    for spec in specs:
        for f in spec.schema.fields:
            if f.name in key_cols:
                continue
            out_name = col_map[(spec.name, f.name)]
            if out_name not in seen_out:
                seen_out[out_name] = T.StructField(
                    out_name, f.dataType, nullable=True
                )
    return T.StructType(key_fields_list + list(seen_out.values()))


def build_struct_schema(key_cols: List[str], specs: List[InputSpec]) -> T.StructType:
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
    specs:
        List of :class:`InputSpec` objects.

    Returns
    -------
    :class:`~pyspark.sql.types.StructType`
    """
    key_fields_list = _key_fields(key_cols, specs)
    data_struct_fields: List[T.StructField] = []
    for spec in specs:
        element_type = _data_fields(spec, key_cols)
        if spec.max_count is None:
            col_type: T.DataType = T.ArrayType(element_type, containsNull=False)
        else:
            col_type = element_type
        data_struct_fields.append(T.StructField(spec.name, col_type, nullable=True))
    return T.StructType(key_fields_list + data_struct_fields)


def build_variant_schema(key_cols: List[str], specs: List[InputSpec]) -> T.StructType:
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
    specs:
        List of :class:`InputSpec` objects.

    Returns
    -------
    :class:`~pyspark.sql.types.StructType`
    """
    key_fields_list = _key_fields(key_cols, specs)
    variant_fields = [
        T.StructField(spec.name, T.VariantType(), nullable=True) for spec in specs
    ]
    return T.StructType(key_fields_list + variant_fields)


def _build_variant_schema_internal(
    key_cols: List[str], specs: List[InputSpec]
) -> T.StructType:
    """Like :func:`build_variant_schema` but uses ``StringType`` for variant
    columns so the processor can yield plain JSON strings."""
    key_fields_list = _key_fields(key_cols, specs)
    variant_fields = [
        T.StructField(spec.name, T.StringType(), nullable=True) for spec in specs
    ]
    return T.StructType(key_fields_list + variant_fields)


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
    specs:
        List of :class:`InputSpec` objects describing each input stream type.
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
        specs: List[InputSpec],
        output_schema: T.StructType,
        output_mode: OutputMode = OutputMode.STRUCT,
    ) -> None:
        self._key_cols: List[str] = key_cols
        self._spec_list: List[InputSpec] = specs
        self._specs: Dict[str, InputSpec] = {s.name: s for s in specs}
        self._output_schema: T.StructType = output_schema
        self._output_mode: OutputMode = OutputMode(output_mode)
        self._flat_col_map: Dict[Tuple[str, str], str] = (
            _build_flat_column_map(key_cols, specs)
            if self._output_mode == OutputMode.FLAT
            else {}
        )
        # data schemas per spec (computed once, used for tuple ↔ dict conversion)
        self._data_schemas: Dict[str, T.StructType] = {
            spec.name: _data_fields(spec, key_cols) for spec in specs
        }
        # populated in init()
        self._states: Dict[str, Any] = {}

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
        spec: InputSpec,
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
        spec: InputSpec,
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
        """Yield formatted output rows.

        * :attr:`OutputMode.FLAT` – Cartesian product of all per-type record
          lists (one row per combination).
        * :attr:`OutputMode.STRUCT` / :attr:`OutputMode.VARIANT` – a single
          output row where ``max_count=None`` specs appear as array columns
          and ``max_count=1`` specs appear as scalar struct/variant columns.
        """
        if self._output_mode == OutputMode.FLAT:
            # Cartesian product – one row per per-type combination
            type_record_lists: List[List[Optional[Dict[str, Any]]]] = []
            for spec in self._spec_list:
                records: List[Optional[Dict[str, Any]]] = (
                    current_state.get(spec.name) or [None]
                )
                type_record_lists.append(records)
            names = [spec.name for spec in self._spec_list]
            for combo in _cartesian(*type_record_lists):
                data_by_type: Dict[str, Optional[Dict[str, Any]]] = dict(
                    zip(names, combo)
                )
                yield self._format_flat(key_values, data_by_type)
        else:
            # Single output row with arrays for many-side specs
            data_by_type_array: Dict[str, Any] = {}
            for spec in self._spec_list:
                records = current_state.get(spec.name, [])
                if spec.max_count is None:
                    data_by_type_array[spec.name] = records  # list of dicts
                else:
                    data_by_type_array[spec.name] = (
                        records[0] if records else None
                    )
            if self._output_mode == OutputMode.STRUCT:
                yield self._format_struct(key_values, data_by_type_array)
            else:
                yield self._format_variant(key_values, data_by_type_array)

    def _format_flat(
        self,
        key_values: Dict[str, Any],
        data_by_type: Dict[str, Optional[Dict[str, Any]]],
    ) -> Row:
        row_dict: Dict[str, Any] = dict(key_values)
        for spec in self._spec_list:
            data = data_by_type.get(spec.name) or {}
            for orig_name, value in data.items():
                out_name = self._flat_col_map.get(
                    (spec.name, orig_name), orig_name
                )
                row_dict[out_name] = value
        return Row(**{f.name: row_dict.get(f.name) for f in self._output_schema.fields})

    def _format_struct(
        self,
        key_values: Dict[str, Any],
        data_by_type: Dict[str, Any],
    ) -> Row:
        """Format a single output row in STRUCT mode.

        For ``max_count=1`` specs, *data_by_type[name]* is a single dict or
        ``None``.  For ``max_count=None`` specs, it is a list of dicts (may
        be empty).
        """
        row_dict: Dict[str, Any] = dict(key_values)
        for spec in self._spec_list:
            data = data_by_type.get(spec.name)
            data_schema = self._data_schemas[spec.name]
            if spec.max_count is None:
                records: List[Dict[str, Any]] = data or []
                row_dict[spec.name] = (
                    [
                        Row(**{f.name: rec.get(f.name) for f in data_schema.fields})
                        for rec in records
                    ]
                    if records
                    else None
                )
            else:
                if data is None:
                    row_dict[spec.name] = None
                else:
                    row_dict[spec.name] = Row(
                        **{f.name: data.get(f.name) for f in data_schema.fields}
                    )
        return Row(**{f.name: row_dict.get(f.name) for f in self._output_schema.fields})

    def _format_variant(
        self,
        key_values: Dict[str, Any],
        data_by_type: Dict[str, Any],
    ) -> Row:
        """Format a single output row in VARIANT mode (internal JSON strings).

        For ``max_count=None`` specs the column value is a JSON *array*
        string; :func:`make_transform_with_state` converts it to a native
        ``VARIANT`` via :func:`~pyspark.sql.functions.parse_json`.
        """
        row_dict: Dict[str, Any] = dict(key_values)
        for spec in self._spec_list:
            data = data_by_type.get(spec.name)
            if spec.max_count is None:
                records = data or []
                row_dict[spec.name] = json.dumps(records) if records else None
            else:
                row_dict[spec.name] = json.dumps(data) if data is not None else None
        return Row(**{f.name: row_dict.get(f.name) for f in self._output_schema.fields})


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
    >>> spec = InputSpec(
    ...     name="order",
    ...     schema=order_schema,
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
    specs: List[InputSpec],
    output_mode: OutputMode = OutputMode.STRUCT,
    output_schema: Optional[T.StructType] = None,
    time_mode: str = "None",
) -> Callable[[DataFrame], DataFrame]:
    """Return a ``DataFrame → DataFrame`` transform that applies the stateful join.

    The returned callable expects a *grouped* streaming DataFrame that has
    already been tagged and unioned (i.e. the output of
    :func:`union_streams` grouped by *key_cols*).  It applies
    ``transformWithState`` and, for :attr:`OutputMode.VARIANT`, converts the
    internal JSON-string columns to native ``VARIANT`` columns via
    :func:`~pyspark.sql.functions.parse_json`.

    Parameters
    ----------
    key_cols:
        Names of the grouping / join-key columns.
    specs:
        List of :class:`InputSpec` objects describing each input stream.
    output_mode:
        How joined records are laid out.
    output_schema:
        Explicit output schema.  If ``None``, inferred from *output_mode* and
        *specs* using the appropriate ``build_*_schema`` function.
    time_mode:
        Spark ``transformWithState`` time mode: ``"None"`` (default),
        ``"ProcessingTime"``, or ``"EventTime"``.

    Returns
    -------
    callable ``(DataFrame) -> DataFrame``
    """
    om = OutputMode(output_mode)

    # Determine the final (user-visible) schema
    if output_schema is None:
        if om == OutputMode.FLAT:
            final_schema = build_flat_schema(key_cols, specs)
        elif om == OutputMode.STRUCT:
            final_schema = build_struct_schema(key_cols, specs)
        else:
            final_schema = build_variant_schema(key_cols, specs)
    else:
        final_schema = output_schema

    # For VARIANT, the processor emits JSON strings; use StringType internally
    internal_schema = (
        _build_variant_schema_internal(key_cols, specs)
        if om == OutputMode.VARIANT
        else final_schema
    )

    processor = StreamingJoinProcessor(key_cols, specs, internal_schema, om)

    def _transform(df: DataFrame) -> DataFrame:
        grouped = df.groupBy(*[F.col(k) for k in key_cols])
        result: DataFrame = grouped.transformWithState(
            processor,
            outputStructType=internal_schema,
            outputMode="update",
            timeMode=time_mode,
        )
        if om == OutputMode.VARIANT:
            for spec in specs:
                result = result.withColumn(
                    spec.name, F.parse_json(F.col(spec.name))
                )
        return result

    return _transform


# ---------------------------------------------------------------------------
# High-level entry point
# ---------------------------------------------------------------------------


def stateful_streaming_join(
    streams: Dict[str, DataFrame],
    key_cols: List[str],
    specs: List[InputSpec],
    output_mode: OutputMode = OutputMode.STRUCT,
    output_schema: Optional[T.StructType] = None,
    time_mode: str = "None",
) -> DataFrame:
    """Perform a stateful streaming join across multiple input streams.

    This is the primary high-level API.  Internally it:

    1. Applies any per-spec ``transform`` callables to the raw DataFrames.
    2. Tags each stream with its type name via :func:`tag_stream`.
    3. Unions all tagged streams with :func:`union_streams`.
    4. Applies :func:`make_transform_with_state` to produce the joined stream.

    Parameters
    ----------
    streams:
        ``{spec_name: DataFrame}`` mapping.  Each key must match the ``name``
        of exactly one entry in *specs*.
    key_cols:
        Names of the join-key columns (present in all input streams).
    specs:
        List of :class:`InputSpec` objects describing each input stream.
    output_mode:
        How joined records are laid out in the output.
    output_schema:
        Explicit output schema (optional; inferred when ``None``).
    time_mode:
        Spark ``transformWithState`` time mode.

    Returns
    -------
    :class:`~pyspark.sql.DataFrame`
        Streaming DataFrame of joined records.

    Raises
    ------
    ValueError
        If a DataFrame is missing for any declared spec.

    Examples
    --------
    >>> from pyspark.sql import types as T
    >>> from spark4_streaming_joins import InputSpec, OutputMode, stateful_streaming_join
    >>>
    >>> order_schema = T.StructType([
    ...     T.StructField("order_id", T.StringType()),
    ...     T.StructField("total", T.DoubleType()),
    ... ])
    >>> item_schema = T.StructType([
    ...     T.StructField("order_id", T.StringType()),
    ...     T.StructField("sku", T.StringType()),
    ...     T.StructField("qty", T.IntegerType()),
    ... ])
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
    >>> # result schema: order_id | order{total} | item ARRAY<struct<sku, qty>>
    """
    tagged: List[DataFrame] = []
    for spec in specs:
        df = streams.get(spec.name)
        if df is None:
            raise ValueError(
                f"No DataFrame provided for InputSpec '{spec.name}'"
            )
        if spec.transform is not None:
            df = spec.transform(df)
        df = tag_stream(df, spec.name)
        tagged.append(df)

    unified = union_streams(*tagged)
    transform_fn = make_transform_with_state(
        key_cols, specs, output_mode, output_schema, time_mode
    )
    return transform_fn(unified)
