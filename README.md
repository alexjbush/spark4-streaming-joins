# spark4-streaming-joins

A PySpark 4 library for **stateful streaming joins** across multiple input stream types, built on the Spark 4 [`transformWithState`](https://docs.databricks.com/aws/en/stateful-applications/) and `transformWithStateInPandas` APIs.  A complete equivalent implementation is also available for **Scala**.

---

## Table of contents

1. [Overview](#overview)
2. [Installation](#installation)
3. [Spark session configuration](#spark-session-configuration)
4. [Quick start — three-stream join](#quick-start--three-stream-join)
5. [Configuration reference](#configuration-reference)
   - [StreamInput (recommended)](#streaminput-recommended)
   - [InputSpec (lower-level)](#inputspec-lower-level)
   - [OutputMode](#outputmode)
   - [Custom output formatters](#custom-output-formatters)
6. [Output mode examples](#output-mode-examples)
   - [STRUCT (default)](#struct-mode-default)
   - [FLAT](#flat-mode)
   - [VARIANT](#variant-mode-spark-4)
7. [Deduplication](#deduplication)
   - [Sequence comparator](#sequence-comparator)
   - [Deduplicating single-record streams (max\_count=1)](#deduplicating-single-record-streams-max_count1)
   - [Deduplicating multi-record streams with sub-keys (max\_count=None)](#deduplicating-multi-record-streams-with-sub-keys-max_countnone)
8. [DataFrame helpers](#dataframe-helpers)
   - [tag\_stream](#tag_stream)
   - [pack\_to\_struct](#pack_to_struct)
   - [pack\_to\_variant](#pack_to_variant)
   - [union\_streams](#union_streams)
9. [Factory functions](#factory-functions)
   - [make\_transform\_with\_state](#make_transform_with_state)
   - [make\_flat\_output / make\_struct\_output / make\_variant\_output](#output-formatter-factories)
   - [make\_pack\_to\_struct\_transform](#make_pack_to_struct_transform)
   - [make\_pack\_to\_variant\_transform](#make_pack_to_variant_transform)
10. [Schema builders](#schema-builders)
11. [Advanced patterns](#advanced-patterns)
    - [Per-stream transforms](#per-stream-transforms)
    - [Composite join keys](#composite-join-keys)
    - [Optional streams](#optional-streams)
    - [Building the pipeline manually](#building-the-pipeline-manually)
12. [Pandas implementation (`transformWithStateInPandas`)](#pandas-implementation)
13. [Scala implementation](#scala-implementation)
14. [Public API reference](#public-api-reference)
15. [Running the tests](#running-the-tests)

---

## Overview

`spark4_streaming_joins` lets you declare **how** multiple event streams relate to each other and handles all the `transformWithState` plumbing automatically.

Key concepts:

- **`StreamInput`** — the **recommended** way to declare an input: combines a DataFrame with its cardinality, deduplication, and transform settings.  The schema is **inferred automatically** from the DataFrame.
- **`InputSpec`** — lower-level configuration object used with the `StreamingJoinProcessor` directly.  Schema must be provided explicitly.
- **`OutputMode`** — controls the shape of the joined output row (`STRUCT`, `FLAT`, or `VARIANT`).  You can also pass a **custom formatter callable** for completely bespoke output.
- **`stateful_streaming_join`** — the single high-level entry point that wires everything together.

For each grouping key the library:
1. Stores each incoming record in per-type state (`ValueState` for `max_count=1`; `ListState` with optional sub-key deduplication for `max_count=None`).
2. Waits until every *required* stream type has at least one record in state.
3. Emits **one output row per key** (STRUCT/VARIANT modes) where `max_count=None` specs appear as **array columns** and `max_count=1` specs appear as scalar struct/variant columns.  In FLAT mode the Cartesian product is still used.
4. *Optional* stream types with no records contribute a `null` rather than suppressing output.

---

## Installation

Copy `spark4_streaming_joins.py` into your project (or add it to your `PYTHONPATH`).

**Runtime dependencies** (PySpark 4 environment):

```bash
pip install pyspark>=4.0 pandas pyarrow grpcio "protobuf>=5.0"
```

---

## Spark session configuration

`transformWithState` requires the **RocksDB** state store provider (the default HDFS-backed provider does not support multiple column families).

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("my-streaming-join")
    # Required for transformWithState
    .config(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    )
    # Recommended for local development / unit tests
    .config("spark.driver.host", "localhost")
    .getOrCreate()
)
```

---

## Quick start — three-stream join

Imagine you have three Kafka topics:
- **`orders`** — one record per order (customer, total)
- **`items`** — multiple line items per order (sku, quantity, price)
- **`payments`** — one payment event per order (method, status)

You want a single joined stream that emits a complete view of each order the moment all three stream types have contributed at least one record.  
In `STRUCT` mode, all items for an order are returned as an **array** in a single output row.

```python
from pyspark.sql import functions as F, types as T
from spark4_streaming_joins import StreamInput, OutputMode, stateful_streaming_join

# ── 1. Read your streaming DataFrames ────────────────────────────────────────

def read_kafka(topic, schema):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "broker:9092")
        .option("subscribe", topic)
        .load()
        .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
        .select("d.*")
    )

order_schema = T.StructType([
    T.StructField("order_id",  T.StringType(),  nullable=False),
    T.StructField("customer",  T.StringType(),  nullable=True),
    T.StructField("total",     T.DoubleType(),  nullable=True),
])
item_schema = T.StructType([
    T.StructField("order_id",  T.StringType(),  nullable=False),
    T.StructField("sku",       T.StringType(),  nullable=True),
    T.StructField("qty",       T.IntegerType(), nullable=True),
    T.StructField("price",     T.DoubleType(),  nullable=True),
])
payment_schema = T.StructType([
    T.StructField("order_id",  T.StringType(),  nullable=False),
    T.StructField("method",    T.StringType(),  nullable=True),
    T.StructField("status",    T.StringType(),  nullable=True),
])

orders_df   = read_kafka("orders",   order_schema)
items_df    = read_kafka("items",    item_schema)
payments_df = read_kafka("payments", payment_schema)

# ── 2. Run the join — schema is inferred from each DataFrame ──────────────────

result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df,   "order",   min_count=1, max_count=1),
        StreamInput(items_df,    "item",    min_count=1, max_count=None),
        StreamInput(payments_df, "payment", min_count=1, max_count=1),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
)

# ── 3. Write the output ───────────────────────────────────────────────────────

result.writeStream \
    .outputMode("update") \
    .format("delta") \
    .option("checkpointLocation", "/checkpoints/order-join") \
    .start("/tables/order-complete")
```

**Output schema** (STRUCT mode):

```
root
 |-- order_id: string (not null)
 |-- order:    struct<customer: string, total: double>
 |-- item:     array<struct<sku: string, qty: int, price: double>>
 |-- payment:  struct<method: string, status: string>
```

Because `item` has `max_count=None`, **one output row is emitted per key** and the `item` column contains an array of all accumulated item records.  
`order` and `payment` (both `max_count=1`) are scalar struct columns.

---

## Configuration reference

### StreamInput (recommended)

`StreamInput` is the preferred way to declare an input stream.  It combines the DataFrame with its join configuration in a single object, and **infers the schema automatically** from the DataFrame — no separate schema declaration needed.

```python
@dataclass
class StreamInput:
    df:           DataFrame
    name:         str
    min_count:    int                                              = 0
    max_count:    Optional[int]                                    = 1
    transform:    Optional[Callable[[DataFrame], DataFrame]]      = None
    sub_key_cols: Optional[List[str]]                             = None
    order_cols:   Optional[List[str]]                             = None
    comparator:   Optional[Callable[[dict, dict], bool]]          = None
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `df` | `DataFrame` | — | **Required.** The streaming (or batch) DataFrame for this input. |
| `name` | `str` | — | **Required.** Unique identifier — used as the `_stream_type` tag and as the nested column name in output. |
| `min_count` | `int` | `0` | `0` = optional, `1` = required. |
| `max_count` | `int \| None` | `1` | `1` = scalar `ValueState`, `None` = `ListState` / array output. |
| `transform` | `callable` | `None` | Optional `(DataFrame) → DataFrame` applied before joining.  Schema is inferred **after** the transform. |
| `sub_key_cols` | `list[str] \| None` | `None` | Secondary key for deduplication.  Requires `max_count=None`. |
| `order_cols` | `list[str] \| None` | `None` | Columns for ordering — auto-builds a `make_sequence_comparator`. |
| `comparator` | `callable \| None` | `None` | `(new: dict, stored: dict) → bool` — custom ordering function. |

The schema is always available via `stream_input.schema` and the (possibly transformed) DataFrame via `stream_input.get_df()`.  Convert to a lower-level `InputSpec` with `stream_input.to_spec()`.

---

### InputSpec (lower-level)

`InputSpec` is the lower-level configuration object.  It carries join configuration but not the stream schema — use `StreamInput` (which infers schema automatically from the DataFrame) for the recommended approach.

```python
@dataclass
class InputSpec:
    name:         str
    min_count:    int                                              = 0
    max_count:    Optional[int]                                    = 1
    transform:    Optional[Callable[[DataFrame], DataFrame]]      = None
    sub_key_cols: Optional[List[str]]                             = None
    order_cols:   Optional[List[str]]                             = None
    comparator:   Optional[Callable[[dict, dict], bool]]          = None
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | — | **Required.** Unique identifier for this stream. Used as the `_stream_type` tag value and as the nested column name in `STRUCT`/`VARIANT` output. |
| `min_count` | `int` | `0` | `0` = optional (emits `null` if no record exists yet). `1` = required (output is suppressed until at least one record arrives). |
| `max_count` | `int \| None` | `1` | `1` = keep only the latest record per key (`ValueState`). `None` = keep records per key, deduplicated by `sub_key_cols` when set (`ListState`). In STRUCT/VARIANT output, `max_count=None` columns become **arrays**. |
| `transform` | `callable` | `None` | Optional `(DataFrame) → DataFrame` applied to the raw input **before** tagging/unioning. When using `StreamInput`, schema is inferred after the transform. |
| `sub_key_cols` | `list[str] \| None` | `None` | Sub-key columns for deduplication within a `max_count=None` stream. One record is kept per unique sub-key combination. Requires `max_count=None`. |
| `order_cols` | `list[str] \| None` | `None` | Column(s) that determine the "newest" record. When provided, a default major-to-minor `make_sequence_comparator` is built automatically. Used for both `max_count=1` (decide whether to replace stored record) and `max_count=None` with `sub_key_cols` (decide whether to replace a stored sub-key record). |
| `comparator` | `callable \| None` | `None` | `(new: dict, stored: dict) → bool`. Returns `True` when the incoming record should replace the stored one. If `None` and `order_cols` is set, built automatically. If both are `None`, no deduplication ordering is applied. |

#### `min_count` — required vs optional streams

```python
# Required — output is withheld until this stream provides a record for the key
StreamInput(orders_df, "order", min_count=1)

# Optional — output is emitted even if this stream has no record yet;
#            the corresponding output column will be null
StreamInput(metadata_df, "metadata", min_count=0)
```

#### `max_count` — scalar vs array output

```python
# Scalar (max_count=1): output column is struct<…>
# Keeps only the latest record for each key
StreamInput(payments_df, "payment", max_count=1)

# Array (max_count=None): output column is array<struct<…>>
# Keeps all records; use sub_key_cols + order_cols for deduplication
StreamInput(items_df, "item", max_count=None)
```

#### `transform` — reshape before joining

When you supply a `transform`, the schema is automatically inferred from the DataFrame **after** the transform is applied:

```python
from pyspark.sql import functions as F

def enrich_item(df):
    return df.withColumn("line_total", F.col("qty") * F.col("price"))

# No explicit schema needed — it is inferred from enrich_item(items_df)
StreamInput(items_df, "item", min_count=1, max_count=None, transform=enrich_item)
```

---

### OutputMode

| Mode | Value | Output shape |
|------|-------|-------------|
| `OutputMode.STRUCT` | `"struct"` | Key columns + one nullable column per input type. `max_count=1` → `struct<…>`. `max_count=None` → `array<struct<…>>`. |
| `OutputMode.FLAT` | `"flat"` | All fields merged into a single flat row; Cartesian product for `max_count=None` streams. Field-name collisions are resolved by prefixing with the stream name: `{stream}_{field}`. |
| `OutputMode.VARIANT` | `"variant"` | Key columns + one native Spark 4 `VARIANT` column per input type. `max_count=None` stores a JSON array. |

In addition to the three built-in modes, you can pass **any callable** as `output_mode` — see [Custom output formatters](#custom-output-formatters) below.

---

### Custom output formatters

The three built-in `OutputMode` values cover the most common output shapes.  For any other layout, pass a **custom formatter callable** instead.

A formatter has the signature:

```python
def my_formatter(
    key_values:    dict,                    # {col: value} for each join-key column
    current_state: dict[str, list[dict]],   # {spec_name: [record_dict, ...]}
) -> Iterator[Row]:
    ...
```

`current_state` always contains a **list** per spec (empty when no records are present, even for `max_count=1` specs).

```python
from pyspark.sql import Row, types as T
from spark4_streaming_joins import (
    StreamInput, stateful_streaming_join,
    build_struct_schema, make_transform_with_state,
)

# Custom output: key + order customer + item count
output_schema = T.StructType([
    T.StructField("order_id",  T.StringType()),
    T.StructField("customer",  T.StringType()),
    T.StructField("item_count", T.IntegerType()),
])

def my_formatter(key_values, current_state):
    order = (current_state.get("order") or [{}])[0]
    items = current_state.get("item") or []
    yield Row(
        order_id   = key_values["order_id"],
        customer   = order.get("customer"),
        item_count = len(items),
    )

inputs = [
    StreamInput(orders_df, "order", min_count=1, max_count=1),
    StreamInput(items_df,  "item",  min_count=1, max_count=None),
]

# output_schema is required when using a custom formatter
unified = union_streams(tag_stream(orders_df, "order"), tag_stream(items_df, "item"))
result = make_transform_with_state(
    key_cols=["order_id"],
    inputs=inputs,
    output_mode=my_formatter,
    output_schema=output_schema,
)(unified)
```

#### Building on the built-in formatters

The built-in formatters are exposed as factory functions so you can reuse them as a base:

```python
from spark4_streaming_joins import make_struct_output, make_flat_output, make_variant_output

# Default STRUCT formatter
emit = make_struct_output(key_cols, inputs)

# Wrap it to add post-processing
def my_formatter(key_values, current_state):
    for row in emit(key_values, current_state):
        # add a derived column
        yield Row(**row.asDict(), audit_ts=int(time.time()))
```

| Factory | Signature | Description |
|---------|-----------|-------------|
| `make_flat_output` | `(key_cols, inputs, output_schema=None)` | Built-in FLAT layout. |
| `make_struct_output` | `(key_cols, inputs, output_schema=None)` | Built-in STRUCT layout. |
| `make_variant_output` | `(key_cols, inputs, output_schema=None)` | Built-in VARIANT layout (internal JSON strings; `parse_json` applied by `make_transform_with_state`). |

---

## Output mode examples

### STRUCT mode (default)

Each `max_count=1` stream produces a scalar struct column; each `max_count=None` stream produces an **array** column.

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df, "order", min_count=1, max_count=1),
        StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
)
# Schema: order_id | order{customer, total} | item ARRAY<struct<sku, qty, price>>
# One output row per key; item contains all accumulated item records
```

Querying the array column:

```python
result.select(
    "order_id",
    "order.customer",
    F.explode("item").alias("i"),
).select("order_id", "customer", "i.sku", "i.qty")
```

---

### FLAT mode

All fields are merged into a single wide row. `max_count=None` streams still produce the Cartesian product (one flat row per item record).

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df, "order", min_count=1, max_count=1),
        StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.FLAT,
)
# Schema: order_id | customer | total | sku | qty | price
# (If both schemas had a "ts" field it would become "order_ts" and "item_ts")
# One flat row per item (Cartesian product with order)
```

---

### VARIANT mode (Spark 4+)

Each `max_count=1` stream is stored as a scalar `VARIANT` column; each `max_count=None` stream is stored as a `VARIANT` that holds a **JSON array**.

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df, "order", min_count=1, max_count=1),
        StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.VARIANT,
)
# Schema: order_id | order VARIANT | item VARIANT
```

Querying variant columns:

```python
from pyspark.sql.functions import variant_get

result.select(
    "order_id",
    variant_get(F.col("order"), "$.customer", "string").alias("customer"),
    # item is a VARIANT array; use variant_explode or index access
    variant_get(F.col("item"),  "$[0].sku",   "string").alias("first_sku"),
)
```

---

## Deduplication

By default, `max_count=1` keeps the last-seen record and `max_count=None` accumulates all records with no deduplication.  Use `order_cols` and/or `sub_key_cols` to add ordered deduplication.

### Sequence comparator

`make_sequence_comparator` returns a `(new: dict, stored: dict) → bool` function that compares records column-by-column in major-to-minor order, returning `True` when `new` is "newer than" `stored`.

```python
from spark4_streaming_joins import make_sequence_comparator

is_newer = make_sequence_comparator(["year", "month", "day"])

is_newer({"year": 2025, "month": 3},  {"year": 2025, "month": 2})  # → True
is_newer({"year": 2024, "month": 12}, {"year": 2025, "month": 1})  # → False
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `cols` | `list[str]` | — | Column names ordered from most-significant (major) to least-significant (minor). |
| `include_equal` | `bool` | `False` | When `True`, returns `True` when all listed columns are equal ("same-or-newer"). |

> **Shortcut:** Providing `order_cols` in `InputSpec` auto-builds a `make_sequence_comparator` for you — you don't need to call it directly.

---

### Deduplicating single-record streams (`max_count=1`)

Use `order_cols` to ensure an older record never overwrites a newer one, even if events arrive out of order.

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(
            orders_df, "order",
            min_count=1,
            max_count=1,
            order_cols=["version"],   # only replace stored record if incoming version > stored
        ),
        StreamInput(items_df, "item", min_count=1, max_count=None),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
)
```

You can also supply a custom comparator instead of `order_cols`:

```python
from spark4_streaming_joins import make_sequence_comparator, StreamInput

# Major-to-minor: compare by (year, month, day)
my_cmp = make_sequence_comparator(["year", "month", "day"])
StreamInput(events_df, "event", max_count=1, comparator=my_cmp)

# Or accept equal values too (for eventual-consistency / idempotent replays)
idempotent_cmp = make_sequence_comparator(["version"], include_equal=True)
StreamInput(orders_df, "order", max_count=1, comparator=idempotent_cmp)
```

---

### Deduplicating multi-record streams with sub-keys (`max_count=None`)

Use `sub_key_cols` to identify *which record within the group key* a message belongs to.  
Combine with `order_cols` (or `comparator`) to keep only the latest version of each sub-key.

**Example — orders and order items:**

- The shared (group) key is `order_id`.
- Within the `item` stream there is a secondary key `item_id`.
- Each item may be updated multiple times (version column); only the latest version of each item should be retained.

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(
            orders_df, "order",
            min_count=1,
            max_count=1,
            order_cols=["version"],          # keep latest order version
        ),
        StreamInput(
            items_df, "item",
            min_count=1,
            max_count=None,
            sub_key_cols=["item_id"],        # one record per item_id per order_id
            order_cols=["version"],          # keep latest version of each item
        ),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
)
```

**Output schema:**

```
root
 |-- order_id: string
 |-- order:    struct<customer: string, version: long, total: double>
 |-- item:     array<struct<item_id: string, version: long, sku: string, qty: int>>
```

For a given `order_id`, the `item` array will contain exactly one entry per unique `item_id`, each holding the record with the highest `version`.

**Composite sub-keys** work the same way — just list multiple columns:

```python
InputSpec(
    name="item",
    schema=item_schema,
    max_count=None,
    sub_key_cols=["warehouse_id", "item_id"],   # composite sub-key
    order_cols=["version"],
)
```

---

## DataFrame helpers

These building-block functions are used internally by `stateful_streaming_join` and are exposed for when you need fine-grained control.

### `tag_stream`

Adds a `_stream_type` literal column so the processor can route each row to the correct state variable.

```python
from spark4_streaming_joins import tag_stream

tagged_orders = tag_stream(orders_df, "order")
# Adds: _stream_type = "order"
```

---

### `pack_to_struct`

Collapses all non-key columns into a single `StructType` column. Useful as a pre-join transform.

```python
from spark4_streaming_joins import pack_to_struct

# Before: order_id | customer | total | region
# After:  order_id | order_data{customer, total, region}
packed = pack_to_struct(
    orders_df,
    key_cols=["order_id"],
    struct_col_name="order_data",   # default: "data"
)
```

---

### `pack_to_variant`

Like `pack_to_struct` but produces a native Spark 4 `VARIANT` column.

```python
from spark4_streaming_joins import pack_to_variant

# Before: order_id | customer | total
# After:  order_id | order_data VARIANT
packed = pack_to_variant(
    orders_df,
    key_cols=["order_id"],
    variant_col_name="order_data",  # default: "data"
)
```

---

### `union_streams`

Performs `unionByName(allowMissingColumns=True)` across all tagged DataFrames. Each stream can have different columns; missing ones are filled with `null`.

```python
from spark4_streaming_joins import tag_stream, union_streams

unified = union_streams(
    tag_stream(orders_df,   "order"),
    tag_stream(items_df,    "item"),
    tag_stream(payments_df, "payment"),
)
# One DataFrame with all columns from all three streams
# Each row carries the _stream_type tag identifying its origin
```

---

## Factory functions

Factory functions return `DataFrame → DataFrame` callables. This makes them easy to compose and reuse.

### `make_transform_with_state`

Returns a callable that groups the unified stream and runs `transformWithState`. Equivalent to `stateful_streaming_join` but accepts a pre-built unified DataFrame.

Accepts either a built-in `OutputMode` value **or** a custom `OutputFormatter` callable.  When a custom formatter is used, `output_schema` **must** be provided.

```python
from spark4_streaming_joins import (
    StreamInput, OutputMode,
    tag_stream, union_streams,
    make_transform_with_state,
)

inputs = [
    StreamInput(orders_df,   "order",   min_count=1, max_count=1),
    StreamInput(items_df,    "item",    min_count=1, max_count=None),
    StreamInput(payments_df, "payment", min_count=1, max_count=1),
]

unified = union_streams(
    tag_stream(orders_df,   "order"),
    tag_stream(items_df,    "item"),
    tag_stream(payments_df, "payment"),
)

join_fn = make_transform_with_state(
    key_cols=["order_id"],
    inputs=inputs,
    output_mode=OutputMode.STRUCT,
    time_mode="None",             # "None" | "ProcessingTime" | "EventTime"
)

result = join_fn(unified)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `key_cols` | `list[str]` | — | Column names to group/join on. |
| `inputs` | `list[StreamInput]` | — | One `StreamInput` per input stream type. Schema is inferred from each DataFrame. |
| `output_mode` | `OutputMode \| callable` | `OutputMode.STRUCT` | Built-in output mode or a custom `OutputFormatter` callable. |
| `output_schema` | `StructType \| None` | `None` | Explicit output schema. If `None`, inferred automatically for built-in modes. **Required** for custom formatters. |
| `time_mode` | `str` | `"None"` | Spark time mode for `transformWithState`. |

---

### Output formatter factories

These factory functions produce `(key_values, current_state) → Iterator[Row]` callables (the same type accepted as a custom `output_mode`).  Pass them directly to `StreamingJoinProcessor` or wrap them to add your own logic.

| Factory | Signature | Description |
|---------|-----------|-------------|
| `make_flat_output` | `(key_cols, inputs, output_schema=None)` | Built-in FLAT layout (Cartesian product). |
| `make_struct_output` | `(key_cols, inputs, output_schema=None)` | Built-in STRUCT layout (nested struct / array). |
| `make_variant_output` | `(key_cols, inputs, output_schema=None)` | Built-in VARIANT layout (internal JSON strings). |

```python
from spark4_streaming_joins import make_struct_output

# Use as-is
emit = make_struct_output(key_cols, inputs)

# Or wrap to add an extra column
def my_formatter(key_values, current_state):
    for row in emit(key_values, current_state):
        yield Row(**row.asDict(), processed=True)
```

---

### `make_pack_to_struct_transform`

Returns a `DataFrame → DataFrame` that calls `pack_to_struct`. Convenient as the `transform` argument of `StreamInput` or `InputSpec`.

```python
from spark4_streaming_joins import StreamInput, make_pack_to_struct_transform

inp = StreamInput(
    orders_df, "order",
    min_count=1,
    max_count=1,
    transform=make_pack_to_struct_transform(
        key_cols=["order_id"],
        struct_col_name="data",  # default: "data"
    ),
)
```

---

### `make_pack_to_variant_transform`

Like `make_pack_to_struct_transform` but produces a `VARIANT` column.

```python
from spark4_streaming_joins import StreamInput, make_pack_to_variant_transform

inp = StreamInput(
    orders_df, "order",
    min_count=1,
    max_count=1,
    transform=make_pack_to_variant_transform(
        key_cols=["order_id"],
        variant_col_name="data",  # default: "data"
    ),
)
```

---

## Schema builders

Use these when you need the output schema before running the join (e.g. to pre-create a Delta table or validate against a schema registry).

Pass the list of `StreamInput` objects directly — schema is inferred from each DataFrame automatically:

```python
from spark4_streaming_joins import (
    StreamInput,
    build_flat_schema,
    build_struct_schema,
    build_variant_schema,
)

inputs = [
    StreamInput(orders_df,   "order",   min_count=1, max_count=1),
    StreamInput(items_df,    "item",    min_count=1, max_count=None),
    StreamInput(payments_df, "payment", min_count=1, max_count=1),
]

struct_schema  = build_struct_schema( ["order_id"], inputs)
# order_id | order struct | item array<struct> | payment struct

flat_schema    = build_flat_schema(   ["order_id"], inputs)
# order_id | customer | total | sku | qty | price | method | status

variant_schema = build_variant_schema(["order_id"], inputs)
# order_id | order VARIANT | item VARIANT | payment VARIANT

# Pre-create a Delta table with the correct schema
spark.createDataFrame([], struct_schema) \
    .write.format("delta").save("/tables/order-complete")
```

---

## Advanced patterns

### Per-stream transforms

With `StreamInput`, use the `transform` parameter — the schema is inferred **after** the transform automatically:

```python
from pyspark.sql import functions as F

def clean_order(df):
    """Convert GBP to USD and drop PII."""
    return (
        df.withColumn("total_usd", F.round(F.col("total_gbp") * 1.25, 2))
          .drop("total_gbp", "email")
    )

def enrich_item(df):
    """Add a computed line-total column."""
    return df.withColumn("line_total", F.col("qty") * F.col("price"))

result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df, "order", min_count=1, max_count=1,    transform=clean_order),
        StreamInput(items_df,  "item",  min_count=1, max_count=None, transform=enrich_item),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
)
```

---

### Composite join keys

Pass multiple column names in `key_cols` to group on a composite key. All input DataFrames must include every key column.

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df, "order", min_count=1, max_count=1),
        StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ],
    key_cols=["store_id", "order_id"],   # composite key
    output_mode=OutputMode.STRUCT,
)
```

---

### Optional streams

Set `min_count=0` to mark a stream as optional. The join emits output even if that stream has no record yet — the corresponding output column will be `null`.

```python
result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df,   "order",    min_count=1, max_count=1),
        StreamInput(items_df,    "item",     min_count=1, max_count=None),
        StreamInput(metadata_df, "metadata", min_count=0, max_count=1),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
)
# result.metadata is null until a metadata event arrives for each key
```

---

### Building the pipeline manually

For maximum control, construct each step using the low-level helpers directly.  
`StreamingJoinProcessor` accepts either a built-in `OutputMode` value **or** a custom `OutputFormatter` callable.

```python
from spark4_streaming_joins import (
    StreamInput, OutputMode,
    tag_stream, union_streams,
    build_struct_schema,
    StreamingJoinProcessor,
)

inputs = [
    StreamInput(orders_df,   "order",   min_count=1, max_count=1),
    StreamInput(items_df,    "item",    min_count=1, max_count=None),
    StreamInput(payments_df, "payment", min_count=1, max_count=1),
]
key_cols = ["order_id"]

# Step 1: Tag each stream
tagged_orders   = tag_stream(orders_df,   "order")
tagged_items    = tag_stream(items_df,    "item")
tagged_payments = tag_stream(payments_df, "payment")

# Step 2: Union all tagged streams into one
unified = union_streams(tagged_orders, tagged_items, tagged_payments)

# Step 3: Build the output schema
output_schema = build_struct_schema(key_cols, inputs)

# Step 4: Instantiate the stateful processor
#         (pass a custom OutputFormatter callable instead of OutputMode
#          for bespoke output shapes)
processor = StreamingJoinProcessor(
    key_cols=key_cols,
    inputs=inputs,
    output_schema=output_schema,
    output_mode=OutputMode.STRUCT,   # or a custom callable
)

# Step 5: Apply transformWithState
result = (
    unified
    .groupBy("order_id")
    .transformWithState(
        processor,
        outputStructType=output_schema,
        outputMode="update",
        timeMode="None",
    )
)
```

---

## Pandas implementation

`spark4_streaming_joins` ships a second stateful processor, `PandasStreamingJoinProcessor`, that is a **drop-in replacement** for `StreamingJoinProcessor` but uses the `transformWithStateInPandas` API.  The join semantics, output schemas, and state-management logic are identical — only the row-exchange format changes (pandas DataFrames instead of PySpark `Row` objects).

### Choosing the implementation

Pass `use_pandas=True` to any of the high-level functions to switch:

```python
from spark4_streaming_joins import StreamInput, OutputMode, stateful_streaming_join

result = stateful_streaming_join(
    inputs=[
        StreamInput(orders_df, "order", min_count=1, max_count=1),
        StreamInput(items_df,  "item",  min_count=1, max_count=None),
    ],
    key_cols=["order_id"],
    output_mode=OutputMode.STRUCT,
    use_pandas=True,          # ← switch to transformWithStateInPandas
)
```

The same flag is available on `make_transform_with_state`:

```python
from spark4_streaming_joins import make_transform_with_state, OutputMode

transform_fn = make_transform_with_state(
    key_cols=["order_id"],
    inputs=inputs,
    output_mode=OutputMode.STRUCT,
    use_pandas=True,
)
result = transform_fn(unified_streaming_df)
```

### Using `PandasStreamingJoinProcessor` directly

For full manual control over the pipeline:

```python
from spark4_streaming_joins import PandasStreamingJoinProcessor, build_struct_schema

output_schema = build_struct_schema(["order_id"], inputs)
processor = PandasStreamingJoinProcessor(
    key_cols=["order_id"],
    inputs=inputs,
    output_schema=output_schema,
    output_mode=OutputMode.STRUCT,
)

result = (
    unified_streaming_df
    .groupBy("order_id")
    .transformWithStateInPandas(
        processor,
        outputStructType=output_schema,
        outputMode="update",
        timeMode="None",
    )
)
```

### Choosing between implementations

| | `StreamingJoinProcessor` | `PandasStreamingJoinProcessor` |
|---|---|---|
| API | `transformWithState` | `transformWithStateInPandas` |
| Row format | `pyspark.sql.Row` | `pandas.DataFrame` |
| Output format | `Iterator[Row]` | `Iterator[pd.DataFrame]` |
| Semantics | Identical | Identical |
| Dependencies | None beyond PySpark | `pandas` |

Both produce the same output schema and join results.  Use the pandas variant if you prefer a pandas-native exchange or if your environment already has pandas.

---

## Scala implementation

A complete equivalent of the Python library is available in the `scala/` directory.  It exposes the same concepts (``InputSpec``, ``StreamInput``, ``OutputMode``, ``StreamingJoinProcessor``) and high-level entry point (``statefulStreamingJoin``) in idiomatic Scala.

### Project layout

```
scala/
├── build.sbt
├── project/
│   └── build.properties
└── src/
    ├── main/scala/spark4streamingjoins/
    │   └── Spark4StreamingJoins.scala
    └── test/scala/spark4streamingjoins/
        └── Spark4StreamingJoinsTest.scala
```

### Quick start (Scala)

```scala
import org.apache.spark.sql.SparkSession
import spark4streamingjoins._

val spark = SparkSession.builder()
  .appName("my-streaming-join")
  .config(
    "spark.sql.streaming.stateStore.providerClass",
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
  )
  .getOrCreate()

// ── 1. Declare inputs ────────────────────────────────────────────────────────

val inputs = Seq(
  StreamInput(ordersDf,  "order",   minCount = 1, maxCount = Some(1)),
  StreamInput(itemsDf,   "item",    minCount = 1, maxCount = None),
  StreamInput(paymentDf, "payment", minCount = 1, maxCount = Some(1)),
)

// ── 2. Join ──────────────────────────────────────────────────────────────────

val result = statefulStreamingJoin(
  inputs   = inputs,
  keyCols  = Seq("order_id"),
  outputMode = Left(OutputMode.Struct),
)

// ── 3. Write ─────────────────────────────────────────────────────────────────

result.writeStream
  .outputMode("update")
  .format("delta")
  .option("checkpointLocation", "/checkpoints/order-join")
  .start("/tables/order-complete")
```

### Scala API reference

| Symbol | Kind | Description |
|--------|------|-------------|
| `statefulStreamingJoin` | function | High-level entry point. |
| `StreamInput` | class | Combines a DataFrame with its join configuration. |
| `InputSpec` | case class | Lower-level per-stream configuration (no DataFrame). |
| `OutputMode` | sealed trait | `Struct`, `Flat`, `Variant` |
| `OutputFormatter` | type alias | `(Map[String,Any], Map[String,Seq[Map[String,Any]]]) => Iterator[Row]` |
| `StreamingJoinProcessor` | class | Core `StatefulProcessor[Row, Row, Row]` subclass. |
| `makeSequenceComparator` | function | Build a major-to-minor column comparator. |
| `buildStructSchema` | function | Output schema for `OutputMode.Struct`. |
| `buildFlatSchema` | function | Output schema for `OutputMode.Flat`. |
| `buildVariantSchema` | function | Output schema for `OutputMode.Variant`. |
| `makeFlatOutput` | function | FLAT formatter factory. |
| `makeStructOutput` | function | STRUCT formatter factory. |
| `makeVariantOutput` | function | VARIANT formatter factory. |
| `tagStream` | function | Add `_stream_type` column. |
| `packToStruct` | function | Collapse non-key columns into a StructType column. |
| `packToVariant` | function | Collapse non-key columns into a VariantType column. |
| `unionStreams` | function | `unionByName(allowMissingColumns=true)` across tagged DataFrames. |
| `makeTransformWithState` | function | Return a `DataFrame => DataFrame` wrapping `groupByKey + transformWithState`. |
| `makePackToStructTransform` | function | Return a `DataFrame => DataFrame` applying `packToStruct`. |
| `makePackToVariantTransform` | function | Return a `DataFrame => DataFrame` applying `packToVariant`. |

### Building the Scala library

```bash
cd scala
sbt compile
```

---

## Public API reference

| Symbol | Kind | Description |
|--------|------|-------------|
| `stateful_streaming_join` | function | High-level entry point. Accepts a `List[StreamInput]` (preferred) or `streams` dict + `specs` list. Returns a joined streaming DataFrame. Supports `use_pandas=True` for `transformWithStateInPandas`. |
| `StreamInput` | dataclass | Combines a DataFrame with its join configuration. Schema is inferred automatically from the DataFrame (after optional transform). |
| `InputSpec` | dataclass | Lower-level per-stream configuration: `name`, `min_count`, `max_count`, `transform`, `sub_key_cols`, `order_cols`, `comparator`. Schema is not stored here — use `StreamInput` to carry schema. |
| `OutputMode` | enum | `STRUCT`, `FLAT`, `VARIANT`. Built-in output layouts. A custom `OutputFormatter` callable may also be passed anywhere `OutputMode` is accepted. |
| `OutputFormatter` | type alias | `Callable[[dict, dict], Iterator[Row]]` — signature for custom output formatters. |
| `StreamingJoinProcessor` | class | Core `StatefulProcessor` subclass for `transformWithState`. |
| `PandasStreamingJoinProcessor` | class | Pandas `StatefulProcessor` subclass for `transformWithStateInPandas`. Drop-in replacement for `StreamingJoinProcessor`. |
| `make_sequence_comparator` | function | Build a major-to-minor column comparator for use in `InputSpec.comparator`. |
| `build_struct_schema` | function | Infer the output `StructType` for `OutputMode.STRUCT` (arrays for `max_count=None`). |
| `build_flat_schema` | function | Infer the output `StructType` for `OutputMode.FLAT`. |
| `build_variant_schema` | function | Infer the output `StructType` for `OutputMode.VARIANT`. |
| `make_flat_output` | function | Factory returning a built-in FLAT `OutputFormatter` callable. |
| `make_struct_output` | function | Factory returning a built-in STRUCT `OutputFormatter` callable. |
| `make_variant_output` | function | Factory returning a built-in VARIANT `OutputFormatter` callable (internal JSON strings). |
| `tag_stream` | function | Add a `_stream_type` literal column to a DataFrame. |
| `pack_to_struct` | function | Collapse non-key columns into a single `StructType` column. |
| `pack_to_variant` | function | Collapse non-key columns into a single `VariantType` column (Spark 4+). |
| `union_streams` | function | `unionByName(allowMissingColumns=True)` across multiple tagged DataFrames. |
| `make_transform_with_state` | function | Return a `df → df` callable wrapping `groupBy + transformWithState` (or `transformWithStateInPandas` when `use_pandas=True`). |
| `make_pack_to_struct_transform` | function | Return a `df → df` callable that applies `pack_to_struct`. |
| `make_pack_to_variant_transform` | function | Return a `df → df` callable that applies `pack_to_variant`. |

---

## Running the tests

### Python

```bash
pip install pytest pandas pyarrow grpcio "protobuf>=5.0"
python -m pytest test_spark4_streaming_joins.py -v
```

The test suite covers pure-Python schema logic, `StreamInput` schema inference, mock-state processor logic (including deduplication), built-in and custom output formatter factories, batch DataFrame helpers, full end-to-end streaming integration tests for both `transformWithState` and `transformWithStateInPandas`, and the high-level `stateful_streaming_join` API.

### Scala

```bash
cd scala
sbt test
```

The Scala test suite covers comparator logic, `InputSpec` validation, schema builders, DataFrame helpers, output formatter factories, and full streaming integration tests using a local RocksDB-backed Spark session.
