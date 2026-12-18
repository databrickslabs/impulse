---
sidebar_label: sync_pass
title: impulse_query_engine.analyze.query.optimizer.sync_pass
---

The sync pass: the sync trees of a plan (`.sync`) computed on the channel data.

Per solve, for the channels feeding the trees (`FEEDS_COL`):

1. **Chunks.** Per (container, group), the group's time range is cut into equal slices sized by
   its rows, a sample counted once per leaf it feeds; the samples shuffle once by
   (container, group, chunk).
2. **Leaves.** Each sample becomes one row per leaf its channel feeds.  A comparison leaf
   selects samples and computes their merged intervals as runs: a selected sample continues the
   previous one's run if that one is selected too and it starts at or before its end; the run's
   start is carried forward and its end backward.
3. **One summary aggregate** per (container, group, chunk, channel, leaf) carries what crosses
   chunk edges: run starts and ends, each leaf's last element.
4. **Sweep.** The rows starting an element (every sample, the first sample of a run) are copied
   into the trees and roles they feed and swept per (container, group, chunk, tree) in time
   order, later roles first at equal starts.  A row emits a segment if it starts it and its
   tree's fold holds; the fold steps (one per sync node, nested ones first, with the scalar maps
   between them) are evaluated in higher-order functions, so the generated code stays small.
   A union (``|``) emits both inputs' elements instead; the finishing pass merges them.
5. **Shipping.** The links above a tree run as row-local steps on the emitted rows, built once
   per template; a pass head with a ``CHUNK`` phase (a comparison's pieces) then runs its hooks
   on each slice's rows.  Rows ship on the channel of the first input present in the container;
   each channel feeding a tree ships a presence row.

Comparisons follow numpy (NaN compares false, Spark would order it above numbers), ``min`` and
``max`` follow Python's builtins (the first operand wins on NaN), and null times read as NaN, as
in the UDF.

Known limitations outside the input contract, where trees of two leaves stay exact: with
zero-duration samples inside a series, a tree of three or more leaves can miss the closed last
point of its result, which pandas keeps; with NaN ends inside a series, the segments of a node
nested on the right can overlap, and pandas pairs the left input with each of them, the fold with
the one held last.

## SyncPass

```python
class SyncPass()
```

Computes the sync trees of a plan on the channel data.

**Arguments**:

- `layout` (`SyncLayout`): The plan's sync trees.
- `config` (`SolverConfig`): Provides the internal column names.
- `chunk_rows` (`int`): Average number of leaf rows per chunk of a group.

#### run

```python
def run(rows: DataFrame, feeds: DataFrame, schema: T.StructType) -> DataFrame
```

The rows of the plan's sync variants and presence rows, with *schema*'s columns.

*rows* holds the channel data; *feeds* ``(container_id, channel_id, FEEDS_COL)`` and
optionally `FACTOR_COL`, one row per matched channel.

