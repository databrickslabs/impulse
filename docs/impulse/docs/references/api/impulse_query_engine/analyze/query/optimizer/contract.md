---
sidebar_label: contract
title: impulse_query_engine.analyze.query.optimizer.contract
---

The contract of a pushdown link: its phases and the shapes it reads and emits.

## Phase

```python
class Phase(Enum)
```

A pass of the pipeline a link runs in; the value is the phase's letter.

#### ROW

One row at a time, fused into the neighbouring pass.

#### CHANNEL

The series in order, in the chunk pass.

#### CHUNK

The rows of one chunk in series order, after the chunk pass.

#### SYNC

Several inputs swept together in time order, on time slices shared by their channels.

#### CONTAINER

All rows of a series of one container in order, after the container repartition.

#### AGGREGATE

One value per container.

## Shape

```python
class Shape(Enum)
```

What the rows of a link are.

## LinkContract

```python
class LinkContract()
```

What a pushdown declares about itself as a link of a chain.

Each phase runs one hook family of the rule: ``CHANNEL`` (and ``ROW`` of a chain's
first link) the sample hooks, ``ROW`` on a source the step, ``CHUNK`` the sample
hooks chunk by chunk, ``SYNC`` the sweep of the sync pass (`.sync`),
``CONTAINER`` the finishing hooks.

**Arguments**:

- `phases` (`tuple of Phase`): The phases the link runs in, in order.
- `reads, emits` (`Shape`): The shape of the rows it reads, and of its rows after its last phase.
- `keeps_order` (`bool`): Whether its rows keep the series order: chunk by chunk in the pass, over the
  series in the finishing pass.
- `may_emit_nothing` (`bool`): Whether a series with samples may emit no rows; its channel then ships a
  presence row.
- `keeps_row_count` (`bool`): Whether it emits exactly one row per row it reads (e.g. a scalar map).
- `converted` (`bool`): Whether it computes on unit-converted values, as an aliased selector loads them; a
  direct selector's values are its raw values.

#### letters

```python
def letters() -> str
```

The phases as their letters, e.g. ``"RLK"``.

#### shapes\_match

```python
def shapes_match(links: Sequence[LinkContract]) -> bool
```

Whether the first of *links* reads samples and each other one what its source emits.

#### order\_kept

```python
def order_kept(links: Sequence[LinkContract]) -> bool
```

Whether the links of *links* keep the series order where a later one relies on it.

That is every link below a ``CHUNK`` phase, and every link of the finishing pass below a
further ``CONTAINER`` phase: the finishing pass orders all its levels by the sort keys of
the rows it starts from.

