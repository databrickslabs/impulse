---
sidebar_label: codecs
title: impulse_query_engine.analyze.query.optimizer.codecs
---

How a pushdown's result leaves Spark, defined once per shape of its rows.


## ShapeCodec

```python
class ShapeCodec()
```

The result of a pushdown whose rows have one shape.

**Arguments**:

- `result_type` (`type`): Core-model class the pushed node evaluates to.
- `decode` (`Callable`): Builds the node's result in the UDF from its variant's derived rows.
- `native_value` (`Callable`): The node's ``solve()`` value for one container, built in Spark from the series'
shipped rows (an array of :data:`~.context.ELEMENT_TYPE` structs in series
order), NaN as the UDF's Arrow output encodes it.  ``None``: only the UDF
produces it.
- `channel_rows` (`bool`): Whether the derived rows are the rows of a calculated channel as they are.

#### codec\_for

```python
def codec_for(shape: Shape) -> ShapeCodec | None
```

The codec of *shape*, or ``None`` while no rule's result has that shape.


