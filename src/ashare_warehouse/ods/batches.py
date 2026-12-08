"""Build bounded-size Arrow record batches from CSV rows."""

import pyarrow as pa


class OdsBatchError(ValueError):
    """Raised when CSV rows cannot form a valid Arrow batch."""


def build_record_batch(
    rows: list[list[str]],
    schema: pa.Schema,
) -> pa.RecordBatch:
    """Build one all-string Arrow batch while preserving source column order."""

    if not isinstance(schema, pa.Schema):
        raise OdsBatchError("schema must be a PyArrow Schema")

    if not rows:
        raise OdsBatchError("rows must not be empty")

    expected_columns = len(schema)

    columns: list[list[str]] = [[] for _ in range(expected_columns)]

    for row_index, row in enumerate(rows):
        if len(row) != expected_columns:
            raise OdsBatchError(
                f"row {row_index} has {len(row)} columns; "
                f"expected {expected_columns}"
            )

        for column_index, value in enumerate(row):
            if not isinstance(value, str):
                raise OdsBatchError(
                    f"row {row_index}, column {column_index} must be a string"
                )
            columns[column_index].append(value)

    arrays = [
        pa.array(values, type=pa.string())
        for values in columns
    ]

    return pa.RecordBatch.from_arrays(arrays, schema=schema)
