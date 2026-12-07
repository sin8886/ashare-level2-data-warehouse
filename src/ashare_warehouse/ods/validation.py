from __future__ import annotations

from ashare_warehouse.metadata.models import FileMetadata
from ashare_warehouse.ods.schema import OdsSchema, SchemaError


def validate_file_metadata_against_schema(
    file_metadata: FileMetadata,
    ods_schema: OdsSchema,
) -> None:
    """Validate file metadata against its corresponding ODS dataset schema."""
    if not isinstance(file_metadata, FileMetadata):
        raise SchemaError("file_metadata must be a FileMetadata instance")

    if not isinstance(ods_schema, OdsSchema):
        raise SchemaError("ods_schema must be an OdsSchema instance")

    dataset = ods_schema.datasets.get(file_metadata.data_type)
    if dataset is None:
        raise SchemaError(
            f"Dataset {file_metadata.data_type!r} is not defined in ODS schema"
        )

    if file_metadata.trade_date != ods_schema.trade_date:
        raise SchemaError(
            "Trade date mismatch: "
            f"metadata={file_metadata.trade_date}, "
            f"schema={ods_schema.trade_date}"
        )

    if file_metadata.schema_version != ods_schema.version:
        raise SchemaError(
            "Schema version mismatch: "
            f"metadata={file_metadata.schema_version}, "
            f"schema={ods_schema.version}"
        )

    if file_metadata.column_count != dataset.expected_column_count:
        raise SchemaError(
            "Column count mismatch for "
            f"{file_metadata.data_type}: "
            f"metadata={file_metadata.column_count}, "
            f"schema={dataset.expected_column_count}"
        )
