"""The schema contract stops loudly on a changed export (the brief's second drill)."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import schemas

VERSIONS = {"v1": [("order_id", None, "string"), ("quantity", None, "int32")]}


def write(path, table):
    pq.write_table(table, path)
    return str(path)


def test_a_file_that_matches_a_known_version_is_accepted(tmp_path):
    path = write(tmp_path / "ok.parquet", pa.table({"order_id": ["O1"], "quantity": pa.array([1], pa.int32())}))
    assert schemas.match_parquet_version(path, VERSIONS) == "v1"


def test_a_renamed_column_stops_the_pipeline_and_names_both_columns(tmp_path):
    renamed = pa.table({"order_id": ["O1"], "qty": pa.array([1], pa.int32())})
    path = write(tmp_path / "renamed.parquet", renamed)
    with pytest.raises(schemas.SchemaContractError) as stopped:
        schemas.match_parquet_version(path, VERSIONS)
    assert "missing column quantity" in str(stopped.value)
    assert "unexpected column qty" in str(stopped.value)


def test_a_column_whose_type_changed_stops_the_pipeline(tmp_path):
    retyped = pa.table({"order_id": ["O1"], "quantity": ["1"]})
    path = write(tmp_path / "retyped.parquet", retyped)
    with pytest.raises(schemas.SchemaContractError, match="quantity is string, expected int32"):
        schemas.match_parquet_version(path, VERSIONS)


def test_a_csv_whose_columns_moved_stops_the_pipeline(tmp_path):
    path = tmp_path / "corrections.csv"
    path.write_text("line_no,order_id\n1,O1\n")
    with pytest.raises(schemas.SchemaContractError):
        schemas.check_csv_header(str(path), [("order_id", None), ("line_no", None)])
