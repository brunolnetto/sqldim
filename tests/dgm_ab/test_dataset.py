"""The frozen data of the benchmark, and what may become it (AB-04, #204)."""

from __future__ import annotations

import copy
import shutil
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest

from tests.dgm_ab import contract, dataset, model, situations
from tests.dgm_ab.dataset import DATA, DatasetError
from tests.dgm_ab.test_projection import RECORDS, write


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    with dataset.load() as c:
        yield c


def rows(con: duckdb.DuckDBPyConnection, table: str) -> list:
    return con.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall()


# --------------------------------------------------------------------------
# The data in the repository
# --------------------------------------------------------------------------


def test_the_data_satisfies_the_contract(con: duckdb.DuckDBPyConnection) -> None:
    assert contract.violations(con) == {}


def test_the_data_has_every_situation(con: duckdb.DuckDBPyConnection) -> None:
    assert situations.missing(con) == []


def test_the_same_rows_give_the_same_files(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    assert dataset.write_tables(con, tmp_path) == dataset.manifest()["tables"]


def test_the_data_was_made_by_this_configuration_and_this_projection() -> None:
    """After a change in one of them, make the data again and raise the version."""
    about = dataset.manifest()
    assert about["version"] == dataset.VERSION
    assert about["config_sha256"] == dataset._sha256(dataset.CONFIG.read_bytes())
    assert about["projection_sha256"] == dataset.projection_sha256()


# --------------------------------------------------------------------------
# Damaged files
# --------------------------------------------------------------------------


def _changed(where: Path) -> None:
    file = where / "dim_supplier.csv"
    file.write_text(file.read_text().replace("One", "Uno"))


@pytest.mark.parametrize(
    ("damage", "why"),
    [
        (_changed, "dim_supplier.csv is not the file of the manifest"),
        (lambda d: (d / "dim_supplier.csv").unlink(), r"differ: \['dim_supplier'\]"),
        (lambda d: (d / "more.csv").touch(), r"differ: \['more'\]"),
    ],
    ids=["changed", "missing", "extra"],
)
def test_damaged_data_is_refused(damage: Any, why: str, tmp_path: Path) -> None:
    shutil.copytree(DATA, tmp_path / "data")
    dataset.load(tmp_path / "data").close()
    damage(tmp_path / "data")
    with pytest.raises(DatasetError, match=why):
        dataset.load(tmp_path / "data")


# --------------------------------------------------------------------------
# From an export
# --------------------------------------------------------------------------


def _export(where: Path, records: Any = RECORDS, **top: Any) -> Path:
    asked = tomllib.loads(dataset.CONFIG.read_text(encoding="utf-8"))
    about = {"config": asked, "sose": {"commit": "c", "version": "v"}, "root_seed": 1}
    return write(where, records, **(about | top))


def test_an_export_becomes_the_same_files_each_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(situations, "missing", lambda con: [])
    records = copy.deepcopy(RECORDS)  # NULL and an empty text are not the same
    records["entity.storefront_return_line"][0]["reason"] = ""
    files = []
    for n in ("one", "two"):
        export = _export(tmp_path / f"export-{n}", records)
        about = dataset.freeze(export, tmp_path / n)
        assert about == dataset.manifest(tmp_path / n)
        files.append({f.name: f.read_bytes() for f in (tmp_path / n).iterdir()})
    assert files[0] == files[1]
    assert set(files[0]) == {dataset.MANIFEST, *(f"{t}.csv" for t in model.TABLES)}
    with (
        dataset.projection.project(tmp_path / "export-one") as made,
        dataset.load(tmp_path / "one") as read,
    ):
        for table in model.TABLES:
            assert rows(read, table) == rows(made, table)
        assert rows(read, "fact_return_line")[0][-1] == ""
        assert rows(read, "dim_product")[1][-1] is None


def test_an_export_that_cannot_be_the_data_is_refused(tmp_path: Path) -> None:
    with pytest.raises(DatasetError, match="another configuration.*cutoff: 'P88D'"):
        dataset.freeze(_export(tmp_path / "a", config={}), tmp_path / "data")
    with pytest.raises(DatasetError, match="lacks a situation.*'tied-revenue'"):
        dataset.freeze(_export(tmp_path / "b"), tmp_path / "data")
    records = copy.deepcopy(RECORDS)
    records["entity.storefront_return_line"][0]["quantity"] = 9
    with pytest.raises(DatasetError, match="breaks the contract.*returned-units"):
        dataset.freeze(_export(tmp_path / "c", records), tmp_path / "data")
    assert not (tmp_path / "data").exists()


def test_only_a_value_that_the_file_asks_for_is_a_difference() -> None:
    asked = {"a": {"b": [1, {"c": 2}]}}
    assert (
        dataset._differences(asked, {"a": {"b": [1, {"c": 2, "d": 3}]}, "e": 4}) == []
    )
    assert dataset._differences(asked, {"a": {"b": [1, {"c": 5}]}}) == [
        "a.b[1].c: 2, not 5"
    ]
    assert dataset._differences(asked, {"a": {"b": [1]}}) == [
        "a.b: [1, {'c': 2}], not [1]"
    ]
