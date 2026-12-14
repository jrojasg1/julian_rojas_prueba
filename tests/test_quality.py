from __future__ import annotations

from datetime import datetime

import polars as pl
import pytest

from txn_pipeline.ingest import VALID_SCHEMA
from txn_pipeline.quality import DataQualityError, assert_quality, run_checks
from txn_pipeline.transform import aggregate_by_bin_day

T = datetime(2024, 7, 3, 10, 0, 0)


@pytest.fixture
def approved_df() -> pl.DataFrame:
    rows = [
        (1, "a", T, T, "APPROVED", "450668", 1000),
        (2, "b", T, T, "APPROVED", "450668", 2000),
        (3, "c", T, T, "APPROVED", "512069", 3000),
    ]
    return pl.DataFrame(rows, schema=VALID_SCHEMA, orient="row")


def test_salida_correcta_pasa_todas_las_validaciones(approved_df):
    checks = assert_quality(aggregate_by_bin_day(approved_df), approved_df)
    assert all(c.passed for c in checks)


def test_monto_alterado_rompe_el_cuadre(approved_df):
    summary = aggregate_by_bin_day(approved_df).with_columns(
        pl.col("monto_total_aprobado_cents") + 1
    )
    with pytest.raises(DataQualityError, match="cuadre_monto_cents"):
        assert_quality(summary, approved_df)


def test_fila_perdida_rompe_el_cuadre_de_cantidad(approved_df):
    summary = aggregate_by_bin_day(approved_df).head(1)
    failed = {c.name for c in run_checks(summary, approved_df) if not c.passed}
    assert {"cuadre_cantidad", "cuadre_monto_cents"} <= failed


def test_llave_duplicada_se_detecta(approved_df):
    summary = aggregate_by_bin_day(approved_df)
    duplicated = pl.concat([summary, summary.head(1)])
    failed = {c.name for c in run_checks(duplicated, approved_df) if not c.passed}
    assert "llave_unica_bin_dia" in failed
