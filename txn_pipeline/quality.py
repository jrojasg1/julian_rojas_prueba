"""Validaciones sobre el conjunto de datos de salida.

Pydantic valida cada registro por separado. Estas reglas revisan propiedades que
solo se ven mirando toda la tabla. Si alguna falla, la ejecución se detiene y no
se publica ninguna salida.
"""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from txn_pipeline.transform import GRAIN, OUTPUT_SCHEMA


class DataQualityError(Exception):
    """Una validación del conjunto de datos falló: la salida no se publica."""


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str


def run_checks(summary: pl.DataFrame, approved_df: pl.DataFrame) -> list[CheckResult]:
    expected_count = approved_df.height
    expected_cents = int(approved_df["amount_in_cents"].sum())
    got_count = int(summary["cantidad_aprobadas"].sum())
    got_cents = int(summary["monto_total_aprobado_cents"].sum())
    duplicated_keys = summary.height - summary.select(GRAIN).n_unique()

    checks = [
        CheckResult(
            "schema_salida",
            dict(summary.schema) == OUTPUT_SCHEMA,
            f"esquema={dict(summary.schema)}",
        ),
        CheckResult(
            "llave_unica_bin_dia",
            duplicated_keys == 0,
            f"{duplicated_keys} llaves (bin, dia) duplicadas",
        ),
        CheckResult(
            "sin_nulos",
            summary.null_count().sum_horizontal().item() == 0 if summary.height else True,
            "ninguna columna de la salida admite nulos",
        ),
        CheckResult(
            "conteos_y_montos_positivos",
            summary.filter(
                (pl.col("cantidad_aprobadas") <= 0) | (pl.col("monto_total_aprobado_cents") <= 0)
            ).is_empty(),
            "cantidad_aprobadas > 0 y monto_total_aprobado_cents > 0",
        ),
        CheckResult(
            "cuadre_cantidad",
            got_count == expected_count,
            f"salida={got_count} vs aprobadas_deduplicadas={expected_count}",
        ),
        CheckResult(
            "cuadre_monto_cents",
            got_cents == expected_cents,
            f"salida={got_cents} vs aprobadas_deduplicadas={expected_cents}",
        ),
        CheckResult(
            "pesos_igual_cents_sobre_100",
            summary.filter(
                pl.col("monto_total_aprobado") * 100
                != pl.col("monto_total_aprobado_cents").cast(pl.Decimal(20, 0))
            ).is_empty(),
            "monto_total_aprobado == monto_total_aprobado_cents / 100",
        ),
    ]
    return checks


def assert_quality(summary: pl.DataFrame, approved_df: pl.DataFrame) -> list[CheckResult]:
    checks = run_checks(summary, approved_df)
    failed = [c for c in checks if not c.passed]
    if failed:
        detail = "; ".join(f"{c.name}: {c.detail}" for c in failed)
        raise DataQualityError(f"Fallaron {len(failed)} validaciones de calidad -> {detail}")
    return checks
