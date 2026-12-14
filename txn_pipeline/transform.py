"""Transformaciones puras: DataFrame de entrada -> DataFrame de salida.

No leen ni escriben archivos, así que se prueban de forma aislada.
"""

from __future__ import annotations

from decimal import Decimal

import polars as pl

from txn_pipeline.schema import APPROVED

GRAIN = ["bin", "dia"]

OUTPUT_SCHEMA: dict[str, pl.DataType] = {
    "bin": pl.String(),
    "dia": pl.Date(),
    "cantidad_aprobadas": pl.Int64(),
    "monto_total_aprobado_cents": pl.Int64(),
    "monto_total_aprobado": pl.Decimal(18, 2),
}


def deduplicate(df: pl.DataFrame) -> pl.DataFrame:
    """Deja una sola versión por ``id``: la de ``updated_at`` más reciente.

    Si un mismo id llega varias veces (reintentos o cambios de estado, como
    PENDING -> APPROVED), sumar todas las versiones inflaría el monto. Si dos
    versiones tienen el mismo ``updated_at``, gana la que aparece después en el
    archivo (``line_number``). Así el resultado no depende del orden en que
    Polars procese las filas.
    """
    return df.sort(["id", "updated_at", "line_number"]).unique(
        subset="id", keep="last", maintain_order=True
    )


def split_ambiguous(
    valid: pl.DataFrame, rejected: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Separa los ids cuyo estado vigente es desconocido.

    Un id es ambiguo si tiene versiones válidas y además una versión rechazada
    que podría ser la más reciente: su ``updated_at`` es mayor o igual que el de
    la última versión válida, o no se pudo leer. En ese caso no se sabe si la
    transacción sigue aprobada (la versión rechazada pudo ser un VOIDED), así que
    se retiene completa: no suma al resumen y queda en el reporte. Retener
    subestima, en lugar de sobrestimar, el dinero aprobado.

    Si la versión rechazada es más vieja que la última válida, la válida manda y
    el id no se retiene.

    Devuelve ``(conservadas, retenidas)``: todas las versiones válidas, repartidas.
    """
    latest_valid = valid.group_by("id").agg(pl.col("updated_at").max().alias("valid_max"))
    rejected_by_id = rejected.group_by("id").agg(
        pl.col("updated_at").is_null().any().alias("unknown_ts"),
        pl.col("updated_at").max().alias("rejected_max"),
    )
    ambiguous = (
        latest_valid.join(rejected_by_id, on="id", how="inner")
        .filter(pl.col("unknown_ts") | (pl.col("rejected_max") >= pl.col("valid_max")))
        .get_column("id")
    )
    is_held = pl.col("id").is_in(ambiguous.implode())
    return valid.filter(~is_held), valid.filter(is_held)


def approved(df: pl.DataFrame) -> pl.DataFrame:
    return df.filter(pl.col("status") == APPROVED)


def aggregate_by_bin_day(approved_df: pl.DataFrame) -> pl.DataFrame:
    """Agrega transacciones aprobadas por (BIN, día de creación).

    - ``dia`` sale de ``created_at``, que ya viene normalizado a hora local
      de Colombia (ver ``schema.Transaction``).
    - El dinero se suma en centavos como entero (exacto). La columna en pesos
      se calcula como Decimal(18,2), nunca como float.
    - Las filas quedan ordenadas por la llave, para que la salida sea
      determinista byte a byte.
    """
    cents_to_pesos = Decimal("0.01")
    return (
        approved_df.with_columns(pl.col("created_at").dt.date().alias("dia"))
        .group_by(GRAIN)
        .agg(
            pl.len().cast(pl.Int64).alias("cantidad_aprobadas"),
            pl.col("amount_in_cents").sum().cast(pl.Int64).alias("monto_total_aprobado_cents"),
        )
        .with_columns(
            (pl.col("monto_total_aprobado_cents").cast(pl.Decimal(20, 0)) * pl.lit(cents_to_pesos))
            .cast(pl.Decimal(18, 2))
            .alias("monto_total_aprobado")
        )
        .select(list(OUTPUT_SCHEMA))
        .cast(OUTPUT_SCHEMA)
        .sort(GRAIN)
    )
