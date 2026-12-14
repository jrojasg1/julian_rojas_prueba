from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import polars as pl

from txn_pipeline.ingest import REJECTED_SCHEMA, VALID_SCHEMA
from txn_pipeline.transform import (
    OUTPUT_SCHEMA,
    aggregate_by_bin_day,
    approved,
    deduplicate,
    split_ambiguous,
)


def frame(rows: list[tuple]) -> pl.DataFrame:
    """rows: (line_number, id, created_at, updated_at, status, bin, amount)"""
    return pl.DataFrame(rows, schema=VALID_SCHEMA, orient="row")


T = datetime(2024, 7, 3, 10, 0, 0)


def test_dedup_conserva_la_version_mas_reciente():
    df = frame(
        [
            (1, "a", T, datetime(2024, 7, 3, 10, 0, 5), "PENDING", "450668", 1000),
            (2, "a", T, datetime(2024, 7, 3, 10, 1, 0), "APPROVED", "450668", 1000),
            (3, "b", T, T, "DECLINED", "450668", 500),
        ]
    )
    out = deduplicate(df).sort("id")
    assert out["id"].to_list() == ["a", "b"]
    assert out["status"].to_list() == ["APPROVED", "DECLINED"]


def test_dedup_no_depende_del_orden_del_archivo():
    rows = [
        (1, "a", T, datetime(2024, 7, 3, 10, 1, 0), "APPROVED", "450668", 1000),
        (2, "a", T, datetime(2024, 7, 3, 10, 0, 5), "PENDING", "450668", 1000),
    ]
    # La versión con updated_at más reciente gana aunque aparezca antes en el archivo.
    assert deduplicate(frame(rows))["status"].to_list() == ["APPROVED"]


def test_dedup_empate_en_updated_at_gana_la_ultima_linea():
    df = frame(
        [
            (1, "a", T, T, "APPROVED", "450668", 1000),
            (2, "a", T, T, "VOIDED", "450668", 1000),
        ]
    )
    assert deduplicate(df)["status"].to_list() == ["VOIDED"]


def rejected(rows: list[tuple]) -> pl.DataFrame:
    """rows: (id, updated_at | None)"""
    return pl.DataFrame(rows, schema=REJECTED_SCHEMA, orient="row")


def test_split_ambiguous_reparte_segun_la_version_mas_reciente():
    t0, t1, t2 = (datetime(2024, 7, 3, 10, m) for m in (0, 1, 2))
    valid = frame(
        [
            (1, "nueva-invalida", T, t1, "APPROVED", "450668", 100),
            (2, "vieja-invalida", T, t1, "APPROVED", "450668", 200),
            (3, "empate", T, t1, "APPROVED", "450668", 300),
            (4, "sin-fecha", T, t1, "APPROVED", "450668", 400),
            (5, "limpia", T, t1, "APPROVED", "450668", 500),
        ]
    )
    rej = rejected(
        [
            ("nueva-invalida", t2),
            ("vieja-invalida", t0),
            ("empate", t1),
            ("sin-fecha", None),
            ("solo-rechazada", t2),  # sin versiones válidas: no hay nada que retener
        ]
    )
    kept, held = split_ambiguous(valid, rej)
    assert sorted(held["id"].to_list()) == ["empate", "nueva-invalida", "sin-fecha"]
    assert sorted(kept["id"].to_list()) == ["limpia", "vieja-invalida"]
    assert kept.height + held.height == valid.height


def test_split_ambiguous_sin_rechazos_conserva_todo():
    valid = frame([(1, "a", T, T, "APPROVED", "450668", 100)])
    kept, held = split_ambiguous(valid, rejected([]))
    assert kept.equals(valid)
    assert held.is_empty()


def test_solo_cuentan_aprobadas():
    df = frame(
        [
            (1, "a", T, T, "APPROVED", "450668", 1000),
            (2, "b", T, T, "DECLINED", "450668", 2000),
            (3, "c", T, T, "ERROR", "450668", 3000),
            (4, "d", T, T, "VOIDED", "450668", 4000),
            (5, "e", T, T, "PENDING", "450668", 5000),
        ]
    )
    assert approved(df)["id"].to_list() == ["a"]


def test_agregado_por_bin_y_dia():
    df = frame(
        [
            (1, "a", datetime(2024, 7, 3, 0, 0, 0), T, "APPROVED", "450668", 1050),
            (2, "b", datetime(2024, 7, 3, 23, 59, 59), T, "APPROVED", "450668", 2001),
            (3, "c", datetime(2024, 7, 4, 0, 0, 0), T, "APPROVED", "450668", 999),  # otro día
            (4, "d", datetime(2024, 7, 3, 12, 0, 0), T, "APPROVED", "512069", 10),  # otro BIN
        ]
    )
    out = aggregate_by_bin_day(df)
    assert out.schema == OUTPUT_SCHEMA
    assert out.to_dicts() == [
        {
            "bin": "450668",
            "dia": date(2024, 7, 3),
            "cantidad_aprobadas": 2,
            "monto_total_aprobado_cents": 3051,
            "monto_total_aprobado": Decimal("30.51"),
        },
        {
            "bin": "450668",
            "dia": date(2024, 7, 4),
            "cantidad_aprobadas": 1,
            "monto_total_aprobado_cents": 999,
            "monto_total_aprobado": Decimal("9.99"),
        },
        {
            "bin": "512069",
            "dia": date(2024, 7, 3),
            "cantidad_aprobadas": 1,
            "monto_total_aprobado_cents": 10,
            "monto_total_aprobado": Decimal("0.10"),
        },
    ]


def test_bin_conserva_ceros_a_la_izquierda():
    df = frame([(1, "a", T, T, "APPROVED", "012345", 100)])
    assert aggregate_by_bin_day(df)["bin"].to_list() == ["012345"]


def test_montos_grandes_sin_perdida_de_precision():
    # 3 x 9.007.199.254.740.993 centavos: con float64 se pierde el último dígito.
    big = 9_007_199_254_740_993
    df = frame([(i, f"t{i}", T, T, "APPROVED", "450668", big) for i in range(3)])
    assert aggregate_by_bin_day(df)["monto_total_aprobado_cents"].item() == 3 * big


def test_entrada_vacia_produce_salida_vacia_con_esquema():
    out = aggregate_by_bin_day(frame([]))
    assert out.is_empty()
    assert out.schema == OUTPUT_SCHEMA
