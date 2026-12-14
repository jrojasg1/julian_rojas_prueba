from __future__ import annotations

import json
from datetime import datetime

import pytest
from pydantic import ValidationError

from conftest import make_txn
from txn_pipeline.schema import Transaction


def parse(record: dict) -> Transaction:
    return Transaction.model_validate_json(json.dumps(record))


def test_registro_valido():
    txn = parse(make_txn())
    assert txn.bin == "450668"
    assert txn.amount_in_cents == 100_000
    assert txn.created_at == datetime(2024, 7, 3, 16, 12, 37)


def test_datos_personales_no_entran_al_modelo():
    dumped = parse(make_txn(card_holder="Titular Ficticio")).model_dump_json()
    assert "Ficticio" not in dumped
    assert "card_holder" not in dumped


def test_bin_de_8_digitos_es_valido():
    assert parse(make_txn(bin="45066812")).bin == "45066812"


@pytest.mark.parametrize(
    "bad_bin",
    [
        "4506",
        "4506681",
        "45066A",
        "",
        450668,
        None,
        "٤٥٠٦٦٨",  # dígitos arábigos: \d los aceptaría, [0-9] no
        "450668\n",  # salto de línea final
    ],
)
def test_bin_invalido(bad_bin):
    with pytest.raises(ValidationError):
        parse(make_txn(bin=bad_bin))


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2024-07-03 16:12:37", datetime(2024, 7, 3, 16, 12, 37)),
        ("2024-07-03T16:12:37-05:00", datetime(2024, 7, 3, 16, 12, 37)),
        ("2024-07-03T21:13:29.123Z", datetime(2024, 7, 3, 16, 13, 29, 123000)),
    ],
)
def test_formatos_de_fecha_aceptados(raw, expected):
    assert parse(make_txn(created_at=raw)).created_at == expected


@pytest.mark.parametrize(
    "bad_date",
    [
        1720000000,  # timestamp numérico: Pydantic lo aceptaría sin el patrón
        "2024-07-03",  # sin hora: se leería como medianoche
        "2024-07-03 16:12",
        "2024-07-03 16:12:37\n",
        "03/07/2024 16:12:37",
        "2024-02-30 10:00:00",  # forma correcta, fecha inexistente
        None,
    ],
)
def test_fecha_invalida(bad_date):
    with pytest.raises(ValidationError):
        parse(make_txn(created_at=bad_date))


@pytest.mark.parametrize("bad_id", ["", 123, None])
def test_id_invalido(bad_id):
    with pytest.raises(ValidationError):
        parse(make_txn(id=bad_id))


@pytest.mark.parametrize("missing", ["id", "created_at", "status", "amount_in_cents"])
def test_campo_obligatorio_ausente(missing):
    record = make_txn()
    del record[missing]
    with pytest.raises(ValidationError):
        parse(record)


def test_linea_que_no_es_un_objeto():
    line = json.dumps([make_txn()])
    with pytest.raises(ValidationError):
        Transaction.model_validate_json(line)


@pytest.mark.parametrize("bad_amount", [0, -100, 1500.5, 1500.0, "1500", None, True])
def test_monto_invalido_no_se_coerciona(bad_amount):
    with pytest.raises(ValidationError):
        parse(make_txn(amount=bad_amount))


def test_estado_desconocido():
    with pytest.raises(ValidationError):
        parse(make_txn(status="APROBADA"))


@pytest.mark.parametrize("status", ["APPROVED", "DECLINED", "VOIDED", "ERROR", "PENDING"])
def test_estados_conocidos(status):
    assert parse(make_txn(status=status)).status == status


def test_medio_de_pago_distinto_de_tarjeta():
    record = make_txn()
    record["payment_method_type"]["type"] = "NEQUI"
    with pytest.raises(ValidationError):
        parse(record)


def test_updated_at_anterior_a_created_at():
    with pytest.raises(ValidationError, match="updated_at"):
        parse(make_txn(created_at="2024-07-03 16:00:00", updated_at="2024-07-03 15:59:59"))


def test_fecha_con_zona_horaria_se_convierte_a_hora_colombia():
    # 02:30 UTC del 4 de julio = 21:30 del 3 de julio en Colombia: cambia el día.
    txn = parse(make_txn(created_at="2024-07-04T02:30:00Z"))
    assert txn.created_at == datetime(2024, 7, 3, 21, 30, 0)
    assert txn.created_at.tzinfo is None


def test_aprobada_con_codigo_inconsistente_se_marca():
    assert parse(make_txn(status="APPROVED", response_code="05")).is_inconsistent_approval
    assert not parse(make_txn(status="APPROVED", response_code="00")).is_inconsistent_approval
    assert not parse(make_txn(status="DECLINED", response_code="05")).is_inconsistent_approval
