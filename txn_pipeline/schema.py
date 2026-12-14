"""Contrato de datos de entrada (nivel registro).

Cada línea del JSONL se valida contra estos modelos. Solo se declaran los campos
que el pipeline necesita: todo lo demás (``card_holder``, ``unique_code``,
identificadores del autorizador...) se descarta en el parseo con
``extra="ignore"``, así que los datos personales nunca entran en memoria del
pipeline ni llegan a la salida.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_validator,
)
from pydantic_core import PydanticCustomError

# Colombia no aplica horario de verano desde 1993: UTC-5 fijo. Se usa un offset
# fijo en lugar de zoneinfo para no depender de la base tzdata del sistema
# (en Windows no viene instalada).
BOGOTA_TZ = timezone(timedelta(hours=-5), name="America/Bogota")

# Estados documentados de una transacción. Se aceptan todos aunque en el archivo
# actual solo aparezcan APPROVED, DECLINED y ERROR: un estado legítimo no debe
# terminar en cuarentena. Un valor fuera de esta lista sí es una violación del contrato.
TransactionStatus = Literal["APPROVED", "DECLINED", "VOIDED", "ERROR", "PENDING"]

APPROVED: TransactionStatus = "APPROVED"
APPROVED_RESPONSE_CODE = "00"


def to_local_naive(value: datetime) -> datetime:
    """Normaliza una fecha a hora local de Colombia, sin zona horaria.

    El archivo trae fechas sin zona horaria (``2024-07-03 16:12:37``). Se asumen en
    hora local de Colombia. Si en el futuro llegan con zona horaria (``...Z`` o
    ``-05:00``), se convierten a Bogotá para que el "día" sea siempre el día de
    negocio local y no el día en UTC.
    """
    if value.tzinfo is not None:
        value = value.astimezone(BOGOTA_TZ).replace(tzinfo=None)
    return value


# Los patrones se aplican con re.fullmatch: tienen que cubrir el texto completo,
# así que un salto de línea final ("450668\n") no pasa. Se usa [0-9] y no \d
# porque en Python \d también acepta dígitos Unicode, como los arábigos (٤٥٠٦٦٨).

# BIN de 6 dígitos (histórico) u 8 dígitos (ISO/IEC 7812 desde 2022).
BIN_PATTERN = r"[0-9]{6}([0-9]{2})?"

# Fechas: el formato del archivo (2024-07-03 16:12:37) o ISO 8601 con T, fracción
# de segundo y zona horaria opcionales.
TS_PATTERN = (
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})?"
)


def _text_matching(pattern: str, error_type: str, message: str) -> BeforeValidator:
    """Exige texto que cumpla el patrón completo; si no, error con ese tipo."""
    regex = re.compile(pattern)

    def check(value: Any) -> Any:
        if not isinstance(value, str) or not regex.fullmatch(value):
            raise PydanticCustomError(error_type, message)
        return value

    return BeforeValidator(check)


BinCode = Annotated[
    str,
    _text_matching(
        BIN_PATTERN, "string_pattern_mismatch", "el BIN debe ser texto de 6 u 8 dígitos"
    ),
]

# Sin la validación de formato, Pydantic aceptaría en silencio un timestamp
# numérico (1720000000) o una fecha sin hora ("2024-07-03", leída como medianoche).
Timestamp = Annotated[
    datetime,
    _text_matching(
        TS_PATTERN,
        "timestamp_format",
        "la fecha debe ser texto 'YYYY-MM-DD HH:MM:SS' o ISO 8601 con hora",
    ),
    AfterValidator(to_local_naive),
]


class _Contract(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class CardExtra(_Contract):
    bin: BinCode
    processor_response_code: str | None = None


class PaymentMethod(_Contract):
    type: Literal["CARD"]
    extra: CardExtra


class Transaction(_Contract):
    """Una transacción con tarjeta tal como llega en el archivo de entrada."""

    id: str = Field(min_length=1, strict=True)
    created_at: Timestamp
    updated_at: Timestamp
    status: TransactionStatus
    payment_method_type: PaymentMethod
    # strict: un monto nunca se convierte desde float ni desde string. Si llega
    # 1500.5 o "1500", el registro va a cuarentena en vez de redondearse en silencio.
    amount_in_cents: int = Field(gt=0, strict=True)

    @model_validator(mode="after")
    def _chronology(self) -> Transaction:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at es anterior a created_at")
        return self

    @property
    def bin(self) -> str:
        return self.payment_method_type.extra.bin

    @property
    def is_inconsistent_approval(self) -> bool:
        """APPROVED con código de respuesta del procesador distinto de '00'.

        Se reporta como advertencia, no como rechazo: es una regla deducida del
        archivo, no un contrato confirmado, y no debe sacar dinero del agregado.
        """
        code = self.payment_method_type.extra.processor_response_code
        return self.status == APPROVED and code is not None and code != APPROVED_RESPONSE_CODE
