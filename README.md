# Resumen de transacciones aprobadas por BIN y día

Script en Python que lee `transactions_50k.jsonl`, valida las transacciones con tarjeta y genera una vista agregada en **Parquet** con:

| Columna | Tipo | Descripción |
|---|---|---|
| `bin` | `string` | Bank Identification Number (6 u 8 dígitos; se conservan ceros a la izquierda) |
| `dia` | `date` | Día de creación de la transacción (hora local de Colombia) |
| `cantidad_aprobadas` | `int64` | Número de transacciones aprobadas |
| `monto_total_aprobado_cents` | `int64` | Monto total aprobado, en centavos (valor exacto) |
| `monto_total_aprobado` | `decimal(18,2)` | El mismo monto en pesos, para lectura humana |

**Salida entregada:** [`data/output/resumen_bin_dia.parquet`](data/output/resumen_bin_dia.parquet): 21.529 filas, 150 BINs, del 2024-04-01 al 2024-09-28, que suman 42.427 transacciones aprobadas por 19.655.795.249,55 pesos. El detalle de la ejecución está en [`data/output/run_report.json`](data/output/run_report.json).

---

## Cómo ejecutarlo

Requisitos: Python 3.11 o superior.

**1. Agrega los datos.** `transactions_50k.jsonl` no está en el repositorio porque `card_holder` trae nombres de personas. Cópialo en `data/input/transactions_50k.jsonl` (`.gitignore` impide subirlo por error).

**2. Instala y ejecuta:**

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python -m txn_pipeline
```

Se escriben `data/output/resumen_bin_dia.parquet` y `data/output/run_report.json`. Las rutas se cambian con `--input`, `--output-dir` y `--quarantine-dir`, y el umbral de líneas excluidas con `--max-reject-ratio` (por defecto `0.01`).

| Código de salida | Significado |
|---|---|
| `0` | Salida publicada |
| `1` | Falló una validación de calidad: **no se publicó** ninguna salida |
| `2` | No existe el archivo de entrada (falta el paso 1) |

**Tests y lint:**

```bash
pip install -r requirements-dev.txt
python -m pytest        # 74 tests (sin el archivo real: 72 pasan y 2 se saltan)
ruff check . && ruff format --check .
```

Si tienes `make`: `make install`, `make run`, `make test`, `make lint` y `make idempotency`.

---

## Cómo funciona

```
JSONL ──▶ [1] Contrato por registro (Pydantic) ──▶ líneas inválidas ──▶ data/quarantine/rejected.jsonl
               │                                                          (con id y updated_at rescatados)
               ▼
          [1b] Retener ids cuya versión más reciente está en cuarentena ──▶ run_report.json (held)
          [1c] Umbral: rechazadas + retenidas ≤ 1 %, si no: exit 1
               │
               ▼
          [2] Deduplicar por id (última versión por updated_at)          ┐
          [3] Filtrar status = APPROVED                                  │ Polars
          [4] Agregar por (bin, dia)                                     ┘
               │
               ▼
          [5] Validaciones de conjunto (cuadre, unicidad, nulos, signos) ──▶ si falla: exit 1, no se publica
               │
               ▼
          [6] Escritura sin estados a medias (temporal + os.replace) ──▶ Parquet + run_report.json
```

| Módulo | Responsabilidad |
|---|---|
| [`txn_pipeline/schema.py`](txn_pipeline/schema.py) | Contrato de entrada con Pydantic (nivel registro) |
| [`txn_pipeline/ingest.py`](txn_pipeline/ingest.py) | Lectura línea por línea y cuarentena |
| [`txn_pipeline/transform.py`](txn_pipeline/transform.py) | Transformaciones puras con Polars (ids ambiguos, dedup, filtro, agregado) |
| [`txn_pipeline/quality.py`](txn_pipeline/quality.py) | Validaciones sobre el conjunto de datos de salida |
| [`txn_pipeline/sink.py`](txn_pipeline/sink.py) | Escritura atómica y determinista |
| [`txn_pipeline/pipeline.py`](txn_pipeline/pipeline.py) | Orquestación y reporte de ejecución |
| [`scripts/profile_data.py`](scripts/profile_data.py) | Perfil del archivo de entrada → [`docs/data_profile.md`](docs/data_profile.md) |

---

## Supuestos

Cada supuesto se apoya en el [perfil del archivo](docs/data_profile.md).

1. **"Aprobada" significa `status == "APPROVED"`.** `DECLINED` y `ERROR` no suman, y tampoco `VOIDED` o `PENDING` si llegaran: una anulación revierte la aprobación y una pendiente todavía no está aprobada.
2. **El día sale de `created_at`**, que es cuando ocurrió la transacción; `updated_at` es el último cambio de estado. Importa: 112 transacciones cruzan la medianoche, y con `updated_at` cambiarían 200 filas de la salida.
3. **Las fechas están en hora de Colombia.** No traen zona horaria. Si fueran UTC, 8.848 aprobadas (20,9 %) cambiarían de día y 12.961 llaves (bin, día) serían distintas, aunque el total no cambia. Es lo primero que confirmaría con el equipo que produce los datos. [Detalle](docs/decisiones.md#zona-horaria-supuesto-3).
4. **La moneda es COP.** No hay campo de moneda; si lo hubiera, tendría que ser parte de la llave del agregado.
5. **`amount_in_cents` está en centavos**, por el nombre del campo y el rango observado (de 1.500 a 9,99 millones de pesos).
6. **Una transacción se identifica por `id`.** Si un id se repite, cuenta la versión con `updated_at` más reciente; en empate, la última línea del archivo.
7. **Si la versión más reciente de un id es inválida, el id se deja fuera** y se reporta en `run_report.json` → `held`. Su estado vigente es desconocido (pudo ser una anulación), y contarlo inflaría el monto aprobado. [Detalle](docs/decisiones.md#ids-retenidos-supuesto-7).
8. **Solo tarjetas** (`payment_method_type.type == "CARD"`), porque el BIN solo existe en tarjetas.
9. **BIN de 6 u 8 dígitos, guardado como texto.** El archivo solo trae 6, pero ISO/IEC 7812 permite 8 desde 2022; el texto conserva los ceros a la izquierda.

**El archivo está limpio:** 0 líneas con JSON inválido, 0 ids repetidos y 0 rechazos (42.427 `APPROVED`, 7.031 `DECLINED` y 542 `ERROR`). Por eso la deduplicación y la cuarentena no se activan con él: están para el próximo archivo, y los tests las prueban con casos fabricados.

---

## Decisiones clave

El detalle de cada una está en [`docs/decisiones.md`](docs/decisiones.md).

- **Pydantic por registro, Polars para el conjunto.** Una línea inválida va a cuarentena en vez de tumbar la lectura, y los montos se validan en modo estricto (`1500.5` o `"1500"` se rechazan). [→](docs/decisiones.md#contrato-de-entrada)
- **Dinero sin floats:** se suma en centavos (`int64`) y la columna en pesos es `Decimal(18,2)`. [→](docs/decisiones.md#dinero-en-centavos)
- **Idempotente byte a byte:** orden, esquema y compresión fijos y sin marcas de tiempo; dos ejecuciones dan el mismo SHA-256. [→](docs/decisiones.md#idempotencia)
- **Escritura atómica:** temporal + `os.replace`, así que nunca queda un Parquet a medio escribir. [→](docs/decisiones.md#escritura-sin-estados-a-medias)
- **Validaciones que detienen la publicación:** 7 reglas (cuadre de cantidad y monto, llave única, esquema, nulos, signos) y un umbral de 1 % de líneas excluidas. Si algo falla, código 1 y no se publica nada. [→](docs/decisiones.md#validaciones-de-calidad)
- **Datos personales:** `card_holder` no entra al modelo ni a la salida, y la cuarentena guarda número de línea, hash y motivo, nunca la línea. [→](docs/decisiones.md#datos-personales-y-pci)
- **Sin Spark, Docker ni orquestador:** 50.000 filas corren en menos de un segundo en una sola máquina. [→](docs/decisiones.md#sin-spark-docker-ni-orquestador)

---

## Tests

74 tests cubren el contrato (BIN, montos, fechas, zona horaria, datos personales), las transformaciones (deduplicación, ids retenidos, medianoche), las validaciones de calidad y el pipeline completo (cuarentena, idempotencia, umbral, códigos de salida). Uno recalcula todo el agregado solo con `json` y diccionarios, sin Polars ni Pydantic, y coincide en las 21.529 filas. [Detalle por archivo](docs/decisiones.md#tests).

La [CI](.github/workflows/ci.yml) corre lint, formato y tests en Ubuntu y Windows con Python 3.11 y 3.13. Allí se saltan los dos tests que usan el archivo real, porque no está en el repositorio.

---

## Cómo lo llevaría a producción

- **Carga incremental:** `updated_at` como marca de agua, recalculando solo los días afectados.
- **Cambios de estado y datos tardíos** (un `APPROVED` que días después pasa a `VOIDED`): `MERGE` por `id` en Iceberg o Delta Lake, que además publican todo o nada en un solo commit.
- **Validación a escala:** vectorizada con Polars o Spark para cientos de millones de registros, y Pydantic para la ingesta en línea.
- **Orquestación y alertas** sobre las métricas de `run_report.json` (tasa de rechazo, cuadre, volumen por día).
- **Contrato con el productor:** confirmar moneda y zona horaria, y publicar el contrato como JSON Schema ([con dos cuidados](docs/decisiones.md#contrato-para-el-productor-json-schema)).
