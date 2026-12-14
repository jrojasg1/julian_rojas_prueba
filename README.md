# Resumen de transacciones aprobadas por BIN y día

Script en Python que lee `transactions_50k.jsonl`, valida y procesa las transacciones con tarjeta, y genera una vista agregada en **Parquet** con:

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

**Antes de ejecutar, agrega los datos:** el archivo `transactions_50k.jsonl` no está en el repositorio porque `card_holder` trae nombres de personas. Cópialo en la carpeta `data/input/`, así:

```
data/input/transactions_50k.jsonl
```

Si no está, el script termina con código `2` ("No existe el archivo de entrada") y los dos tests que usan el archivo real se saltan.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python -m txn_pipeline
```

Con eso se lee `data/input/transactions_50k.jsonl` y se escriben `data/output/resumen_bin_dia.parquet` y `data/output/run_report.json`. Todas las rutas se pueden cambiar:

```bash
python -m txn_pipeline --input otra/ruta.jsonl --output-dir salida/ --quarantine-dir cuarentena/ --max-reject-ratio 0.01
```

| Código de salida | Significado |
|---|---|
| `0` | Salida publicada |
| `1` | Falló una validación de calidad: **no se publicó** ninguna salida |
| `2` | No existe el archivo de entrada |

**Tests y lint:**

```bash
pip install -r requirements-dev.txt
python -m pytest        # 74 tests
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

1. **"Aprobada" significa `status == "APPROVED"`.** `DECLINED` y `ERROR` no suman. Si llegaran `VOIDED` (anulada) o `PENDING`, tampoco sumarían: una anulación revierte la aprobación y una pendiente todavía no está aprobada.
2. **El día sale de `created_at`.** Es la fecha en que ocurrió la transacción; `updated_at` es la fecha del último cambio de estado.
3. **El día se toma tal como viene en el archivo (se asume hora de Colombia).** Las fechas no traen zona horaria y la distribución por hora es plana, así que no se puede deducir. Impacto si fueran UTC: 8.848 aprobadas (20,9 %), las creadas entre 00:00 y 04:59, pasarían al día anterior, y cambiarían 12.961 llaves (bin, día), cerca del 60 % de la salida. El total aprobado no cambia. Es lo primero que confirmaría con el equipo que produce los datos.
4. **La moneda es COP.** No existe un campo de moneda. Si existiera, la moneda tendría que ser parte de la llave del agregado: no se pueden sumar pesos con dólares.
5. **`amount_in_cents` está en centavos.** Lo indica el nombre del campo y lo confirma el rango observado (de 150.024 a 999.655.413, es decir, de 1.500 a 9,99 millones de pesos).
6. **Una transacción se identifica por `id`.** Si un id aparece varias veces, solo cuenta la versión con `updated_at` más reciente. Si hay empate, gana la última línea del archivo.
7. **Si la versión más reciente de un id está en cuarentena, su estado vigente es desconocido y el id se deja fuera.** Ejemplo: un `APPROVED` válido seguido de un `VOIDED` posterior con el BIN dañado. Contar el `APPROVED` inflaría el dinero aprobado, porque la transacción pudo haberse anulado. Por eso todas las versiones de ese id quedan fuera del resumen y se reportan en `run_report.json` → `held` (ids, versiones y monto aprobado retenido), con una advertencia. Se retiene cuando la versión rechazada tiene `updated_at` mayor o igual que la última válida, o cuando no se puede leer su fecha. Si la rechazada es más vieja, la válida manda. Retener subestima en lugar de sobrestimar, y las versiones retenidas cuentan para el umbral de exclusión.
8. **Alcance: solo tarjetas.** El contrato exige `payment_method_type.type == "CARD"`, porque el BIN solo existe en tarjetas.
9. **BIN de 6 u 8 dígitos.** El archivo solo trae BIN de 6, pero se aceptan 8 porque ISO/IEC 7812 amplió el BIN a 8 dígitos en 2022. Se guarda como texto para no perder ceros a la izquierda.

## Hallazgos del perfil de datos

El archivo está **limpio**:

- 0 líneas con JSON inválido, 0 ids repetidos y 0 filas duplicadas.
- Todos los BIN tienen 6 dígitos, todos los montos son enteros positivos y siempre `updated_at ≥ created_at`.
- Estados: 42.427 `APPROVED`, 7.031 `DECLINED` y 542 `ERROR`.
- `APPROVED` siempre trae `processor_response_code = "00"`, y los rechazos traen códigos estándar (05, 51, 54, 61…).
- `payment_method_type.extra.card_holder` trae **nombres de personas**.
- 112 transacciones (100 aprobadas) se crean antes de medianoche y se actualizan después. Por eso importa usar `created_at`: con `updated_at` cambiarían 200 filas de la salida.

Por eso la deduplicación y la cuarentena **no se activan con este archivo**: el reporte muestra `duplicates_removed: 0`, `rejected_records: 0` y `held.ids: []`. Están ahí porque el próximo archivo puede no venir limpio, y los tests las prueban con casos fabricados a propósito.

---

## Decisiones de diseño

### Contrato híbrido: Pydantic por registro y Polars para el conjunto

Ninguna de las dos herramientas cubre todo por sí sola:

- **Pydantic** valida **cada registro**: tipos, JSON anidado (`payment_method_type.extra.bin`), valores permitidos y mensajes de error por línea. Una línea rota va a cuarentena y no tumba la ejecución; en cambio, con `pl.read_ndjson` una sola línea mala hace fallar la lectura de todo el archivo. Los montos se validan en **modo estricto**: `1500.5` o `"1500"` se rechazan en vez de convertirse en silencio.
- **Polars** valida **el conjunto**: cosas que no se ven mirando una línea sola, como llaves duplicadas o el cuadre de totales.

Los formatos se validan con patrones explícitos, aplicados con `re.fullmatch` sobre el texto completo:

- **Fechas:** solo texto con fecha y hora completas (`YYYY-MM-DD HH:MM:SS` o ISO 8601 con `T`). Sin esta regla, Pydantic aceptaría en silencio un timestamp numérico (`1720000000`) o una fecha sin hora (`"2024-07-03"`), que se leería como medianoche. Si llegan fechas con zona horaria (`...Z`, `-05:00`), se convierten a hora de Colombia (UTC-5 fijo) antes de calcular el día.
- **BIN:** `[0-9]` en vez de `\d`, porque en Python `\d` también acepta dígitos Unicode, como los arábigos (`٤٥٠٦٦٨`).
- **Sin saltos de línea:** como el patrón tiene que cubrir todo el texto, un salto de línea final (`"450668\n"`) no pasa.

*Costo:* Pydantic valida en Python, línea por línea. Con 50.000 líneas la ejecución completa tarda menos de 1 segundo. Con cientos de millones de registros convendría validar de forma vectorizada (ver "Cómo lo llevaría a producción").

### Dinero sin floats

Los montos se suman como **enteros en centavos** (`int64`). La columna en pesos se calcula como `Decimal(18,2)`, nunca como `float`. Un test verifica que no se pierda precisión con montos en el límite donde `float64` deja de ser exacto.

### Idempotencia comprobable

Ejecutar el script dos veces produce **archivos idénticos byte a byte**:

- Filas ordenadas por `(bin, dia)`, esquema fijo y compresión fija (zstd nivel 3).
- Nada que dependa del momento de ejecución: el reporte no tiene marcas de tiempo y guarda nombres de archivo en vez de rutas absolutas.
- La salida siempre se **sobrescribe completa**; nunca se le agregan filas a la anterior.
- Los JSON se escriben con claves ordenadas y finales de línea LF, en cualquier sistema operativo.
- `run_report.json` incluye el SHA-256 de la entrada y de la salida, así que se puede comprobar con `sha256sum`.

Lo cubre el test `test_ejecutar_dos_veces_produce_los_mismos_bytes`, que ejecuta el pipeline dos veces y compara los archivos byte a byte. Con el archivo real se puede comprobar a mano con `make idempotency`.

### Escritura sin estados a medias

Cada archivo se escribe de forma atómica: primero en un temporal del mismo directorio y luego se renombra con `os.replace`. Así nunca queda un Parquet corrupto ni a medio escribir, y hay un test que lo comprueba.

La atomicidad es por archivo, no del conjunto. Por eso se publican en orden: el Parquet primero y el reporte al final. El reporte funciona como marcador de commit: guarda el `sha256` del Parquet (`output.sha256`), y si no coincide, la última ejecución quedó incompleta.

`rejected.jsonl` es de la última ejecución, haya terminado bien o no. El Parquet y el reporte son de la última ejecución exitosa. Es intencional: si una ejecución falla por el umbral, termina con código 1 y su mensaje apunta a la cuarentena para diagnosticar.

### Validaciones de calidad que detienen la ejecución

Antes de publicar se verifican 7 reglas, y si alguna falla la ejecución termina con código 1 sin publicar el Parquet ni el reporte:

| Validación | Qué garantiza |
|---|---|
| `cuadre_cantidad` / `cuadre_monto_cents` | La suma del agregado es igual a la suma de las aprobadas deduplicadas: no se perdió ni se duplicó dinero |
| `llave_unica_bin_dia` | Una sola fila por (BIN, día) |
| `schema_salida`, `sin_nulos`, `conteos_y_montos_positivos` | La salida tiene el esquema y los valores esperados |
| `pesos_igual_cents_sobre_100` | Las dos columnas de monto son coherentes |

Además, si se excluye **más del 1 % de las líneas** (`--max-reject-ratio`), la ejecución se detiene. Cuentan como excluidas las líneas rechazadas y las versiones válidas retenidas por tener una versión más reciente en cuarentena (supuesto 7). Unas pocas líneas malas van a cuarentena, pero si el problema es el archivo completo (otro esquema, archivo truncado) es mejor detenerse que publicar un agregado incompleto.

**Limitación conocida:** si la línea rechazada ni siquiera es JSON válido, no se puede rescatar su `id`, así que no se sabe si era la versión más reciente de alguna transacción. Ese riesgo solo lo acota el umbral de exclusión.

Como verificación independiente, un test recalcula el agregado sobre el archivo real usando solo `json` y diccionarios (sin Polars ni Pydantic) y comprueba que coincide en las 21.529 filas.

### Datos personales y PCI

- El contrato usa `extra="ignore"`: `card_holder` y los demás identificadores **nunca se cargan en memoria**.
- La salida solo contiene el BIN, que no identifica a una persona.
- Los errores de validación se registran con `include_input=False`, así que el valor rechazado nunca aparece en logs ni en la cuarentena.
- La cuarentena **no copia la línea**: guarda el número de línea, el SHA-256 de la línea, el motivo del rechazo y, si se pueden leer, el `id` y el `updated_at` (ninguno es dato personal). Con eso se ubica en el archivo fuente sin duplicar los datos personales. La carpeta de cuarentena está fuera del repositorio (`.gitignore`).

### Lo que no se usó, y por qué

Ni Spark, ni Docker, ni un orquestador. Con 50.000 filas (22 MB) el pipeline corre en menos de un segundo en una sola máquina, y esa infraestructura agregaría complejidad sin beneficio. El diseño en módulos con funciones puras permite cambiar el motor más adelante sin reescribir la lógica.

---

## Tests y CI

74 tests en [`tests/`](tests/):

| Archivo | Qué cubre |
|---|---|
| `test_schema.py` | BIN inválido (incluidos dígitos Unicode y saltos de línea), montos float/string/negativos/cero, fechas aceptadas y rechazadas (numéricas, sin hora, inexistentes), ids inválidos, campos obligatorios, estado desconocido, medio de pago distinto, zona horaria, cronología, `card_holder` excluido |
| `test_transform.py` | Ids ambiguos (versión rechazada más nueva, más vieja, empate, sin fecha), deduplicación (versión más reciente, empates, orden del archivo), filtro de aprobadas, límite de medianoche, ceros a la izquierda en el BIN, montos enormes, entrada vacía |
| `test_quality.py` | Las validaciones detectan montos alterados, filas perdidas y llaves duplicadas |
| `test_pipeline.py` | Cuarentena sin datos personales y con id rescatado, ids retenidos cuando su versión más reciente es inválida (caso de auditoría), JSON roto que no retiene ids, retenidas que cuentan para el umbral, duplicados que no inflan el monto, idempotencia byte a byte, umbral de rechazo, falla sin corromper la salida anterior, códigos de salida, cuadre contra un cálculo independiente, Parquet entregado igual al regenerado |

La [CI](.github/workflows/ci.yml) corre en **Ubuntu y Windows con Python 3.11 y 3.13**: lint, formato y tests. Como el archivo real no está en el repositorio, los dos tests que lo usan se saltan (cuadre contra un cálculo independiente y Parquet entregado igual al regenerado); se ejecutan en local al copiar el archivo en `data/input/`.

---

## Cómo lo llevaría a producción

- **Carga incremental:** procesar solo lo nuevo usando `updated_at` como marca de agua, y recalcular únicamente los días afectados (sobrescribiendo particiones `dia=YYYY-MM-DD`).
- **Datos que llegan tarde y cambios de estado** (por ejemplo, una transacción `APPROVED` que días después pasa a `VOIDED`): una tabla Delta Lake o Apache Iceberg con `MERGE` por `id` en la capa de detalle, y el agregado recalculado para los días tocados.
- **Publicación de todo o nada:** con Delta Lake o Iceberg, el Parquet y sus metadatos se publican en un solo commit del registro de transacciones: los consumidores ven todo o nada. La alternativa clásica es el marcador `_SUCCESS` de Spark/Hadoop: se escribe al final, y los consumidores solo leen la carpeta si existe.
- **Contrato publicado para el productor:** exportar el modelo de Pydantic a JSON Schema y publicarlo en un registro de esquemas, para que el equipo que produce los datos valide antes de enviar. Dos cuidados:
  - Declarar las fechas con un `pattern` explícito y no con `format: date-time`, que exige la `T` y la zona horaria de RFC 3339 y rechazaría el 100 % de este archivo.
  - Agregar un test que compare el veredicto del JSON Schema con el del código, no solo su texto. Algunas reglas no se pueden expresar en JSON Schema (`1500.0` frente a `1500`, `updated_at ≥ created_at`, fechas inexistentes), así que el JSON Schema sería un filtro previo necesario pero no suficiente.

  En este reto no lo incluí porque no hay un equipo productor que lo use.
- **Validación a escala:** con volúmenes de cientos de millones, validar el contrato de forma vectorizada (Polars o Spark) y dejar Pydantic para la ingesta en línea (APIs, eventos).
- **Orquestación y observabilidad:** Airflow o Dagster, publicando las métricas de `run_report.json` (tasa de rechazo, cuadre, volumen por día) y alertando cuando cambian bruscamente.
- **Moneda y zona horaria:** confirmarlas con el equipo que produce los datos e incorporarlas al contrato en vez de asumirlas.
