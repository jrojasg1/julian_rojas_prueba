# Perfil de datos: `transactions_50k.jsonl`

Generado con `python scripts/profile_data.py`. Es determinista: si el archivo no
cambia, este documento tampoco.

## Resumen

| Revisión | Resultado |
|---|---|
| Líneas totales | 50,000 |
| Líneas con JSON inválido | 0 |
| IDs únicos / IDs repetidos | 50,000 / 0 |
| Filas idénticas repetidas | 0 |
| BIN: longitudes encontradas | {6: 50000} |
| BIN no numérico o ausente | 0 |
| `amount_in_cents` no entero | 0 |
| `amount_in_cents` mín / máx | 150,024 / 999,655,413 |
| `amount_in_cents` <= 0 | 0 |
| Formatos de `created_at` | {'9999-99-99 99:99:99': 50000} |
| Formatos de `updated_at` | {'9999-99-99 99:99:99': 50000} |
| Rango de `created_at` | 2024-04-01 00:08:37 -> 2024-09-28 23:54:45 |
| `updated_at` < `created_at` | 0 |
| Campo de moneda presente | no |

## Estados

| status | registros |
|---|---:|
| `APPROVED` | 42,427 |
| `DECLINED` | 7,031 |
| `ERROR` | 542 |

## Medio de pago

| payment_method_type.type | registros |
|---|---:|
| `CARD` | 50,000 |

## Estado vs código de respuesta del procesador

| status / processor_response_code | registros |
|---|---:|
| `APPROVED / 00` | 42,427 |
| `DECLINED / 05` | 1,200 |
| `DECLINED / 41` | 1,183 |
| `DECLINED / 43` | 1,111 |
| `DECLINED / 51` | 1,153 |
| `DECLINED / 54` | 1,194 |
| `DECLINED / 61` | 1,190 |
| `ERROR / 91` | 182 |
| `ERROR / 92` | 166 |
| `ERROR / 96` | 194 |

## Distribución por hora de `created_at`

| hora | registros |
|---|---:|
| `00` | 2,028 |
| `01` | 2,116 |
| `02` | 2,098 |
| `03` | 2,040 |
| `04` | 2,109 |
| `05` | 2,097 |
| `06` | 2,132 |
| `07` | 2,147 |
| `08` | 2,037 |
| `09` | 2,056 |
| `10` | 2,026 |
| `11` | 2,134 |
| `12` | 2,060 |
| `13` | 2,181 |
| `14` | 2,074 |
| `15` | 2,078 |
| `16` | 2,025 |
| `17` | 2,034 |
| `18` | 2,149 |
| `19` | 2,019 |
| `20` | 2,135 |
| `21` | 2,011 |
| `22` | 2,114 |
| `23` | 2,100 |

## Campos presentes

| campo raíz | registros |
|---|---:|
| `amount_in_cents` | 50,000 |
| `created_at` | 50,000 |
| `id` | 50,000 |
| `payment_method_type` | 50,000 |
| `status` | 50,000 |
| `updated_at` | 50,000 |

| payment_method_type.extra | registros |
|---|---:|
| `authorizer_transaction_id` | 50,000 |
| `bin` | 50,000 |
| `card_holder` | 50,000 |
| `external_identifier` | 50,000 |
| `is_three_ds` | 50,000 |
| `processor_response_code` | 50,000 |
| `three_ds_auth_type` | 50,000 |
| `unique_code` | 50,000 |

## Lectura de los hallazgos

- `card_holder` es un **dato personal**. El contrato (`txn_pipeline/schema.py`) lo
  descarta en el parseo y no aparece en ninguna salida.
- Las fechas no traen zona horaria. La distribución por hora es plana, así que
  el archivo no permite deducir la zona. Se asume hora local de Colombia (ver README).
- `APPROVED` siempre coincide con el código `00`. El pipeline lo monitorea como
  advertencia, pero no rechaza registros por esa regla.
