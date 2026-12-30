# ✈️ FlightPulse Matrix v5.0 — Documentación Técnica Completa del Repositorio

**FlightPulse Matrix v5.0** es un sistema self-hosted de costo cero (`$0/mes`) para monitorear precios reales de vuelos en Google Flights sobre una matriz de hasta **50 destinos activos × 10 combinaciones de fechas = 500 `date_slots` activos**. Soporta corredores multi-aeropuerto (`N orígenes × M destinos`), competencia multi-mercado (`gl_pool`: `MX, IT, DE` por defecto), extracción dual-tab (`Más baratos` vs. `Mejores`), **sharding dinámico por peso** (`1..12` shards vía `--plan-shards --target-weight 110 --max-shards 12`) sobre un **pipeline de 5 jobs con auditoría y rescate automático** en GitHub Actions (`plan-shards` ➔ `scan-flight-matrix` ➔ `audit-missing` ➔ `rescue-missing` ➔ `verify-complete`), **buffer en RAM** (para que Neon Serverless PostgreSQL pueda suspenderse durante el scraping) y alertas HTML compactas consolidadas por Telegram.

> **Propósito de este README:** Servir como mapa técnico autocontenido para que cualquier persona o agente de IA sin contexto previo entienda la arquitectura, esquema de base de datos, contratos entre módulos, reglas de negocio, invariantes críticas, flujos CI/CD y comandos operativos de todo el repositorio.

---

## 🧭 Tabla de Contenidos

1. [Resumen del Sistema y Capacidades](#1-resumen-del-sistema-y-capacidades)
2. [Estructura Completa del Repositorio](#2-estructura-completa-del-repositorio)
3. [Arquitectura General y Flujo de Ejecución en 3 Fases](#3-arquitectura-general-y-flujo-de-ejecución-en-3-fases)
4. [Modelo de Datos en Neon PostgreSQL (`src/db.py`)](#4-modelo-de-datos-en-neon-postgresql-srcdbpy)
5. [Guía Detallada por Módulo](#5-guía-detallada-por-módulo)
6. [Automatización en GitHub Actions (`.github/workflows/flight_tracker.yml`)](#6-automatización-en-github-actions-githubworkflowsflight_trackeryml)
7. [Variables de Entorno y Configuración](#7-variables-de-entorno-y-configuración)
8. [Instalación, Uso Local y Verificación](#8-instalación-uso-local-y-verificación)
9. [Invariantes y Reglas Críticas para Modificaciones](#9-invariantes-y-reglas-críticas-para-modificaciones)

---

## 1. Resumen del Sistema y Capacidades

- **Corredores `N:M` y Protobuf `?tfs=` (`src/tfs_builder.py`):** Genera URLs deterministas de Google Flights para múltiples aeropuertos de origen y destino (p. ej. `MEX, NLU ➔ NRT, HND`), con expansión automática de códigos metropolitanos (`METRO_IATA_EXPANSION_MAP`, p. ej. `TYO ➔ NRT, HND`), tipo de viaje, cabina, pasajeros, escalas máximas, aerolíneas permitidas, equipaje de mano y ventanas horarias de salida/llegada.
- **Competencia Multi-GL en RAM (`src/scraper.py`):** Cada `date_slot` compite a través de su `gl_pool` (por defecto `MX, IT, DE`) reutilizando una sola sesión de Chrome con Patchright (preservando cookies de sesión de Google entre destinos en `reset_for_new_destination()` para evitar cookie-jar frío). Conserva únicamente la oferta con menor `effective_price = cheapest_tab_price or best_tab_price` (los empates respetan el orden del pool, favoreciendo `MX` primero) y persiste `winning_gl`, `last_winning_gl` y `all_time_low_gl`.
- **Extracción Directa Dual-Tab (`src/scraper.py`, `src/ds1_parser.py`):** Navega directamente a la vista `Más baratos` (`tfu=EgoIABAAGAAgAigB`), espera determinísticamente a que los 3 indicadores visuales de carga lleguen a `0` (+ lectura confirmatoria a los `500 ms`), incorpora salida temprana por estabilidad de precios (`PriceStabilityTracker`: `direct_cheapest_stable_early`), aborto rápido de cascarones vacíos (`direct_cheapest_aborted_empty_shell` a los `>= 20.0s`) y corte fail-fast ante `HARD_BLOCK_REASONS` (con reciclaje de contexto in-place y omisión de Tier 3 en `direct`). Bloquea recursos pesados (`image`, `media`, `font`) y telemetría, y consolida ofertas entre DOM seccionado (`Top` = Mejores, `Other` = Más baratos), RPC XHR `GetShoppingResults` y JSON SSR `AF_initDataCallback(ds:1)`, con fallback HTTP SSR (`curl_cffi`, `primp` y `fast-flights`).
- **Inteligencia de Ventana de 329 Días (`src/config.py`, `src/db.py`):** Evalúa `max(outbound_date, return_date)` respecto a `GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS` (`329` días por defecto, parametrizado dinámicamente en `src/db.py` sin `'330 days'` hardcodeado). Las fechas futuras quedan en estado `FUTURE_RELEASE` (no se scrapean ni generan alertas hasta entrar en ventana activa).
- **Patrón Zero-DB Worker Shards + `[NEON_SLEEP]` (`src/runner.py`, `src/db.py`, `.github/workflows/flight_tracker.yml`):**
  - En CI (`flight_tracker.yml`), `plan-shards` genera paquetes de trabajo (`--work-package-file`), los workers `scan-flight-matrix` y `rescue-missing` corren **100% sin `DATABASE_URL` ni credenciales de Telegram** emitiendo `--results-out`, y los jobs ligeros `audit-missing` / `verify-complete` ejecutan el flush atómico (`--results-dir`) y las alertas centralizadas **cerrando Neon antes de llamar a Telegram**.
  - En ejecución local standalone (sin `--work-package-file` / `--results-out`), conserva el flujo de 3 fases en RAM: **Fase 1** lee slots vencidos y cierra la conexión DB (`close_db_connection()`), **Fase 2** scrapea 100% en RAM (0 consultas SQL), **Fase 3** reconecta, hace flush atómico, cierra Neon y envía digests de Telegram.
- **Red de 3 Niveles con Redacción de Secretos (`src/config.py`, `src/runner.py`):** El código soporta prioridad estricta **Nivel 1: Cloudflare WARP (`SOCKS5_PROXY`) ➔ Nivel 2: Directo (`None`) ➔ Nivel 3 opcional: `PROXY_LIST` (intercalado por cuenta)**, con `ProxyCircuitBreaker` y sanitización obligatoria de credenciales/IPs en logs (`redact_proxy_for_log`, `sanitize_log_text`). En producción en GitHub Actions, `PROXY_LIST` fue retirado del workflow y los runners operan exclusivamente con canales gratuitos `[WARP (Tier 1), Direct (Tier 2)]`.
- **Alertas Telegram de Alta Señal (`src/alerts.py`):** Evalúa únicamente **Meta** (`TARGET_BREACH`) y **Bajo Histórico** (`ALL_TIME_LOW`, caída `>= 2%`) sin cooldowns artificiales, enviando **1 mensaje HTML compacto por destino** con enlaces `[Reservar]` apuntando al `winning_gl`.
- **Control Center (`app.py`):** Interfaz Streamlit protegida por contraseña (`APP_PASSWORD`) con 3 pestañas: matriz comparativa y gráficos Plotly, constructor de destinos/fechas (Calendario, Pegar fechas, Generador automático, Pegar URLs) y escáner en vivo/diagnóstico de proxies/probador de Telegram.

> **Nota sobre versiones en código:** `src/__init__.py` mantiene `__version__ = "4.0.0"` (y algunos encabezados/nombres heredados como el `name:` de `.github/workflows/flight_tracker.yml` conservan etiquetas históricas), mientras que la implementación real en `HEAD` (`config.py`, `db.py`, `scraper.py`, `runner.py`, `alerts.py`, `app.py`, `.github/workflows/flight_tracker.yml`) corresponde a la arquitectura **v5.0** (matriz `50×10`, sharding dinámico por peso `1..12` en pipeline de 5 jobs con rescate, `gl_pool`, buffer en RAM).

---

## 2. Estructura Completa del Repositorio

```text
.
├── .github/
│   └── workflows/
│       └── flight_tracker.yml          # Pipeline de 5 jobs con sharding dinámico (1..12 shards + rescate, Xvfb + WARP)
├── .streamlit/
│   └── config.toml                     # Tema oscuro ejecutivo y configuración del servidor Streamlit
├── scripts/
│   ├── benchmark_http_vs_browser.py    # Benchmark A/B empírico solo-lectura: Patchright Browser vs HTTP curl_cffi ds:1
│   ├── consolidate_diagnostics.py      # Consolidador de diagnósticos por shard en run_diagnostics.md y $GITHUB_STEP_SUMMARY
│   └── simulate_alert_triggers.py      # Auditoría de BD y simulación lossless con rollback de triggers de alerta
├── skills/                             # Skills locales de diseño UI/UX para asistentes de IA (no usados en runtime)
│   ├── emil-desing-eng/
│   ├── frontend-design/
│   ├── taste-skill/
│   ├── ui-styling/
│   └── ui-ux-pro-max/
├── src/
│   ├── __init__.py                     # Metadatos del paquete
│   ├── config.py                       # Carga de env/secrets, constantes, ventana 329d, pool de proxies y redacción
│   ├── db.py                           # Esquema Neon PostgreSQL (schema_meta v5.1), pool thread-local, caché 180s, sharding y batch flush
│   ├── tfs_builder.py                  # Codificador/decodificador Protobuf ?tfs= N:M, FilterProfile y generador de matriz
│   ├── ds1_parser.py                   # Parser ds:1 SSR, RPC GetShoppingResults, tarjetas DOM/ARIA y escudo de divisa
│   ├── scraper.py                      # Sesión Patchright pooled, espera determinística, fallbacks HTTP y Multi-GL
│   ├── alerts.py                       # Evaluador TARGET_BREACH / ALL_TIME_LOW, formateador HTML y fallback urllib Telegram
│   └── runner.py                       # CLI y orquestador Zero-DB Worker Shards / 3 fases en RAM con ProxyCircuitBreaker y señales
├── tests/
│   ├── test_dashboard_performance.py   # Suite de benchmarks/integración (bench_1–bench_43) DB/UI/Scraper
│   └── test_resilience.py              # Suite unitaria de resiliencia (35 tests: WARP, CB, Zero-DB shards, init_db fast-path, diagnóstico, CI y rescate)
├── pytest.ini                          # Configuración de pytest (testpaths=tests, norecursedirs=skills tmp scratch .git)
├── tmp/                                # Artefactos temporales locales (ignorado por Git; ej. benchmark_ab.csv)
├── scratch/                            # Notas/archivos temporales locales (ignorado por Git)
├── app.py                              # Aplicación web Streamlit (Executive Control Center)
├── requirements.txt                    # Dependencias Python de producción y testing
├── requirements-lite.txt               # Dependencias mínimas (psycopg[binary] + python-dotenv) para jobs ligeros de CI
├── .env.example                        # Plantilla documentada de variables de entorno
├── .gitignore                          # Exclusiones (.env, __pycache__, .venv, *.log, tmp/, scratch/)
└── README.md                           # Este documento
```

---

## 3. Arquitectura General y Flujo de Ejecución en 3 Fases

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│                     STREAMLIT CONTROL CENTER (app.py)                        │
│  • Auth gate (APP_PASSWORD) + Top Metrics Ribbon (1 consulta CTE cacheada)   │
│  • Tab 1: Matriz de Precios (POS, link dinámico, barras y líneas Plotly)     │
│  • Tab 2: Destinos y Fechas (CRUD N:M, gl_pool, Calendario/Pegar fechas/Auto/URLs) │
│  • Tab 3: Escáner en Vivo, Probador Telegram, Salud Scraper y Red/Proxies    │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│               NEON SERVERLESS POSTGRESQL (src/db.py, psycopg v3)             │
│  destinations (≤50) ──► date_slots (≤500) ──► price_snapshots & alert_logs   │
│  • Conexión thread-local persistente + caché de lectura 180s + retry Neon    │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│       DISPATCHER SHARDED EN 3 FASES (cron-job.org ➔ GHA ➔ src/runner.py)     │
│                                                                              │
│  FASE 1 — Lectura única (~1s, o vía --work-package-file en Zero-DB CI):      │
│    init_db() [fast-path schema_meta v5.1] ➔ fetch_shard_due_work_package()   │
│    ➔ close_db_connection()  [NEON_SLEEP: 0 conexiones durante el scraping]   │
│                                                                              │
│  FASE 2 — Scraping 100% en RAM (0 llamadas SQL, sin DB ni Telegram en CI):   │
│    Por cada destino del shard y cada date_slot en ventana (≤329d):           │
│    scrape_date_slot_multi_gl() sobre gl_pool (MX, IT, DE)                    │
│    Red: Tier 1 WARP ➔ Tier 2 Direct (➔ Tier 3 PROXY_LIST opcional local)     │
│    SIGTERM/SIGINT (flag suave) + soft_budget_seconds ➔ --results-out / flush │
│                                                                              │
│  FASE 3 — Flush atómico + Alertas (~2s, centralizado en --results-dir en CI):│
│    flush_shard_results_batch() ➔ evaluate_slot_alert_triggers()              │
│    ➔ close_db_connection() [antes de Telegram]                               │
│    ➔ format_consolidated_destination_digest() ➔ send_telegram_message()      │
│    ➔ record_alerts_batch() (si hubo envíos exitosos)                         │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Cómo funciona el Sharding Dinámico (`compute_dynamic_shard_plan` + `assign_destinations_to_shard`)
- **Peso estático por destino (`estimate_destination_shard_weight`):** Cada destino activo con slots en ventana recibe un peso determinista `round(slots * gl_count * corridor_multiplier, 2)`, donde `corridor_multiplier = 1.0 + min(0.30, 0.02 * max(0, origin_count * destination_count - 4))` (independiente de `last_checked_at` o tiempos de ejecución en caliente).
- **Planificación dinámica (`--plan-shards`, `compute_dynamic_shard_plan`):** Suma el peso de los destinos con slots vencidos y calcula `total_shards = min(max_shards, active_dests, ceil(total_weight / target_weight))` (en CI: `--target-weight 110 --max-shards 12`; retorna `0` si no hay slots vencidos, o respeta `--total-shards-override` cuando es `> 0`). Este cálculo alimenta el pipeline de 5 jobs en GitHub Actions: `plan-shards` ➔ `scan-flight-matrix` ➔ `audit-missing` ➔ `rescue-missing` ➔ `verify-complete`.
- **Bin-packing ponderado (`partition_destinations_into_shards` / `assign_destinations_to_shard`):** Ordena los destinos activos por `(-weight, -active_slot_count, destination_id)` y asigna cada uno al shard con menor carga acumulada (desempate por menor `shard_index`). Esto garantiza que los `total_shards` planificados procesen subconjuntos **100% disjuntos** de destinos y nunca compitan por el mismo destino ni dupliquen alertas de Telegram.
- **Criterio de slot vencido (`due`):** `is_active = TRUE` (slot y destino), `outbound_date` entre `CURRENT_DATE` y `CURRENT_DATE + GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS` (default `329` días, parametrizado dinámicamente en SQL sin `'330 days'` hardcodeado), `return_date` (si existe) `<= CURRENT_DATE + GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS`, y `last_checked_at IS NULL` o `last_checked_at <= NOW() - (GREATEST(0, check_interval_minutes - DUE_GRACE_MINUTES) * INTERVAL '1 minute')` (por defecto `60 - 5 = 55 min`).

---

## 4. Modelo de Datos en Neon PostgreSQL (`src/db.py`)

El esquema consta de **4 tablas de dominio** más la tabla de control de versión `schema_meta` (`SCHEMA_VERSION = "5.1"`). `init_db()` aplica un **fast-path sin advisory lock ni DDL** cuando `schema_meta.version == SCHEMA_VERSION`; `--init-db-only` invoca `init_db(force=True)` para ejecutar siempre la creación/migración idempotente bajo `pg_advisory_xact_lock(742918341)`:

### 1. `destinations`
Representa un corredor aéreo monitoreado (`N:M`) y su perfil de búsqueda.
- **Columnas principales:**
  - `id SERIAL PRIMARY KEY`, `name TEXT NOT NULL` (índice único case-insensitive `idx_destinations_unique_name` sobre `LOWER(TRIM(name))`).
  - `origin VARCHAR(64)`, `destination VARCHAR(64)` (cadenas CSV canónicas, ej. `'MEX,NLU'`).
  - `origin_airports TEXT[]`, `destination_airports TEXT[]` (arreglos normalizados de IATAs).
  - `trip_type VARCHAR(20)` (`'round-trip'` o `'one-way'`), `currency VARCHAR(10)` (`'MXN'`), `gl VARCHAR(10)` (`'MX'`), `gl_pool VARCHAR(64)` (`'MX,IT,DE'`), `hl VARCHAR(10)` (`'es'`).
  - `target_price NUMERIC(12, 2) NOT NULL`, `check_interval_minutes INTEGER DEFAULT 60`.
  - `filter_config JSONB DEFAULT '{}'` (serialización de `FilterProfile`).
  - `is_active BOOLEAN DEFAULT TRUE`, `created_at TIMESTAMPTZ DEFAULT NOW()`.
- **Índices:** `PRIMARY KEY (id)` e índice único case-insensitive `idx_destinations_unique_name` sobre `(LOWER(TRIM(name)))`.
- **Nota de actualización:** `update_destination()` actualiza el perfil y regenera automáticamente `google_flights_url` de todos sus `date_slots` hijos en un único `executemany`.

### 2. `date_slots`
Representa cada combinación de fechas bajo un destino (hasta `10` activos por destino y `500` globales).
- **Columnas principales:**
  - `id SERIAL PRIMARY KEY`, `destination_id INTEGER REFERENCES destinations(id) ON DELETE CASCADE`.
  - `label TEXT`, `outbound_date VARCHAR(15) NOT NULL` (`YYYY-MM-DD`), `return_date VARCHAR(15)`, `google_flights_url TEXT NOT NULL`, `is_active BOOLEAN DEFAULT TRUE`.
  - Estado de ejecución y alertas: `last_checked_at`, `last_alerted_at`, `last_alerted_price`.
  - Caché de última cotización: `latest_cheapest_price`, `latest_best_price`, `latest_airline`, `latest_stops`, `latest_duration`, `latest_origin_airport`, `latest_destination_airport`, `latest_best_origin_airport`, `latest_best_destination_airport`, `latest_is_self_transfer`.
  - Trazabilidad Multi-GL e histórico: `last_winning_gl VARCHAR(8) DEFAULT 'MX'`, `all_time_low_price NUMERIC(12, 2)`, `all_time_low_gl VARCHAR(8)`.
- **Índices:** `PRIMARY KEY (id)`, `idx_date_slots_destination_id (destination_id)` e `idx_date_slots_due_queue (is_active, last_checked_at ASC NULLS FIRST)`.

### 3. `price_snapshots`
Serie temporal histórica de cada escaneo exitoso.
- **Columnas principales:**
  - `id SERIAL PRIMARY KEY`, `date_slot_id -> date_slots(id) ON DELETE CASCADE`, `destination_id -> destinations(id) ON DELETE CASCADE`, `scraped_at TIMESTAMPTZ DEFAULT NOW()`.
  - Datos de pestaña Más baratos: `cheapest_tab_price NOT NULL`, `cheapest_airline`, `cheapest_stops`, `cheapest_duration`, `cheapest_dep_arr`, `origin_airport`, `destination_airport`.
  - Datos de pestaña Mejores: `best_tab_price`, `best_airline`, `best_stops`, `best_duration`, `best_origin_airport`, `best_destination_airport`.
  - Metadatos: `is_self_transfer`, `winning_gl VARCHAR(8) DEFAULT 'MX'`, `extraction_source VARCHAR(30)`, `raw_top_offers JSONB` (se persiste vacío `[]` por defecto para reducir almacenamiento/egress; opt-in vía `STORE_RAW_TOP_OFFERS=true`).
- **Idempotencia en Fase 3:** `flush_shard_results_batch()` bloquea los `date_slots` existentes con `FOR KEY SHARE` (omitiendo slots eliminados durante el scraping) e inserta usando `ON CONFLICT (date_slot_id, scraped_at) DO NOTHING` con conteo exacto vía `RETURNING id` + `cur.nextset()` (respaldado por deduplicación defensiva en migración) para evitar duplicados ante reintentos de conexión a Neon (`_execute_with_neon_retry`, hasta 4 intentos con backoff `2s, 4s, 8s`).
- **Índices:** `PRIMARY KEY (id)`, `idx_price_snapshots_slot_time (date_slot_id, scraped_at DESC)`, `idx_price_snapshots_dest_time (destination_id, scraped_at DESC)`, `idx_price_snapshots_slot_scraped_unique` (`UNIQUE` sobre `(date_slot_id, scraped_at)`) e `idx_price_snapshots_scraped_source (scraped_at DESC) INCLUDE (extraction_source)`.

### 4. `alert_logs`
Bitácora de alertas despachadas a Telegram.
- **Columnas principales:** `id`, `destination_id` (`ON DELETE CASCADE`), `date_slot_id` (`ON DELETE SET NULL`), `sent_at`, `trigger_type` (`'TARGET_BREACH'`, `'ALL_TIME_LOW'`, `'TARGET_BREACH+ALL_TIME_LOW'`), `cheapest_price`, `best_price`, `message_preview`.
- **Índices:** `PRIMARY KEY (id)`, `idx_alert_logs_dest_sent (destination_id, sent_at DESC)`, `idx_alert_logs_slot_sent (date_slot_id, sent_at DESC)` e `idx_alert_logs_sent_at (sent_at DESC)`.

### Consultas de Cola, Auditoría de Faltantes y Optimizaciones de Acceso
- `fetch_shard_due_work_package(shard_index, total_shards, force_all, max_slots, due_grace_minutes, destination_id=None, slot_id=None, slot_ids=None)`: lectura única de Fase 1 (envuelta en `_execute_with_neon_retry`). Si se especifica `slot_ids` (usado por `rescue-missing` vía `--slot-ids-file`), `slot_id` o `destination_id`, omite el particionado `assign_destinations_to_shard` y selecciona directamente los slots activos objetivo dentro de la ventana `<= 330` días junto con sus baselines históricos (`historical_min_price`, `prev_effective_price`, `last_alerted_price`, `last_atl_alerted_price`).
- `fetch_missing_slots_since(planned_slot_ids, since_ts)` y `fetch_missing_slot_ids_since(planned_slot_ids, since_ts)`: devuelven los pares `(date_slots.id, date_slots.destination_id)` o solo los `date_slots.id` activos (con destino padre activo, ordenados por `destination_id ASC, id ASC`) que no registran ningún snapshot en `price_snapshots` con `scraped_at >= since_ts - 60s` (margen defensivo de `-60s` por *clock skew* entre runners y Neon), protegidos por `_execute_with_neon_retry`.
- `_ReusableConnectionContext`: mantiene una conexión `psycopg` thread-local reutilizable (`_IDLE_RECONNECT_SECONDS = 45.0` con keepalive `SELECT 1;`).
- `_READ_CACHE`: caché en memoria de `180.0s` (`DB_READ_CACHE_TTL_SECONDS`, default `180.0s`) para `list_destinations`, `list_date_slots`, `get_snapshots_for_destination`, `get_recent_alert_logs` y `get_dashboard_summary`. Se invalida automáticamente (`clear_db_cache()`) en toda escritura.
- `get_snapshots_for_destination()` omite `raw_top_offers` por defecto (`include_raw_offers=False`) para reducir payload de lectura en el dashboard.

---

## 5. Guía Detallada por Módulo

### `src/config.py`
- **Resolución de configuración (`_get_setting`):** Lee primero `os.getenv(key)` (cargado con `python-dotenv` o parser fallback de `.env`) y luego `st.secrets` si `streamlit` está importado.
- **Ventana de 329 días (`get_flight_window_status`):**
  - Toma `effective_d = max(out_d, ret_d)` si hay fecha de regreso.
  - Retorna `status`:
    - `EXPIRED`: `outbound_date < today`
    - `FUTURE_RELEASE`: `(effective_d - today).days > GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS` (default `329`; calcula `release_date` y `days_until_release`)
    - `ACTIVE_WINDOW`: dentro de `0..329` días (`is_searchable=True`)
    - `UNKNOWN`: fecha faltante o inválida
- **Pool y verificación de proxies (`get_proxy_pool`, `verify_proxy_tunnel`):**
  - Orden en código: `[SOCKS5_PROXY (si alcanzable), None (directo), ...PROXY_LIST intercalado]`. Cuando `PROXY_LIST` está vacío (como en GitHub Actions en producción), opera exclusivamente con `[WARP (Tier 1), Direct (Tier 2)]`.
  - `parse_proxy_list_raw()` acepta `http(s)://...`, `socks5://...`, `ip:port:user:pass` o `ip:port` separados por coma o salto de línea.
  - `interleave_proxies_by_account()` agrupa por usuario (`get_proxy_account`) e intercala round-robin (`A_0, B_0, A_1, B_1...`) con rotación inicial aleatoria por ejecución.
  - `verify_proxy_tunnel()` cachea por `300s` un handshake TCP/HTTP `CONNECT www.google.com:443` detectando bloqueos FortiGate 403, HTTP 402 (cuota) o HTTP 407 (auth).
  - **Persistencia opcional de ofertas crudas:** `STORE_RAW_TOP_OFFERS` (default `False`) controla si `price_snapshots.raw_top_offers` se guarda completo o vacío (`[]`).
  - **Seguridad en logs:** `redact_proxy_for_log()`, `redact_account_for_log()` y `sanitize_log_text()` enmascaran cualquier usuario, contraseña, IP o puerto antes de imprimir logs o mostrar errores en UI.

### `src/tfs_builder.py`
- **Constantes:** `BEST_TFU = "EgQIABABIgA"`, `CHEAPEST_TFU = "EgoIABAAGAAgAigB"`.
- **Expansión Metropolitana (`METRO_IATA_EXPANSION_MAP`):** Expande códigos de ciudad a aeropuertos físicos (ej. `TYO ➔ NRT, HND`, `LON ➔ LHR, LGW, STN, LTN, LCY`, `NYC ➔ JFK, EWR, LGA`, `PAR ➔ CDG, ORY`, `ROM`, `MIL`, `CHI`, `WAS`, `BUE`, `SAO`, `RIO`, `SEL`, `YTO`, `BJS`, `OSA`), limitado a `max_airports=7`.
- **Codificación Protobuf (`encode_tfs_protobuf`):**
  - Raíz: campo `1=28` (versión), campo `2=2` (vista de resultados), campo `3` repetido por tramo (`FlightSlice`), campo `8=1` repetido `adults` veces, campo `9` cabina (`1=economy..4=first`), campo `14` equipaje de mano, campo `16` bitmask de todos los resultados, campo `19` tipo de viaje (`1=round-trip, 2=one-way`).
  - `FlightSlice`: campo `2` fecha `YYYY-MM-DD`, campo `5` `max_stops`, campo `6` aerolíneas repetidas, campos `8..11` ventanas horarias, campos `13` (origen) y `14` (destino) repetidos como mensajes Airport (`field 1=1, field 2=IATA`).
- **Utilidades clave:**
  - `decode_tfs_parameter()`: decodifica `?tfs=` para extraer orígenes, destinos, fechas, `trip_type`, `max_stops` y `airlines`.
  - `normalize_google_flights_url()`: limpia markdown/corchetes y fija `curr`, `gl`, `hl`.
  - `normalize_flights_url()`: actualiza `tfu` (default `CHEAPEST_TFU`), `gl` opcional y asegura `curr` no vacío sin alterar `?tfs=` ni `hl`.
  - `parse_pasted_urls()` (Modo A), `generate_date_matrix()` (Modo B con muestreo uniforme a lo largo de la ventana `[start_date, end_date]`), `build_google_flights_url()` (con parámetro opcional `tfu`, p. ej. `CHEAPEST_TFU`) y `parse_bulk_date_lines()` (normalización, limpieza de copy-paste y validación estricta `dd/mm/aaaa - dd/mm/aaaa` / `dd/mm/aaaa` con ventana de 330 días y deduplicación).

### `src/ds1_parser.py`
- **Modelos:** `FlightOffer` (`price`, `airline`, `stops`, `duration`, `dep_arr`, `origin_airport`, `destination_airport`, `is_self_transfer`, `tab_source`) y `DualTabExtraction`.
- **Layer 1 (`ds:1` & RPC):**
  - `extract_ds1_json_from_html()`: encuentra `AF_initDataCallback({key: 'ds:1', data: [...]})` con conteo balanceado de corchetes respetando strings escapados.
  - `parse_ds1_data_array()`: lee `data[2][0]` (`best`) y `data[3][0]` (`cheapest`), con recorrido recursivo de respaldo (`depth <= 7`).
  - `parse_shopping_rpc_response()`: parsea líneas `wrb.fr` de respuestas streaming `batchexecute` / `GetShoppingResults`.
- **Layer 2 (DOM / ARIA):**
  - `parse_flight_card_text()` + `parse_price_number()` + `extract_route_iatas_from_card()`: exige duración y rango horario válidos, rechaza tarjetas promocionales/genéricas o años sueltos (`1900..2100`), extrae IATAs desde texto con guion (`NLU–NRT`), líneas sueltas de 3 letras o nombres de aeropuertos (`AIRPORT_NAME_FALLBACK_KEYWORDS`).
  - `detect_self_transfer()`: busca `SELF_TRANSFER_KEYWORDS` en español e inglés.
- **Escudo de Divisa:** `_extract_token_currency()` decodifica el token de reserva en `entry[1][1]` y `detect_foreign_currency_in_text()` detecta marcadores como `€`, `EUR`, `US$`, `USD`, `£`, `GBP`, `CAD`, `COP`, `MXN` para descartar ofertas cuya moneda no coincide con `expected_currency`.

### `src/scraper.py`
- **`PooledPatchrightSession`:**
  - Lanza `patchright` (`channel="chrome"`, `HEADLESS_MODE`, `no_viewport=True`, `locale="es-MX"`, `timezone_id="America/Mexico_City"`), con fallback a `headless=True`, a Chromium incluido y auto-instalación (`patchright install chromium`) si falta el ejecutable.
  - Inyecta `GOOGLE_CONSENT_COOKIES` (`SOCS`, `CONSENT`) al crear el contexto. En `reset_for_new_destination()` reinyecta `GOOGLE_CONSENT_COOKIES` **preservando las cookies de sesión de Google existentes** (**NO** llama `clear_cookies()`), evitando penalizaciones de cookie-jar frío. Asimismo, `_switch_to_direct_in_place(preserve_cookies=...)` conserva las cookies `.google.com` salvo que la causa del fallo esté en `HARD_BLOCK_REASONS`.
  - Aborta `image`, `media`, `font` y dominios de `BLOCKED_TELEMETRY_DOMAINS` vía `_handle_route()`.
- **Extracción Directa en Cheapest (`_scrape_slot_once`):**
  1. Navega directamente a `CHEAPEST_TFU` (`tfu=EgoIABAAGAAgAigB`) registrando listener para `GetShoppingResults` / `batchexecute`.
  2. Ejecuta `_wait_for_direct_cheapest_settled()` (poll cada `400 ms`, límite `35.0s`), vigilando exclusivamente los 3 loaders reales (`div.DU29of` en `.bU1Yvc`, `VfPpkd-JGcpL-P1ekSe` y `VfPpkd-qNpTzb-P1ekSe`):
     - **Cierre normal (`direct_cheapest_settled`):** requiere `activeLoaders == 0`, `elapsed >= 1.5s`, `cardsCount > 0` y 1 lectura confirmatoria `500 ms` después sin cambios de precio.
     - **Salida temprana por estabilidad (`PriceStabilityTracker` ➔ `direct_cheapest_stable_early`):** si algún loader visual persiste pero ya transcurrieron `>= 7.0s` (`min_elapsed_s=7.0`), existe `>= 1` oferta con `cheapest_price > 0` (`<= tab_hint_price` cuando hay hint válido) y se acumulan `3` muestras consecutivas idénticas de `(cheapest_price, tab_hint_price)` en una ventana `>= 4.0s` (muestreo cada `>= 1.5s` tras los `5.0s`), corta la espera sin agotar los `35.0s`. Si agota el timeout, registra telemetría `stab=<hits>/<reason>`.
     - **Corte rápido de cascarón vacío (`direct_cheapest_aborted_empty_shell`):** aborta a los `>= 20.0s` si `cardsCount == 0`, no hay precio en DOM ni `tab_hint`, se observaron `0` respuestas RPC (`GetShoppingResults`/`batchexecute`) y no aparecen avisos `noCheaper`/`noFlights`.
  3. Verifica coherencia de moneda en URL, footer, tarjetas y `ds:1` (`_detect_page_currency_mismatch`); si falla, reintenta una vez forzando `curr=`.
  4. Extrae tarjetas seccionadas (`_extract_sectioned_dom_cards`: `top` vs `other`), aplica red de seguridad `_sort_results_by_price()` si `prelim_min > tab_hint_price * 1.02`, filtra al corredor esperado (`_filter_offers_for_corridor`) y consolida (`consolidate_slot_offers()`).
- **Manejo de `HARD_BLOCK_REASONS` (`captcha_sorry`, `consent_wall`, `http_429`, `http_403`, `rpc_429`, `rpc_403`):**
  - Corta de inmediato en navegación inicial o durante la espera (`direct_cheapest_aborted_<reason>` cuando `cardsCount == 0`).
  - Recicla el `BrowserContext` in-place (`_recycle_context_in_place()`) sobre el mismo proceso Chrome reinyectando únicamente `GOOGLE_CONSENT_COOKIES`.
  - Si tras bajar a conexión `direct` el fallo también pertenece a `HARD_BLOCK_REASONS`, `scrape_date_slot()` **omite Tier 3** (`curl_cffi` / `primp` / `fast-flights`) para no insistir sobre una IP bloqueada por Google.
- **Cadena de Fallback (`scrape_date_slot`) y Multi-GL (`scrape_date_slot_multi_gl`):**
  - Si falla el proxy en el navegador, intenta refrescar WARP in-place y luego cambia a conexión directa (`_switch_to_direct_in_place`); si el navegador no obtiene precios (y no hubo hard block en `direct`), cae a **Layer 3A** (`scrape_via_curl_cffi_ssr`) y luego a **Layer 3B** (`scrape_via_fast_flights_fallback`: `primp` `chrome_145` -> `fast-flights`).
  - `scrape_date_slot_multi_gl()` recorre todo el `gl_pool` (respetando `should_stop` entre mercados), espera `1.0..1.8s` entre mercados, descarta outliers anómalos `< 0.30 * mediana_otros` (protección anti-fuga de divisa cross-market) y elige el ganador por menor `(effective_price, pool_index)`.
- **Resiliencia y Rotación WARP:**
  - Preservación de cookies `.google.com` tanto en `_try_refresh_warp_in_place` como en `try_recover_warp_from_direct` (salvo cuando la causa del fallo esté en `HARD_BLOCK_REASONS`).
  - Rotación efectiva de IP por prefijo `/32` (`_warp_ip_bucket()`) con hasta **3 ciclos de rotación WARP** por prefijo `/32` antes de rendirse o cambiar de canal.
  - Retención endurecida (`_max_warp_reconnects = 6`, `_warp_reconnect_cooldown_s = 25.0`) y fallback automático `sudo -n warp-cli` con registro de `returncode`/`stderr` (`[WARP_CLI]`).
  - Rebote reversible `direct -> WARP` vía `try_recover_warp_from_direct()` (`_max_warp_bounce_backs = 2` por shard), reseteando `_warp_reconnect_attempts` al recuperar y restaurando `proxy_url = None` con limpieza de procesos si falla el relanzamiento. `PooledPatchrightSession` acepta `warp_proxy_url`, permitiendo `[WARP_BOUNCE_BACK]` incluso en shards que arrancaron en frío en `direct`.

### `src/alerts.py`
- **Elegibilidad:** Ignora slots `FUTURE_RELEASE` (>330d) y slots con `is_self_transfer=True` si `filter_config["hide_self_transfer"]` está activo.
- **Disparadores (`evaluate_slot_alert_triggers`) sobre `effective_price = cheapest_tab_price or best_tab_price`:**
  1. `TARGET_BREACH` (**Meta**): si `target_price > 0` y `effective_price <= target_price`:
     - Primer cruce (`last_alerted_at is None` o `last_alerted_price is None` o `last_alerted_price > target_price`), **o**
     - Cruce desde arriba (`prev_effective_price > target_price`), **o**
     - Caída adicional `>= 3%` respecto a `last_alerted_price` (`effective_price <= last_alerted_price * 0.97`).
  2. `ALL_TIME_LOW` (**Bajo Histórico**): requiere `historical_min_price > 0` previo en BD y `effective_price < historical_min_price`, y además una caída `>= 2%` respecto a `reference_low = last_atl_alerted_price or historical_min_price` (`effective_price <= reference_low * 0.98`).
- **Formato y Envío:** `format_consolidated_destination_digest()` ordena los slots disparados por precio ascendente y genera un único HTML (`parse_mode="HTML"`) por destino con enlace `[Reservar]` normalizado a `gl=winning_gl` y `tfu=CHEAPEST_TFU`. `send_telegram_message()` incluye fallback automático a texto plano si la API de Telegram rechaza el HTML, y fallback stdlib `urllib.request` cuando `requests` no está instalado (ej. jobs ligeros con `requirements-lite.txt`).

### `src/runner.py`
- **`ProxyCircuitBreaker`:** Deshabilita toda una cuenta de proxy (`exhausted_accounts`) si ocurre error HTTP `402`/`407`/cuota/auth o `3` fallos consecutivos de túnel/timeout.
- **`[CIRCUIT_BREAKER]` por destino (`MAX_CONSECUTIVE_DEST_FAILURES = 3`), rebote `direct -> WARP` y `[WARM_RECOVERY]`:**
  - Cuando ya no quedan canales adicionales de escalamiento y un destino acumula `3` fallos consecutivos, dispara `[CIRCUIT_BREAKER]`: salta los slots restantes de ese destino (`circuit_skipped`, sin agregarlos a `ram_failed_slot_ids` para no sellar su `last_checked_at`). Si ocurre con sesión aún fría (`scraped_ok == 0` y `soft_budget_seconds > 0`), registra tanto los slots fallidos como los omitidos del destino en `cb_recovery_candidates`.
  - Tanto al dispararse `[CIRCUIT_BREAKER]` estando en `direct` como al acumular `3` fallos consecutivos de slots en `direct` (`consecutive_direct_slot_failures >= 3`), intenta `try_recover_warp_from_direct()` (hasta `2` rebotes por shard), reseteando los contadores de fallos consecutivos si recupera el túnel WARP.
  - Al finalizar el recorrido principal de Fase 2, si la sesión ya calentó (`scraped_ok > 0`, `not interrupted` y `stop_reason() is None`), ejecuta hasta dos pases `[WARM_RECOVERY]`: (1) reintenta hasta `3` slots fallidos individuales (`failed_for_recovery`) cuando quedan `>= 180s` de presupuesto, y (2) reintenta `cb_recovery_candidates` cuando `soft_budget_seconds > 0` y quedan `>= 240s` (si un slot originalmente `was_circuit_skipped` vuelve a fallar, permanece en `circuit_skipped` sin contaminar `ram_failed_slot_ids`). También intenta recuperación post-`[CIRCUIT_BREAKER]` tras `[WARP_BOUNCE_BACK]` exitoso.
- **Colector de diagnósticos (`_DiagnosticLogCollector`) y `run_diagnostics.md`:** Cuando se pasa `--diagnostics-out`, adjunta un handler al logger `flightpulse` que captura hasta `120` eventos y contabiliza tags críticos (`warp_cli`, `warp_fail_diag`, `warp_refresh`, `warp_bounce_back`, `circuit_breaker`, `warm_recovery`, `neon_retry`, `hard_block`, `empty_shell` —incluyendo tanto `empty_shell` como `empty_dom`—, `currency_mismatch`, `all_3_layers_failed`, `errors` y `warnings`). `scripts/consolidate_diagnostics.py` separa el reporte en `Eventos de control y red` y `Errores de extraccion y otros`, y `_format_failure_reason` prioriza los campos `reason/via/gl/http/rpc`.
- **Particionamiento atómico de rescate (`build_rescue_plan`):** Cuando recibe `slot_destination_map` (alimentado por `fetch_missing_slots_since`), agrupa los slots faltantes por `destination_id` y los reparte con bin-packing LPT (`max_rescue_shards`) para evitar dividir un mismo destino en 2 digests de Telegram.
- **Persistencia `raw_top_offers`:** En Fase 3 guarda `list(scrape_res.raw_top_offers)` solo si `STORE_RAW_TOP_OFFERS=true`; en caso contrario persiste `[]` para minimizar escritura y egress en Neon.
- **Señales cooperativas y presupuesto suave (`_signal_handler` + `soft_budget_seconds`):** En el hilo principal instala `_signal_handler` para `SIGTERM` y `SIGINT`, el cual activa el flag suave `shutdown_state["signal"]` (sin lanzar excepción asíncrona en medio de Playwright; `_GracefulShutdown` solo permanece como guarda defensiva de `except`). `stop_reason()` evalúa dicho flag junto a `soft_budget_seconds` (`2100s` por defecto en matriz principal, `1200s` en rescate, `0` desactiva) antes de cada destino, slot, mercado adicional en Multi-GL (`should_stop`) y pase `[WARM_RECOVERY]`, deteniendo limpiamente (`[GRACEFUL_STOP]`, `interrupted=True`), restaurando los handlers originales y ejecutando el flush parcial del buffer RAM en el bloque `finally` (Fase 3).
- **Flags CLI (`python -m src.runner`, verificados contra `parse_args()`):**
  - `--max-slots N` (máximo de `date_slots` vencidos a procesar en este shard; default `500`)
  - `--force-all` (ignora `check_interval_minutes` y fuerza escaneo de slots activos)
  - `--destination-id ID` (restringe la ejecución a un destino específico)
  - `--slot-id ID` (restringe la ejecución a un único `date_slot`)
  - `--shard-index K` (índice del shard base 0; default `0`)
  - `--total-shards M` (total de shards paralelos; default `1`; en CI recibe la salida dinámica de `plan-shards`)
  - `--dry-run` (scrapea sin escribir en Neon ni enviar Telegram)
  - `--init-db-only` (inicializa/migra esquema en PostgreSQL y sale)
  - `--plan-shards` (calcula el plan dinámico por peso desde los slots vencidos y sale sin scrapear)
  - `--target-weight W` (peso objetivo por shard en `--plan-shards`; default `110.0`)
  - `--max-shards M` (tope máximo de shards en `--plan-shards`; default `12`)
  - `--total-shards-override M` (fuerza cantidad manual de shards cuando es `> 0`; default `0` = automático por peso)
  - `--github-output PATH` (archivo de salida `clave=valor`; por defecto usa `GITHUB_OUTPUT` si está definido)
  - `--soft-budget-seconds SEC` (presupuesto suave en segundos antes de corte limpio y flush parcial; `0` desactiva; default `2100`, rescate en CI `1200`)
  - `--plan-manifest-out PATH` (escribe `plan_manifest.json` con `plan_started_at` y `planned_slot_ids`)
  - `--audit-missing` (audita qué `planned_slot_ids` activos carecen de snapshot desde `plan_started_at - 60s`)
  - `--plan-manifest PATH` (ruta al manifiesto de entrada para `--audit-missing`)
  - `--missing-out PATH` (escribe `missing_slots.json` con `plan_started_at` y la partición de rescate)
  - `--max-slots-per-rescue-shard N` (máximo objetivo de slots por shard de rescate; default `10`)
  - `--max-rescue-shards N` (tope máximo de shards paralelos de rescate; default `4`)
  - `--fail-if-missing` (sale con código `1` en `--audit-missing` si `missing_count > 0`)
  - `--slot-ids-file PATH` (archivo `missing_slots.json` para despachar rescate focalizado y sellar `batch_started_at_override = plan_started_at`)
  - `--rescue-shard-index K` (índice base 0 del shard dentro de `--slot-ids-file`; default `-1` = todos los `missing_slot_ids`)
  - `--diagnostics-out PATH` (escribe un JSON estructurado de diagnóstico del shard con conteos de tags y eventos capturados por `_DiagnosticLogCollector`)
  - `--work-package-file PATH` (carga el paquete de trabajo serializado para ejecución **Zero-DB Worker Shard** sin abrir conexión a PostgreSQL)
  - `--results-out PATH` (exporta resultados scrapeados en JSON para flush posterior centralizado en `audit-missing`/`verify-complete`)
  - `--results-dir DIR` (lee los artefactos `results-scan-*`/`results-rescue-*` descargados y ejecuta el flush atómico + alertas centralizadas cerrando Neon antes de Telegram)

### `app.py`
- **Acceso:** Protegido por `APP_PASSWORD` vía `hmac.compare_digest`.
- **Top Metrics Ribbon:** Corredores Activos (`X / 50`), Fechas Rastreadas (`X / 500` + en ventana / espera 330d), Mejor Tarifa Global Hoy y Tarifas Bajo Meta.
- **Tab 1 — Matriz de Precios (`@st.fragment`):** Selector de destino o vista global, banner de corredor y filtros, tabla comparativa con columna `POS` (`last_winning_gl`) y links dinámicos a Google Flights, gráfico de barras agrupadas Más Baratos vs. Mejores, gráficos históricos Plotly **solo-líneas** (`mode="lines"`, sin markers) con ventana `7/14/30/60/90` días, y cajón para pausar/activar/borrar destinos o slots.
- **Tab 2 — Destinos y Fechas (`@st.fragment`):**
  - Paso 1: Crear/editar/eliminar destino, `gl_pool` multiselect (`SUPPORTED_GL_MARKETS = MX, IT, DE, ES, US`), cabina, intervalo (`60, 180, 240, 360` min) y `FilterProfile` completo, con validación anti-duplicados.
  - Paso 2: Bandeja de fechas guardadas, casilla `Reemplazar fechas actuales`, y 4 modos: **Calendario** (staging tray + botones `+7 días` y `+4 semanas`), **Pegar fechas** (`parse_bulk_date_lines` bulk por salto de línea con formato estricto `dd/mm/aaaa - dd/mm/aaaa` para `round-trip` o `dd/mm/aaaa` para `one-way`), **Generador automático** (`generate_date_matrix`) y **Pegar URLs** (`parse_pasted_urls`).
- **Tab 3 — Escáner y Alertas (`@st.fragment`):**
  - Escáner en vivo (por destino, por `date_slot` o lote de cola vencida `1..25` slots) ejecutado en `ThreadPoolExecutor` con barra de progreso. Al finalizar, guarda el resumen en `st.session_state["tab3_last_scan_summary"]` (mostrando botón para limpiar el resultado) y dispara `st.rerun(scope="app")` para refrescar inmediatamente el Top Metrics Ribbon y la Tab 1.
  - Probador de tarjeta digest en Telegram (`send_test_digest_alert`).
  - Distribución de `extraction_source` (últimos 7 días), tabla de `alert_logs` (últimas 40) y herramienta de diagnóstico de red/proxies (`test_proxy_connection`).

### `scripts/` y `tests/`
- `scripts/benchmark_http_vs_browser.py`: Compara modo Browser vs HTTP `curl_cffi` `ds:1` en modo 100% solo lectura y sin consumir Webshare (`PROXY_LIST=""`), midiendo bytes transferidos vía CDP `Network.loadingFinished` y guardando resultados en `tmp/benchmark_ab.csv`.
- `scripts/consolidate_diagnostics.py`: Consolida los artefactos JSON por shard (`diag-scan-*` / `diag-rescue-*`), `plan_manifest.json` y los manifiestos de faltantes en un reporte único `run_diagnostics.md` y lo publica en `$GITHUB_STEP_SUMMARY`.
- `scripts/simulate_alert_triggers.py`: Audita cotas MIN/MAX/Meta por destino en Neon y ejecuta simulaciones de `TARGET_BREACH`, `ALL_TIME_LOW` y supresión `-0.5%` restaurando exactamente `date_slots`, `destinations`, `price_snapshots` y `alert_logs` en `finally`.
- `tests/test_dashboard_performance.py`: Suite de benchmarks/integración (`bench_1`–`bench_43`, incluyendo `bench_29` idempotente y `bench_9` desacoplado de `PROXY_LIST` local) que valida pooling DB, caché 30s, CRUD completo, `AppTest` de Streamlit, `ProxyCircuitBreaker`, triggers y HTML de alertas, redacción de proxies, consolidación de ofertas, espera directa de `CHEAPEST_TFU`, sharding dinámico y bin-packing ponderado, competencia Multi-GL, flujo de 3 fases `[NEON_SLEEP]`, retry Neon, escudo anti-divisa extranjera, parser bulk de fechas (`parse_bulk_date_lines`), diagnóstico WARP, bucket IPv6 y recuperación en caliente.
- `tests/test_resilience.py`: Suite unitaria de 35 tests (sin red ni BD) que cubre retención/cooldown de WARP, rebote reversible `direct -> WARP` (incluso desde arranque en frío `direct`), preservación de cookies `.google.com`, rotación por prefijo `/32`, recuperación post-`[CIRCUIT_BREAKER]`, `init_db()` fast-path (`schema_meta`), `DB_READ_CACHE_TTL_SECONDS`, arquitectura **Zero-DB Worker Shards** (`--work-package-file`, `--results-out`, `--results-dir`), fallback `urllib.request` en Telegram, margen de *clock skew* en `fetch_missing_slot_ids_since`/`fetch_missing_slots_since`, partición LPT de rescate por `destination_id`, propagación de `batch_started_at_override`, `STORE_RAW_TOP_OFFERS`, `requirements-lite.txt`, consolidación de diagnósticos (`Eventos de control y red` / `Errores de extraccion y otros`, `_format_failure_reason`) y contrato del workflow de 5 jobs.

---

## 6. Automatización en GitHub Actions (`.github/workflows/flight_tracker.yml`)

- **Disparador:** `workflow_dispatch` (pensado para ser invocado por un scheduler externo como `cron-job.org` cada hora), con inputs `max_slots` (`'500'`), `force_all` (`false`) y `total_shards_override` (`'0'` = automático por peso).
- **Concurrencia:** `group: flight-tracker-scanner`, `cancel-in-progress: false`.
- **Arquitectura actual de 5 jobs:**

```text
plan-shards ──► scan-flight-matrix (matrix dinámica, continue-on-error: true)
                        │
                        ▼
                  audit-missing (compara contra price_snapshots desde plan_started_at - 60s)
                  ├── missing_count == 0 ──► omite rescate y cierra en verde
                  └── missing_count > 0  ──► rescue-missing (máx. 4 shards × ~10 slots, continue-on-error: true)
                                                    │
                                                    ▼
                                              verify-complete (--fail-if-missing, gate final)
```

  1. **`plan-shards`:** Calcula el plan dinámico por peso (`--target-weight 110 --max-shards 12`), genera/sube `plan_manifest.json` (`plan_started_at` + `planned_slot_ids`) y los paquetes de trabajo por shard (`--work-package-file`).
  2. **`scan-flight-matrix` (Zero-DB Worker Shards):** Ejecuta los shards en paralelo (`timeout-minutes: 45`, `continue-on-error: true`, presupuesto suave `2100s`) **sin `DATABASE_URL` ni credenciales de Telegram**, usando `xvfb-run` y Cloudflare WARP (`socks5://127.0.0.1:40000`, fallback automático a conexión directa). Sube los artefactos `results-scan-*` con `if: always()`.
  3. **`audit-missing`:** Descarga los artefactos `results-scan-*`, ejecuta el **flush atómico + alertas centralizadas** (`--results-dir`, cerrando Neon antes de enviar Telegram con fallback `urllib.request`) y audita contra `price_snapshots` qué `planned_slot_ids` activos no tienen snapshot desde `plan_started_at` (con margen defensivo `-60s` por *clock skew*); si `missing_count == 0`, omite los dos jobs siguientes y cierra en verde.
  4. **`rescue-missing` (condicional, `continue-on-error: true`, Zero-DB Worker Shards):** Particiona faltantes en bloques de hasta `10` slots (máx. `4` shards paralelos, `--force-all`, presupuesto `1200s`) **sin `DATABASE_URL` ni Telegram**, sella `date_slots.last_checked_at` con el `plan_started_at` original (`batch_started_at_override`) para evitar inanición en la corrida `H+1` y sube los artefactos `results-rescue-*` con `if: always()`.
  5. **`verify-complete` (condicional, gate final):** Descarga `results-rescue-*`, ejecuta el flush atómico + alertas centralizadas (`--results-dir`, cerrando Neon antes de Telegram) y re-audita con `--fail-if-missing`; cierra en verde si se logró 100% de cobertura o falla en rojo solo si queda algún slot sin precio.

- **Entorno de ejecución por shard (`scan-flight-matrix` y `rescue-missing`):**
  - Cachea binarios de navegador en `~/.cache/ms-playwright`.
  - Instala `xvfb`, `libgbm1`, `libasound2t64` solo si faltan (`--no-upgrade --no-install-recommends`) y omite reinstalar Chrome si `google-chrome` ya existe en el runner (fallback a `patchright install chrome || patchright install chromium`).
  - Instala e inicia `cloudflare-warp` con `--no-install-recommends` y `timeout-minutes: 2` en modo proxy local en el puerto `40000` (`continue-on-error: true`, con fallback automático a conexión directa si WARP falla o expira).
  - Ejecuta `xvfb-run --auto-servernum --server-args="-screen 0 1920x1080x24" python -m src.runner ...` con `HEADLESS_MODE='false'` y `SOCKS5_PROXY='socks5://127.0.0.1:40000'`.
  - **Jobs ligeros con `requirements-lite.txt`:** `plan-shards`, `audit-missing` y `verify-complete` instalan únicamente `requirements-lite.txt` (`psycopg[binary]` + `python-dotenv`) con caché de pip dedicada (`cache-dependency-path: requirements-lite.txt`).
  - **Diagnósticos consolidados por corrida:** `scan-flight-matrix` y `rescue-missing` ejecutan el runner con `--diagnostics-out` y suben artefactos temporales `diag-scan-*` / `diag-rescue-*` (`retention-days: 1`). Al cerrar la corrida (`audit-missing` cuando `missing_count == 0`, o `verify-complete` en el resto de casos), `scripts/consolidate_diagnostics.py` consolida todo en el artefacto único `run-diagnostics` (`run_diagnostics.md`, `retention-days: 7`) y publica el resumen en `$GITHUB_STEP_SUMMARY`.
  - **Canales de red en CI:** `PROXY_LIST` fue retirado del workflow de GitHub Actions; los runners en producción operan únicamente con `[WARP (Tier 1), Direct (Tier 2)]`.
- **Secrets requeridos en GitHub (`Settings → Secrets and variables → Actions`):**
  - `DATABASE_URL`
  - `TELEGRAM_BOT_TOKEN`
  - `TELEGRAM_CHAT_ID`

---

## 7. Variables de Entorno y Configuración

| Variable | Requerida | Default en `src/config.py` | Descripción |
| --- | --- | --- | --- |
| `DATABASE_URL` | Sí | `""` | Cadena de conexión PostgreSQL de Neon (`sslmode=require`). |
| `TELEGRAM_BOT_TOKEN` | Para alertas | `""` | Token del bot obtenido con `@BotFather`. |
| `TELEGRAM_CHAT_ID` | Para alertas | `""` | ID numérico de chat/usuario/grupo receptor. |
| `APP_PASSWORD` | Para UI | `"flightpulse-matrix-2026"` | Contraseña de acceso a `app.py`. |
| `MAX_DESTINATIONS` | No | `50` | Límite máximo de destinos activos simultáneos. |
| `MAX_SLOTS_PER_DESTINATION` | No | `10` | Límite máximo de `date_slots` activos por destino. |
| `MAX_SLOTS_PER_RUN` | No | `500` | Máximo de slots procesados por ejecución/shard. |
| `DEFAULT_CHECK_INTERVAL_MINUTES` | No | `60` | Intervalo por defecto de re-escaneo por destino. |
| `DUE_GRACE_MINUTES` | No | `5` | Ventana de gracia para evitar perder turnos por jitter del cron. |
| `GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS` | No | `329` | Horizonte máximo de publicación de Google Flights (parametrizado dinámicamente en `src/db.py`). |
| `DB_READ_CACHE_TTL_SECONDS` | No | `180.0` | TTL en segundos del caché de lectura en memoria de `src/db.py`. |
| `DEFAULT_CURRENCY` | No | `"MXN"` | Moneda por defecto para URLs y validación estricta. |
| `DEFAULT_GL` | No | `"MX"` | País/POS por defecto cuando no hay pool explícito. |
| `DEFAULT_HL` | No | `"es"` | Idioma por defecto para Google Flights. |
| `SOCKS5_PROXY` | No | `""` (`.env.example`: `socks5://127.0.0.1:40000`) | Proxy Nivel 1 (Cloudflare WARP local). |
| `PROXY_LIST` | No | `""` | Lista opcional de proxies Nivel 3 (`http://user:pass@ip:port` o `ip:port:user:pass`) soportada en código para entornos locales/custom; retirada del workflow de GitHub Actions (donde los runners operan con `[WARP (Tier 1), Direct (Tier 2)]`). |
| `HEADLESS_MODE` | No | `"true"` (`.env.example` / CI: `false`) | Modo headless del navegador (`false` bajo `xvfb-run` para máximo stealth). |
| `STORE_RAW_TOP_OFFERS` | No | `"false"` | Opt-in para persistir `raw_top_offers` en `price_snapshots` (`[]` por defecto). |
| `NAVIGATION_TIMEOUT_MS` | No | `35000` | Timeout de carga de página en milisegundos. |
| `CHEAPEST_TAB_WAIT_MS` | No | `1500` | Constante de espera auxiliar para la pestaña Cheapest. |
| `LOG_LEVEL` | No | `"INFO"` | Nivel de logging de Python (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |

---

## 8. Instalación, Uso Local y Verificación

```bash
# 1. Crear entorno virtual e instalar dependencias
python -m venv .venv
source .venv/bin/activate        # En Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
patchright install chrome

# 2. Configurar variables de entorno
cp .env.example .env
# Editar .env con DATABASE_URL, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID y APP_PASSWORD

# 3. Inicializar/migrar esquema en Neon PostgreSQL
python -m src.runner --init-db-only

# 4. Previsualizar el plan dinámico de shards por peso (sin scrapear)
python -m src.runner --plan-shards --target-weight 110 --max-shards 12 --plan-manifest-out tmp/plan_manifest.json

# 5. Ejecutar el runner en modo prueba local (sin escribir BD ni enviar Telegram)
python -m src.runner --max-slots 5 --dry-run

# 6. Ejecutar un shard real con presupuesto suave (p. ej. shard 0 de N calculados por --plan-shards)
python -m src.runner --shard-index 0 --total-shards 4 --max-slots 500 --soft-budget-seconds 2100

# 7. Lanzar el Control Center de Streamlit
streamlit run app.py

# 8. Ejecutar tests unitarios aislados (pytest.ini excluye skills/, tmp/, scratch/)
# Cubre tests/test_resilience.py (35 tests)
python -m pytest -q

# 9. Ejecutar la suite completa de benchmarks/integración (bench_1–bench_43, inc. bench_29 idempotente)
# Nota: bench_1..bench_11 requieren DATABASE_URL configurado (Neon accesible)
python tests/test_dashboard_performance.py

# 10. Scripts de diagnóstico (opcional)
python scripts/benchmark_http_vs_browser.py
python scripts/simulate_alert_triggers.py
```

---

## 9. Invariantes y Reglas Críticas para Modificaciones

Cualquier cambio futuro al repositorio debe preservar estas invariantes:

1. **Arquitectura 3-Fases `[NEON_SLEEP]`:** En `src/runner.py`, la Fase 2 nunca debe abrir conexiones ni ejecutar queries a PostgreSQL. Toda lectura va antes de `close_db_connection()` en Fase 1 y toda escritura/alerta va en el `finally` de Fase 3.
2. **Privacidad y Redacción de Proxies:** Toda excepción o mensaje de log que involucre canales de red debe pasar por `redact_proxy_for_log()`, `redact_account_for_log()` o `sanitize_log_text()`. Nunca imprimir `PROXY_LIST` ni URLs `user:pass@ip:port` en stdout/stderr (los logs de GitHub Actions pueden ser públicos).
3. **Escudo de Moneda y Corredor:** Nunca aceptar ofertas cuya moneda en `aria-label`, nodo de precio o token `ds:1` difiera de `expected_currency`, ni ofertas con aeropuertos fuera de los IATAs del corredor `N:M` codificados en `?tfs=`.
4. **Ventana de 330 Días:** Los slots `FUTURE_RELEASE` (`> 330` días) no deben incluirse en la consulta activa de colas por shard (`fetch_shard_due_work_package`) ni en alertas de Telegram (`evaluate_slot_alert_triggers`, `format_consolidated_destination_digest`).
5. **URLs de Reserva Dinámicas:** Todo enlace a Google Flights generado para UI o Telegram debe construirse con `normalize_flights_url(..., tfu=CHEAPEST_TFU, gl=winning_gl)` para abrir exactamente la vista y mercado donde ganó la tarifa.
6. **Gráficos Históricos en `app.py`:** Mantener los gráficos de evolución histórica en modo solo-línea (`mode="lines"`, sin `markers=True` ni `mode="lines+markers"`), validado explícitamente por `tests/test_dashboard_performance.py` (`bench_30`).
7. **Límites de Capacidad y Caché DB:** Toda nueva mutación SQL en `src/db.py` debe llamar a `clear_db_cache()` tras `commit()`, respetar los límites `MAX_DESTINATIONS` (`50`) y `MAX_SLOTS_PER_DESTINATION` (`10`), y usar `_execute_with_neon_retry` en rutas críticas del runner.
8. **Preservación de Cookies entre Destinos:** `PooledPatchrightSession.reset_for_new_destination()` debe reinyectar `GOOGLE_CONSENT_COOKIES` **sin** llamar `clear_cookies()`, preservando las cookies de sesión de Google para evitar penalizaciones de cookie-jar frío (solo se descartan cookies o se recicla el contexto ante `HARD_BLOCK_REASONS`, validado por `bench_41` y `bench_42`).
9. **Anti-Inanición Horaria en Rescate (`batch_started_at_override`):** Cuando `rescue-missing` despacha slots desde `--slot-ids-file`, debe sellar `date_slots.last_checked_at` con `batch_started_at_override = plan_started_at` (evitando desplazar el vencimiento de la corrida `H+1`), conservando el `scraped_at` real en `price_snapshots`.
10. **Idempotencia de `price_snapshots`:** Mantener el índice único `idx_price_snapshots_slot_scraped_unique (date_slot_id, scraped_at)` y el `INSERT ... ON CONFLICT (date_slot_id, scraped_at) DO NOTHING` con conteo exacto (`RETURNING id` + `cur.nextset()`) en `flush_shard_results_batch()` para absorber reintentos de `_execute_with_neon_retry` sin duplicar snapshots (`bench_29`).
11. **Contratos de Tests y Ejecución de `pytest`:** Mantener la guarda `soft_budget_seconds > 0` tanto al registrar como al ejecutar la recuperación post-`[CIRCUIT_BREAKER]` (`cb_recovery_candidates`, contrato requerido por `bench_38` y `bench_43`), y ejecutar siempre `python -m pytest -q` (que aísla `skills/`, `tmp/` y `scratch/` mediante `pytest.ini`).
