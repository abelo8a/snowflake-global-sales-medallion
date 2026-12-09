# 🌍 Snowflake Global Sales Data Pipeline (Medallion Architecture)

🌐 **Language / Idioma:** [English](#-english) | [Español](#-español)

---

## 🇺🇸 English

An end-to-end Data Engineering project built in **Snowflake** simulating a multi-regional global sales platform (`USA`, `Japan`, `Mexico`, `Spain`). It covers incremental multi-day CSV ingestion, automated data quality remediation, financial KPI modeling (Gross, Net, and Canceled Sales), CDC automation via **Streams & Tasks**, declarative **Dynamic Tables**, **Row-Level Security (RLS)**, and customer ranking analytics using **Snowpark (Python)**.

### 🏗️ Project Architecture

```mermaid
flowchart LR
    subgraph Sources["📂 Source Files (Internal Stage)"]
        D1["SalesSampleTest_Day1.csv"]
        D2["SalesSampleTest_Day2.csv"]
    end

    subgraph Bronze["🥉 BRONZE Layer (Raw)"]
        RV["RAW_VENTAS_GLOBAL"]
        STR["Stream: STR_RAW_VENTAS_GLOBAL (CDC)"]
    end

    subgraph Silver["🥈 SILVER Layer (Clean & Enriched)"]
        VL["VENTAS_GLOBAL_LIMPIAS"]
        DT_S["Dynamic Table: DT_VENTAS_GLOBAL_LIMPIAS"]
    end

    subgraph Gold["🥇 GOLD Layer (Analytics & Governance)"]
        VW1["Secure View (RLS): VW_KPIS_FINANCIEROS_PAIS"]
        VW2["View: VW_DESEMPENO_CATEGORIAS"]
        DT_G["Dynamic Table: DT_RESUMEN_REGION_CATEGORIA"]
        PY["Snowpark Table: ANALISIS_CLIENTES_GLOBAL_PY"]
    end

    D1 & D2 -->|COPY INTO| RV
    RV --> STR
    STR -->|Task + MERGE| VL
    RV -.->|Declarative| DT_S
    VL -->|Regional RLS| VW1
    VL --> VW2
    DT_S -.->|Downstream| DT_G
    VL -->|Snowpark Window Functions| PY
```

### 🛠️ Tech Stack & Key Features

* **Cloud Data Warehouse:** Snowflake (SQL & Snowpark Python)
* **Architecture:** Medallion (`BRONZE`, `SILVER`, `GOLD`)
* **Multi-Day Ingestion:** Internal Stages, Custom File Formats (`FIELD_OPTIONALLY_ENCLOSED_BY`), `COPY INTO`, and audit metadata (`METADATA$FILENAME`)
* **Data Quality & Enrichment:** Automated remediation of corrupted country values (`'pais'` -> `'Japan'`), multi-format date parsing (`TRY_TO_DATE`), and business lifecycle classification (`estado_orden`)
* **Incremental CDC Pipelines:** `STREAMS`, `MERGE`, conditional `TASKS` (`SYSTEM$STREAM_HAS_DATA`), and declarative `DYNAMIC TABLES`
* **Resilience & DevOps:** Instant QA environments via `ZERO-COPY CLONING` and disaster recovery with `TIME TRAVEL` (`BEFORE STATEMENT`)
* **Governance & Security:** Role-Based Access Control (**RBAC**) and **Row-Level Security (RLS)** via `SECURE VIEWS` (`ROL_GERENTE_MEXICO` restricted to `Región-Mx`)
* **Cost Optimization (FinOps):** `XSMALL` Virtual Warehouses with `AUTO_SUSPEND = 60` and proactive task suspension

### 📂 Repository Structure

```text
snowflake-global-sales-medallion/
├── README.md
├── data/
│   ├── SalesSampleTest_Day1.csv                 # Initial batch of global sales orders
│   └── SalesSampleTest_Day2.csv                 # Incremental batch for CDC testing (1,000 total rows)
├── sql/
│   ├── 01_setup_infraestructura_medallion.sql   # FinOps Warehouse, DB_GLOBAL_SALES & Medallion schemas
│   ├── 02_bronze_stage_ingesta_copy_into.sql    # Internal Stage, File Format & raw CSV ingestion
│   ├── 03_silver_limpieza_y_calidad.sql         # Data profiling fixes, deduplication & order status enrichment
│   ├── 04_cdc_streams_tasks_gold.sql            # Incremental CDC pipeline (Streams/Tasks) & Financial KPIs
│   ├── 05_cloning_y_time_travel_recovery.sql    # Instant QA cloning & Time Travel recovery simulation
│   ├── 06_gobernanza_row_level_security.sql     # Regional Row-Level Security (RLS) via Secure Views
│   └── 07a_dynamic_tables_pipeline.sql          # Declarative ETL pipeline with chained Dynamic Tables
└── snowpark/
    └── 07b_snowpark_python.py                   # Customer tiering & per-country ranking via Window Functions
```

### 💡 Key Engineering & Business Decisions

1. **Data Profiling & Quality Remediation:** During initial profiling in Snowsight, corrupted country entries (`'pais'` associated with `Nagano`) were detected and deterministically remediated in `SILVER` (`'Japan'`).
2. **Accurate Financial KPI Separation:** Orders flagged with both `es_venta = TRUE` and `cancelada = TRUE` represent post-purchase cancellations. In `GOLD`, metrics are explicitly separated into **Gross Sales**, **Net Sales** (`es_venta = TRUE AND cancelada = FALSE`), and **Canceled Amount** to prevent revenue overstatement.
3. **Regional Row-Level Security (Standard Edition):** Implemented a `SECURE VIEW` filtering dynamically on `CURRENT_ROLE()` with `USE SECONDARY ROLES NONE`, ensuring regional managers (`ROL_GERENTE_MEXICO`) only access rows belonging to `Región-Mx`.
4. **Snowpark Window Functions:** Leveraged `Window.partition_by("PAIS").order_by(col("INGRESOS_NETOS").desc())` with `dense_rank()` in Python to compute independent customer rankings within each country directly inside Snowflake's compute engine.

### 🚀 How to Reproduce

1. Run the SQL scripts in `sql/` sequentially (`01` through `07a`) inside a Snowsight **SQL Worksheet** or **Workspace**.
2. In step `02`, upload `SalesSampleTest_Day1.csv` to `DB_GLOBAL_SALES.BRONZE.STG_SALES_FILES` and ingest it.
3. In step `04`, once the `STREAM` and `TASK` are active, upload and ingest `SalesSampleTest_Day2.csv` to observe incremental CDC processing.
4. Run `snowpark/07b_snowpark_python.py` in a Snowflake Python environment connected to `WH_PRACTICA_ETL`.
5. *(Important)* Run the `SUSPEND` statements at the end of scripts `04` and `07a` after testing to save compute credits.

---

## 🇲🇽 Español

Proyecto práctico de Ingeniería de Datos construido en **Snowflake** que simula una plataforma global de ventas multi-región (`USA`, `Japan`, `Mexico`, `Spain`). Abarca ingesta incremental de archivos CSV en múltiples días, remediación automatizada de calidad de datos, modelado de KPIs financieros (Ventas Brutas, Netas y Canceladas), automatización CDC mediante **Streams & Tasks**, **Dynamic Tables** declarativas, **Row-Level Security (RLS)** y analítica de ranking de clientes con **Snowpark (Python)**.

### 🏗️ Arquitectura del Proyecto

*(Ver diagrama interactivo arriba en la sección [Project Architecture](#%EF%B8%8F-project-architecture))*

### 🛠️ Stack Tecnológico y Características Aplicadas

* **Cloud Data Warehouse:** Snowflake (SQL & Snowpark Python)
* **Arquitectura:** Medallion (`BRONZE`, `SILVER`, `GOLD`)
* **Ingesta Multi-Día:** Internal Stages, File Formats personalizados (`FIELD_OPTIONALLY_ENCLOSED_BY`), `COPY INTO` y metadatos de auditoría (`METADATA$FILENAME`)
* **Calidad de Datos y Enriquecimiento:** Remediación automática de valores corruptos en país (`'pais'` -> `'Japan'`), parseo multi-formato de fechas (`TRY_TO_DATE`) y clasificación del ciclo de vida de la orden (`estado_orden`)
* **Pipelines Incrementales (CDC):** `STREAMS`, `MERGE`, `TASKS` condicionales (`SYSTEM$STREAM_HAS_DATA`) y `DYNAMIC TABLES` declarativas
* **Resiliencia y DevOps:** Ambientes QA instantáneos mediante `ZERO-COPY CLONING` y recuperación ante desastres con `TIME TRAVEL` (`BEFORE STATEMENT`)
* **Gobernanza y Seguridad:** Control de acceso basado en roles (**RBAC**) y **Row-Level Security (RLS)** mediante `SECURE VIEWS` (`ROL_GERENTE_MEXICO` restringido a `Región-Mx`)
* **Optimización de Costos (FinOps):** Virtual Warehouses `XSMALL` con `AUTO_SUSPEND = 60` y suspensión preventiva de tareas

### 💡 Decisiones Técnicas y de Negocio Destacadas

1. **Perfilado y Remediación de Calidad:** Durante el perfilado inicial en Snowsight se detectaron registros con el país corrupto (`'pais'` asociado a la ciudad `Nagano`), los cuales fueron saneados de forma determinística en `SILVER` (`'Japan'`).
2. **Separación Financiera de KPIs:** Las órdenes marcadas simultáneamente con `es_venta = TRUE` y `cancelada = TRUE` representan compras anuladas posteriormente. En `GOLD` se separan explícitamente **Ventas Brutas**, **Ventas Netas** (`es_venta = TRUE AND cancelada = FALSE`) y **Monto Cancelado** para evitar inflar los ingresos.
3. **Seguridad a Nivel de Fila por Región (Edición Standard):** Implementación de una `SECURE VIEW` con filtrado dinámico por `CURRENT_ROLE()` y aislamiento (`USE SECONDARY ROLES NONE`), garantizando que cada gerente regional (`ROL_GERENTE_MEXICO`) visualice únicamente los registros de `Región-Mx`.
4. **Window Functions en Snowpark:** Uso de `Window.partition_by("PAIS").order_by(col("INGRESOS_NETOS").desc())` junto con `dense_rank()` en Python para calcular el ranking independiente de clientes dentro de cada país directamente en el motor de cómputo de Snowflake.

### 🚀 Cómo Reproducir este Proyecto

1. Ejecuta los scripts de la carpeta `sql/` en orden numérico (`01` al `07a`) dentro de un **SQL Worksheet** o **Workspace** en Snowsight.
2. En el paso `02`, sube `SalesSampleTest_Day1.csv` al Internal Stage `DB_GLOBAL_SALES.BRONZE.STG_SALES_FILES` e ingéstalo.
3. En el paso `04`, con el `STREAM` y la `TASK` activos, sube e ingesta `SalesSampleTest_Day2.csv` para comprobar el procesamiento incremental CDC.
4. Ejecuta `snowpark/07b_snowpark_python.py` dentro de un entorno Python en Snowflake conectado a `WH_PRACTICA_ETL`.
5. *(Importante)* Al finalizar, ejecuta los comandos `SUSPEND` al final de los scripts `04` y `07a` para evitar consumo innecesario de créditos.
