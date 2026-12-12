# 🌍 Snowflake Global Sales Data Pipeline (Medallion Architecture)

🌐 **Language / Idioma:** [English](#-english) | [Español](#-español)

---

## 🇺🇸 English

An end-to-end Data Engineering project built in **Snowflake** simulating a multi-regional global sales platform (`USA`, `Japan`, `Mexico`, `Spain`). It covers incremental multi-day CSV ingestion, automated data quality remediation, financial KPI modeling, CDC automation via **Streams & Tags**, declarative **Dynamic Tables**, **Row-Level Security (RLS)**, performance tuning (**Query Profile & Clustering Keys**), and customer analytics using **Snowpark (Python)**.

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

    subgraph Perf["⚡ Performance & FinOps Lab"]
        OPT["2M Rows Benchmark:\nQuery Profile, Result Cache & Clustering Keys"]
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
* **Performance Tuning & FinOps:** Query Profile diagnostics, 24h **Query Result Cache**, **Micro-partition** depth analysis (`SYSTEM$CLUSTERING_INFORMATION`), **Clustering Keys**, and `XSMALL` Virtual Warehouses with `AUTO_SUSPEND = 60`
* **Event-Driven Stage Ingestion:** Automated file detection via Stage Directory Tables (`ENABLE = TRUE`), `STREAM ON STAGE`, and chained DAG `TASKS` (`AFTER`).
* **Cross-Platform Lakehouse Integration:** PySpark ETL pipeline running on Databricks Serverless connected to Snowflake via `snowflake-connector-python` batch execution.
* **Slowly Changing Dimensions (SCD Type 2):** Native historical tracking in SQL using `STREAMS` (`METADATA$ISUPDATE`) and a single-pass `MERGE` with surrogate keys (`AUTOINCREMENT`) and validity timestamps (`fecha_inicio`, `fecha_fin`, `es_vigente`).
* **Proactive FinOps Governance:** Implemented `RESOURCE MONITORS` (`RM_PRACTICA_ETL_MENSUAL`) attached to `WH_PRACTICA_ETL` with tiered credit thresholds (`75% NOTIFY`, `90% SUSPEND`, `100% SUSPEND_IMMEDIATE`) to prevent budget overruns.
* **Zero-Copy Secure Data Sharing:** Configured an outbound `SHARE` (`SHARE_KPIS_VENTAS_GLOBALES`) exposing aggregated `GOLD` metrics via a `SECURE VIEW` (`VW_SECURE_PARTNER_KPIS`) to external partners without duplicating storage.
* **Cloud Auto-Ingestion (Snowpipe & ADLS Gen2):** Architecture blueprint using `STORAGE INTEGRATION`, Azure Event Grid `NOTIFICATION INTEGRATION`, and `AUTO_INGEST` pipes.
* **Materialized Views:** Pre-computed `GOLD` layer aggregations with automatic background refresh and serverless credit auditing (`MATERIALIZED_VIEW_REFRESH_HISTORY`).


### 📂 Repository Structure

```text
snowflake-global-sales-medallion/
├── README.md
├── data/
│   ├── SalesSampleTest_Day1.csv                      # Initial batch of global sales orders
│   └── SalesSampleTest_Day2.csv                      # Incremental batch for CDC testing (1,000 total rows)
├── sql/
│   ├── 01_setup_infraestructura_medallion.sql        # FinOps Warehouse, DB_GLOBAL_SALES & Medallion schemas
│   ├── 02_bronze_stage_ingesta_copy_into.sql         # Internal Stage, File Format & raw CSV ingestion
│   ├── 03_silver_limpieza_y_calidad.sql              # Data profiling fixes, deduplication & order status enrichment
│   ├── 04_cdc_streams_tasks_gold.sql                 # Incremental CDC pipeline (Streams/Tasks) & Financial KPIs
│   ├── 05_cloning_y_time_travel_recovery.sql         # Instant QA cloning & Time Travel recovery simulation
│   ├── 06_gobernanza_row_level_security.sql          # Regional Row-Level Security (RLS) via Secure Views
│   ├── 07a_dynamic_tables_pipeline.sql               # Declarative ETL pipeline with chained Dynamic Tables
│   ├── 08_optimizacion_query_profile_clustering.sql  # 2M-row benchmark: Query Profile, Result Cache & Clustering
│   ├── 09_auto_ingesta_stream_on_stage.sql  		  # Even-driven ingestion via Stream on Stage & chained tasks
│   ├── 11_scd_tipo2_streams_merge.sql                # Native Slowly Changing Dimension (SCD Type 2) via Streams & MERGE
│   ├── 12_finops_resource_monitors.sql               # Proactive FinOps budget control via Resource Monitors & triggers
│   ├── 13_secure_data_sharing.sql                    # Zero-copy external data sharing via Outbound Share & Secure View
│   ├── 14_snowpipe_azure_adls_gen2.sql               # Serverless auto-ingest blueprint from Azure ADLS Gen2 & Event Grid
│   └── 15_materialized_views_gold.sql                # Pre-computed single-table aggregations via Materialized Views
└── databricks/
    └── 10_databricks_to_snowflake_etl.py             # Cross-platform PySpark ETL from Databricks to Snowflake
└── snowpark/
    └── 07b_snowpark_python.py                        # Customer tiering & per-country ranking via Window Functions
├── 📂 images/
│   ├── powerbi_executive_overview.png
│   └── powerbi_customer_operations.png
└── 📂 power-bi/                        # Business Intelligence & Analytics Layer / Capa de BI
    ├── README.md                      # Dashboard documentation & visuals / Documentación del reporte
    ├── dax_measures.md                # Complete DAX formulas catalog / Catálogo de medidas DAX
    └── global_sales_report.pbix       # Power BI Desktop report file / Archivo del reporte
```

### 💡 Key Engineering & Business Decisions

1. **Data Profiling & Quality Remediation:** Deterministic cleaning of corrupted country entries (`'pais'` -> `'Japan'`) in `SILVER`.
2. **Accurate Financial KPI Separation:** Explicit separation into **Gross Sales**, **Net Sales**, and **Canceled Amount** in `GOLD` to prevent revenue overstatement.
3. **Regional Row-Level Security (Standard Edition):** Dynamic filtering via `SECURE VIEW` and `CURRENT_ROLE()` for regional access isolation.
4. **Snowpark Window Functions:** In-engine window calculations (`dense_rank()`) for multi-country customer tiering.
5. **Data-Driven Clustering Strategy:** Benchmarked 2M synthetic rows to validate micro-partition pruning via `CLUSTER BY (fecha_orden, pais)` in the **Query Profile**.

---

## 📊 Business Intelligence Layer (Power BI) / Capa de Business Intelligence

Interactive 2-page executive and operational dashboard connected directly to Snowflake's curated Silver layer (`DB_GLOBAL_SALES.SILVER.VENTAS_GLOBAL_LIMPIAS`).

Dashboard ejecutivo y operativo interactivo de 2 páginas conectado directamente a la capa curada Silver de Snowflake (`DB_GLOBAL_SALES.SILVER.VENTAS_GLOBAL_LIMPIAS`).

👉 **[View full documentation, Star Schema & DAX formulas in `/power-bi/README.md` / Ver documentación completa, modelo estrella y fórmulas DAX](power-bi/README.md)**


### 🚀 How to Reproduce

1. Run the SQL scripts in `sql/` sequentially (`01` through `08`) inside Snowsight.
2. In step `02`, upload and ingest `SalesSampleTest_Day1.csv` into `DB_GLOBAL_SALES.BRONZE.STG_SALES_FILES`.
3. In step `04`, activate `STREAM` and `TASK`, then ingest `SalesSampleTest_Day2.csv` for incremental CDC.
4. Run `snowpark/07b_snowpark_python.py` connected to `WH_PRACTICA_ETL`.
5. *(Important)* Execute `SUSPEND` statements at the end of scripts `04`, `07a`, and drop optimization lab objects to save compute credits.

---

## 🇲🇽 Español

Proyecto práctico de Ingeniería de Datos construido en **Snowflake** que simula una plataforma global de ventas multi-región (`USA`, `Japan`, `Mexico`, `Spain`). Cubre ingesta multi-día, calidad de datos, modelado financiero, automatización CDC mediante **Streams & Tasks**, **Dynamic Tables**, **Row-Level Security (RLS)**, optimización de rendimiento (**Query Profile & Clustering Keys**) y analítica con **Snowpark (Python)**.

### 🏗️ Arquitectura del Proyecto

*(Ver diagrama interactivo arriba en la sección [Project Architecture](#%EF%B8%8F-project-architecture))*

### 🛠️ Stack Tecnológico y Características Aplicadas

* **Cloud Data Warehouse:** Snowflake (SQL & Snowpark Python)
* **Arquitectura:** Medallion (`BRONZE`, `SILVER`, `GOLD`)
* **Ingesta Multi-Día:** Internal Stages, Formatos personalizados, `COPY INTO` y metadatos (`METADATA$FILENAME`)
* **Calidad de Datos y Enriquecimiento:** Remediación de valores corruptos (`'pais'` -> `'Japan'`), parseo de fechas (`TRY_TO_DATE`) y ciclos de orden
* **Pipelines Incrementales (CDC):** `STREAMS`, `MERGE`, `TASKS` condicionales y `DYNAMIC TABLES`
* **Resiliencia y DevOps:** Ambientes QA mediante `ZERO-COPY CLONING` y recuperación con `TIME TRAVEL`
* **Gobernanza y Seguridad:** **RBAC** y **Row-Level Security (RLS)** mediante `SECURE VIEWS`
* **Optimización de Rendimiento y FinOps:** Diagnóstico en **Query Profile**, **Query Result Cache** (24h), análisis de micro-particiones (`SYSTEM$CLUSTERING_INFORMATION`), **Clustering Keys** y Virtual Warehouses `XSMALL` con `AUTO_SUSPEND = 60`
* **Ingesta Automática en Stage:** Detección de archivos nuevos mediante Directory Tables, `STREAM ON STAGE` y tareas encadenadas (`AFTER`) desde el momento de la subida.
* **Integración Multiplataforma (Databricks):** Pipeline PySpark ejecutado en Databricks Serverless escribiendo directamente en Snowflake mediante el conector oficial de Python.
* **Dimensiones Lentamente Cambiantes (SCD Tipo 2):** Trazabilidad histórica nativa en SQL mediante `STREAMS` (`METADATA$ISUPDATE`) y un `MERGE` de un solo paso con claves subrogadas (`AUTOINCREMENT`) y control de vigencia (`fecha_inicio`, `fecha_fin`, `es_vigente`).
* **Gobernanza FinOps Proactiva:** Implementación de `RESOURCE MONITORS` (`RM_PRACTICA_ETL_MENSUAL`) vinculados a `WH_PRACTICA_ETL` con umbrales escalonados de créditos (`75% NOTIFY`, `90% SUSPEND`, `100% SUSPEND_IMMEDIATE`) para proteger el presupuesto.
* **Compartición Segura de Datos (Secure Data Sharing):** Configuración de un objeto `SHARE` saliente (`SHARE_KPIS_VENTAS_GLOBALES`) exponiendo métricas agregadas de `GOLD` mediante una `SECURE VIEW` (`VW_SECURE_PARTNER_KPIS`) a socios externos sin duplicar almacenamiento.
* **Ingesta Continua en la Nube (Snowpipe y ADLS Gen2):** Plantilla de arquitectura con `STORAGE INTEGRATION`, `NOTIFICATION INTEGRATION` (Azure Event Grid) y pipes con `AUTO_INGEST`.
* **Materialized Views:** Pre-computed `GOLD` layer aggregations with automatic background refresh and serverless credit auditing (`MATERIALIZED_VIEW_REFRESH_HISTORY`).


### 💡 Decisiones Técnicas y de Negocio Destacadas

1. **Perfilado y Remediación de Calidad:** Saneamiento de registros con países corruptos en la capa `SILVER`.
2. **Separación Financiera de KPIs:** Distinción entre **Ventas Brutas**, **Netas** y **Canceladas** en `GOLD` para evitar sesgos en ingresos.
3. **Seguridad a Nivel de Fila por Región (Edición Standard):** Vistas seguras basadas en `CURRENT_ROLE()` para aislamiento regional.
4. **Window Functions en Snowpark:** Rankings de clientes particionados por país mediante funciones de ventana en Python.
5. **Estrategia de Clustering Basada en Datos:** Pruebas de rendimiento con 2 millones de filas para evaluar la poda de micro-particiones en el **Query Profile**.

### 🚀 Cómo Reproducir este Proyecto

1. Ejecuta los scripts de la carpeta `sql/` en orden numérico (`01` al `08`) en Snowsight.
2. En el paso `02`, sube y procesa `SalesSampleTest_Day1.csv` en el Stage interno.
3. En el paso `04`, activa los objetos CDC e ingesta `SalesSampleTest_Day2.csv`.
4. Ejecuta `snowpark/07b_snowpark_python.py` en el entorno de Snowflake conectado a `WH_PRACTICA_ETL`.
5. *(Importante)* Al finalizar, ejecuta los comandos `SUSPEND` y limpia los objetos de prueba para optimizar créditos.
