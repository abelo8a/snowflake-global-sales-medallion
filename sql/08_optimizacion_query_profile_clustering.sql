-- ============================================================================
-- MÓDULO 08: OPTIMIZACIÓN DE RENDIMIENTO Y FINOPS EN SNOWFLAKE
-- Objetivo: Analizar el Query Profile, evaluar el Result Cache (24h),
-- inspeccionar Micro-particiones y medir el impacto real de Clustering Keys.
-- ============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;

CREATE OR REPLACE SCHEMA OPTIMIZATION_LAB;
USE SCHEMA OPTIMIZATION_LAB;

-- ----------------------------------------------------------------------------
-- PARTE 1: COMPRESIÓN COLUMNAR Y QUERY RESULT CACHE (24 HORAS)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE VENTAS_MASIVAS AS
SELECT
    SEQ4() AS id_venta,
    DATEADD(day, UNIFORM(0, 1095, RANDOM()), '2024-01-01'::DATE) AS fecha_orden,
    CASE UNIFORM(1, 4, RANDOM())
        WHEN 1 THEN 'USA' WHEN 2 THEN 'Mexico' WHEN 3 THEN 'Japan' ELSE 'Spain'
    END AS pais,
    UNIFORM(1, 10, RANDOM()) AS cantidad,
    ROUND(UNIFORM(50, 1500, RANDOM()), 2) AS total_venta
FROM TABLE(GENERATOR(ROWCOUNT => 2000000));

-- 2M de filas compactas caben en 1 sola micro-partición (average_depth = 1.0)
SELECT SYSTEM$CLUSTERING_INFORMATION('VENTAS_MASIVAS', '(fecha_orden, pais)');

-- Ejecución A (lectura desde Warehouse) vs Ejecución B (Result Cache = 0 créditos)
SELECT pais, COUNT(*), SUM(total_venta)
FROM VENTAS_MASIVAS
WHERE fecha_orden BETWEEN '2025-06-01' AND '2025-06-07' AND pais = 'Mexico'
GROUP BY pais;

SELECT pais, COUNT(*), SUM(total_venta)
FROM VENTAS_MASIVAS
WHERE fecha_orden BETWEEN '2025-06-01' AND '2025-06-07' AND pais = 'Mexico'
GROUP BY pais;

-- ----------------------------------------------------------------------------
-- PARTE 2: SIMULACIÓN DE TABLA PESADA (MÚLTIPLES MICRO-PARTICIONES Y PRUNING)
-- ----------------------------------------------------------------------------
-- Agregamos payload_log (200 caracteres aleatorios) para forzar decenas de micro-particiones
CREATE OR REPLACE TABLE VENTAS_PESADAS AS
SELECT
    SEQ4() AS id_venta,
    DATEADD(day, UNIFORM(0, 1095, RANDOM()), '2024-01-01'::DATE) AS fecha_orden,
    CASE UNIFORM(1, 4, RANDOM())
        WHEN 1 THEN 'USA' WHEN 2 THEN 'Mexico' WHEN 3 THEN 'Japan' ELSE 'Spain'
    END AS pais,
    RANDSTR(200, RANDOM()) AS payload_log,
    ROUND(UNIFORM(50, 1500, RANDOM()), 2) AS total_venta
FROM TABLE(GENERATOR(ROWCOUNT => 2000000));

-- Observar total_partition_count (> 20 particiones) y average_depth alto (> 15)
SELECT SYSTEM$CLUSTERING_INFORMATION('VENTAS_PESADAS', '(fecha_orden, pais)');

-- Desactivar Result Cache para medir Partition Pruning real antes vs. después
ALTER SESSION SET USE_CACHED_RESULT = FALSE;

-- Consulta SIN Clustering Key (Revisa TableScan: leerá casi el 100% de particiones)
SELECT pais, COUNT(*), SUM(total_venta)
FROM VENTAS_PESADAS
WHERE fecha_orden BETWEEN '2025-08-10' AND '2025-08-20' AND pais = 'USA'
GROUP BY pais;

-- Crear versión clusterizada por (fecha_orden, pais)
CREATE OR REPLACE TABLE VENTAS_PESADAS_CLUSTERED CLUSTER BY (fecha_orden, pais) AS
SELECT * FROM VENTAS_PESADAS ORDER BY fecha_orden, pais;

-- Validar mejora en profundidad (average_depth baja a ~1.0)
SELECT SYSTEM$CLUSTERING_INFORMATION('VENTAS_PESADAS_CLUSTERED', '(fecha_orden, pais)');

-- Consulta CON Clustering Key (Revisa TableScan: leerá solo 1 o 2 particiones)
SELECT pais, COUNT(*), SUM(total_venta)
FROM VENTAS_PESADAS_CLUSTERED
WHERE fecha_orden BETWEEN '2025-08-10' AND '2025-08-20' AND pais = 'USA'
GROUP BY pais;

-- Reactivar Result Cache
ALTER SESSION SET USE_CACHED_RESULT = TRUE;

-- ----------------------------------------------------------------------------
-- PARTE 3: LIMPIEZA DE RECURSOS DE LABORATORIO (FINOPS)
-- ----------------------------------------------------------------------------
DROP SCHEMA IF EXISTS DB_GLOBAL_SALES.OPTIMIZATION_LAB;
