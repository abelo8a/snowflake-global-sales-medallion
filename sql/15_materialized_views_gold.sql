-- ============================================================================
-- MÓDULO 15: VISTAS MATERIALIZADAS (MATERIALIZED VIEWS) EN CAPA GOLD
-- Objetivo: Pre-calcular agregaciones de una sola tabla para consultas BI
-- de baja latencia con refresco automático en segundo plano.
-- Nota: Requiere Snowflake Enterprise Edition.
-- ============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;
USE SCHEMA GOLD;

-- 1. Crear Vista Materializada sobre SILVER.VENTAS_GLOBAL_LIMPIAS (Single-Table)
CREATE OR REPLACE MATERIALIZED VIEW MV_RESUMEN_VENTAS_PAIS_CATEGORIA AS
SELECT
    region,
    pais,
    producto_categoria,
    COUNT(id_venta) AS total_ordenes,
    SUM(CASE WHEN es_venta = TRUE AND cancelada = FALSE THEN total_venta ELSE 0 END) AS ventas_netas,
    SUM(CASE WHEN cancelada = TRUE THEN total_venta ELSE 0 END) AS monto_cancelado
FROM DB_GLOBAL_SALES.SILVER.VENTAS_GLOBAL_LIMPIAS
GROUP BY region, pais, producto_categoria;

-- 2. Consultar la Vista Materializada (lectura directa pre-calculada)
SELECT * 
FROM MV_RESUMEN_VENTAS_PAIS_CATEGORIA
ORDER BY ventas_netas DESC;

-- 3. Auditar el estado de frescura y mantenimiento de las Vistas Materializadas
SHOW MATERIALIZED VIEWS IN SCHEMA DB_GLOBAL_SALES.GOLD;

-- 4. FinOps: Monitorear créditos serverless consumidos por el refresco automático
SELECT *
FROM TABLE(INFORMATION_SCHEMA.MATERIALIZED_VIEW_REFRESH_HISTORY(
    DATE_RANGE_START => DATEADD(day, -7, CURRENT_TIMESTAMP())
));
