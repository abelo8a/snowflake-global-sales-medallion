-- ============================================================================
-- MÓDULO 7A: PIPELINE DECLARATIVO CON DYNAMIC TABLES
-- Objetivo: Reemplazar la arquitectura imperativa (Streams + MERGE + Tasks)
-- por tablas dinámicas declarativas con actualización incremental automática.
-- ============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;

-- 1. Crear Dynamic Table en SILVER (limpieza, calidad y deduplicación declarativa)
CREATE OR REPLACE DYNAMIC TABLE SILVER.DT_VENTAS_GLOBAL_LIMPIAS
  TARGET_LAG = '1 minute'
  WAREHOUSE = WH_PRACTICA_ETL
AS
SELECT
    TRIM(id_venta) AS id_venta,
    COALESCE(
        TRY_TO_DATE(fecha_orden),
        TRY_TO_DATE(fecha_orden, 'DD/MM/YYYY'),
        TRY_TO_DATE(fecha_orden, 'MM/DD/YYYY')
    ) AS fecha_orden,
    TRIM(producto_categoria) AS producto_categoria,
    COALESCE(TRY_TO_NUMBER(cantidad), 0) AS cantidad,
    COALESCE(TRY_TO_DECIMAL(precio_unitario, 12, 2), 0.00) AS precio_unitario,
    COALESCE(
        TRY_TO_DECIMAL(total, 12, 2),
        COALESCE(TRY_TO_NUMBER(cantidad), 0) * COALESCE(TRY_TO_DECIMAL(precio_unitario, 12, 2), 0.00)
    ) AS total_venta,
    INITCAP(TRIM(region)) AS region,
    TRIM(cliente) AS cliente,
    CASE
        WHEN LOWER(TRIM(pais)) = 'pais' AND LOWER(TRIM(ciudad)) = 'nagano' THEN 'Japan'
        WHEN LOWER(TRIM(pais)) = 'pais' THEN 'Desconocido'
        ELSE TRIM(pais)
    END AS pais,
    INITCAP(TRIM(ciudad)) AS ciudad,
    COALESCE(TRY_TO_BOOLEAN(es_venta), FALSE) AS es_venta,
    COALESCE(TRY_TO_BOOLEAN(cancelada), FALSE) AS cancelada,
    CASE
        WHEN COALESCE(TRY_TO_BOOLEAN(cancelada), FALSE) = TRUE THEN 'Cancelada'
        WHEN COALESCE(TRY_TO_BOOLEAN(es_venta), FALSE) = TRUE THEN 'Venta Efectiva'
        ELSE 'No Venta / Prospecto'
    END AS estado_orden,
    archivo_origen,
    fecha_carga AS fecha_ingesta_bronze
FROM BRONZE.RAW_VENTAS_GLOBAL
QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(id_venta) ORDER BY fecha_carga DESC) = 1;

-- 2. Encadenar Dynamic Table en GOLD (Downstream: espera a que SILVER se actualice)
CREATE OR REPLACE DYNAMIC TABLE GOLD.DT_RESUMEN_REGION_CATEGORIA
  TARGET_LAG = DOWNSTREAM
  WAREHOUSE = WH_PRACTICA_ETL
AS
SELECT
    region,
    pais,
    producto_categoria,
    COUNT(DISTINCT id_venta) AS total_ordenes,
    SUM(CASE WHEN estado_orden = 'Venta Efectiva' THEN cantidad ELSE 0 END) AS unidades_netas,
    SUM(CASE WHEN estado_orden = 'Venta Efectiva' THEN total_venta ELSE 0 END) AS ingresos_netos,
    SUM(CASE WHEN estado_orden = 'Cancelada' THEN total_venta ELSE 0 END) AS monto_cancelado
FROM SILVER.DT_VENTAS_GLOBAL_LIMPIAS
GROUP BY region, pais, producto_categoria;

-- 3. Probar la actualización insertando una venta nueva en BRONZE
INSERT INTO BRONZE.RAW_VENTAS_GLOBAL (
  id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario,
  total, region, cliente, pais, ciudad, es_venta, cancelada, archivo_origen
)
VALUES (
  'VTA-9999', '2026-12-09', 'Electronics', '2', '500.00',
  '1000.00', 'Región-Mx', 'Cliente Test DT', 'Mexico', 'Aguascalientes', 'true', 'false', 'manual_dt_test'
);

-- 4. Forzar refresco manual inmediato para validar sin esperar el minuto
ALTER DYNAMIC TABLE SILVER.DT_VENTAS_GLOBAL_LIMPIAS REFRESH;
ALTER DYNAMIC TABLE GOLD.DT_RESUMEN_REGION_CATEGORIA REFRESH;

-- 5. Consultar resultados en SILVER y GOLD

--SELECT * FROM SILVER.DT_VENTAS_GLOBAL_LIMPIAS WHERE id_venta = 'VTA-9999';
--SELECT * FROM GOLD.DT_RESUMEN_REGION_CATEGORIA ORDER BY ingresos_netos DESC LIMIT 15;

-- 6. IMPORTANTE: Suspender ambas Dynamic Tables al terminar para evitar gasto de créditos
ALTER DYNAMIC TABLE GOLD.DT_RESUMEN_REGION_CATEGORIA SUSPEND;
ALTER DYNAMIC TABLE SILVER.DT_VENTAS_GLOBAL_LIMPIAS SUSPEND;
