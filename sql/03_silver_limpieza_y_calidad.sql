USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;

-- 1. Inspección rápida de las primeras columnas (para confirmar formato de fecha_orden y producto_categoria)

/*SELECT id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario, total, region, cliente, pais, ciudad
FROM BRONZE.RAW_VENTAS_GLOBAL
LIMIT 10;*/

-- 2. Construir la tabla limpia y modelada en SILVER
CREATE OR REPLACE TABLE SILVER.VENTAS_GLOBAL_LIMPIAS AS
SELECT
    TRIM(id_venta) AS id_venta,
    -- TRY_TO_DATE sin formato fijo intenta detectar automáticamente YYYY-MM-DD, DD/MM/YYYY, etc.
    COALESCE(
        TRY_TO_DATE(fecha_orden),
        TRY_TO_DATE(fecha_orden, 'DD/MM/YYYY'),
        TRY_TO_DATE(fecha_orden, 'MM/DD/YYYY')
    ) AS fecha_orden,
    TRIM(producto_categoria) AS producto_categoria,
    COALESCE(TRY_TO_NUMBER(cantidad), 0) AS cantidad,
    COALESCE(TRY_TO_DECIMAL(precio_unitario, 12, 2), 0.00) AS precio_unitario,
    -- Recalculamos el total si viene nulo o discrepante para asegurar integridad financiera
    COALESCE(
        TRY_TO_DECIMAL(total, 12, 2),
        COALESCE(TRY_TO_NUMBER(cantidad), 0) * COALESCE(TRY_TO_DECIMAL(precio_unitario, 12, 2), 0.00)
    ) AS total_venta,
    INITCAP(TRIM(region)) AS region,
    TRIM(cliente) AS cliente,
    -- Regla de Data Quality: corregir el valor corrupto 'pais' detectado en el perfilado
    CASE
        WHEN LOWER(TRIM(pais)) = 'pais' AND LOWER(TRIM(ciudad)) = 'nagano' THEN 'Japan'
        WHEN LOWER(TRIM(pais)) = 'pais' THEN 'Desconocido'
        ELSE TRIM(pais)
    END AS pais,
    INITCAP(TRIM(ciudad)) AS ciudad,
    COALESCE(TRY_TO_BOOLEAN(es_venta), FALSE) AS es_venta,
    COALESCE(TRY_TO_BOOLEAN(cancelada), FALSE) AS cancelada,
    -- Columna de negocio enriquecida para analítica
    CASE
        WHEN COALESCE(TRY_TO_BOOLEAN(cancelada), FALSE) = TRUE THEN 'Cancelada'
        WHEN COALESCE(TRY_TO_BOOLEAN(es_venta), FALSE) = TRUE THEN 'Venta Efectiva'
        ELSE 'No Venta / Prospecto'
    END AS estado_orden,
    archivo_origen,
    fecha_carga AS fecha_ingesta_bronze
FROM BRONZE.RAW_VENTAS_GLOBAL
-- Deduplicación por id_venta conservando la carga más reciente
QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(id_venta) ORDER BY fecha_carga DESC) = 1;

-- 3. Validar la tabla limpia en SILVER
--SELECT * FROM SILVER.VENTAS_GLOBAL_LIMPIAS ORDER BY id_venta;
