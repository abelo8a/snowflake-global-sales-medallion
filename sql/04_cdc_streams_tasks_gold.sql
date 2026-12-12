USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;

-- 1. Crear el Stream CDC sobre la tabla cruda de BRONZE
CREATE OR REPLACE STREAM BRONZE.STR_RAW_VENTAS_GLOBAL 
ON TABLE BRONZE.RAW_VENTAS_GLOBAL 
APPEND_ONLY = TRUE;

--CRON schedule examples for production tasks
--• 0 6 * * * America/Mexico_City → Todos los días a las 6:00 AM.
--• 0 */4 * * * America/Mexico_City → Cada 4 horas (00:00, 04:00, 08:00...).
--• 0 8 * * 1-5 America/Mexico_City → De lunes a viernes a las 8:00 AM (ignora fines de semana).

--SCHEDULE = 'USING CRON 0 6 * * * America/Mexico_City'

-- 2. Crear la Task automatizada que aplica nuestras reglas de calidad y actualiza SILVER
CREATE OR REPLACE TASK SILVER.TSK_PROCESAR_VENTAS_GLOBAL
  WAREHOUSE = WH_PRACTICA_ETL
  SCHEDULE = '1 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.STR_RAW_VENTAS_GLOBAL')
AS
MERGE INTO SILVER.VENTAS_GLOBAL_LIMPIAS AS target
USING (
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
    FROM BRONZE.STR_RAW_VENTAS_GLOBAL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(id_venta) ORDER BY fecha_carga DESC) = 1
) AS source
ON target.id_venta = source.id_venta
WHEN MATCHED THEN
    UPDATE SET
        target.fecha_orden = source.fecha_orden,
        target.producto_categoria = source.producto_categoria,
        target.cantidad = source.cantidad,
        target.precio_unitario = source.precio_unitario,
        target.total_venta = source.total_venta,
        target.region = source.region,
        target.cliente = source.cliente,
        target.pais = source.pais,
        target.ciudad = source.ciudad,
        target.es_venta = source.es_venta,
        target.cancelada = source.cancelada,
        target.estado_orden = source.estado_orden,
        target.archivo_origen = source.archivo_origen,
        target.fecha_ingesta_bronze = source.fecha_ingesta_bronze
WHEN NOT MATCHED THEN
    INSERT (
        id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario,
        total_venta, region, cliente, pais, ciudad, es_venta, cancelada,
        estado_orden, archivo_origen, fecha_ingesta_bronze
    )
    VALUES (
        source.id_venta, source.fecha_orden, source.producto_categoria, source.cantidad, source.precio_unitario,
        source.total_venta, source.region, source.cliente, source.pais, source.ciudad, source.es_venta, source.cancelada,
        source.estado_orden, source.archivo_origen, source.fecha_ingesta_bronze
    );

-- 3. Encender la Task
ALTER TASK SILVER.TSK_PROCESAR_VENTAS_GLOBAL RESUME;

-- 4. Crear Vistas Financieras y Geográficas en la capa GOLD
CREATE OR REPLACE VIEW GOLD.VW_KPIS_FINANCIEROS_PAIS AS
SELECT
    region,
    pais,
    COUNT(DISTINCT id_venta) AS total_registros,
    -- Ventas Brutas: todas las marcadas como es_venta = TRUE
    SUM(CASE WHEN es_venta = TRUE THEN total_venta ELSE 0 END) AS ventas_brutas,
    -- Ventas Netas: ventas efectivas no canceladas
    SUM(CASE WHEN es_venta = TRUE AND cancelada = FALSE THEN total_venta ELSE 0 END) AS ventas_netas,
    -- Monto Cancelado: ventas que fueron anuladas posteriormente
    SUM(CASE WHEN es_venta = TRUE AND cancelada = TRUE THEN total_venta ELSE 0 END) AS monto_cancelado,
    -- Tasa de Cancelación (%)
    ROUND(
        (COUNT(CASE WHEN cancelada = TRUE THEN 1 END) * 100.0) / NULLIF(COUNT(*), 0),
        2
    ) AS tasa_cancelacion_pct
FROM SILVER.VENTAS_GLOBAL_LIMPIAS
GROUP BY region, pais;

CREATE OR REPLACE VIEW GOLD.VW_DESEMPENO_CATEGORIAS AS
SELECT
    producto_categoria,
    SUM(CASE WHEN estado_orden = 'Venta Efectiva' THEN cantidad ELSE 0 END) AS unidades_netas_vendidas,
    SUM(CASE WHEN estado_orden = 'Venta Efectiva' THEN total_venta ELSE 0 END) AS ingresos_netos
FROM SILVER.VENTAS_GLOBAL_LIMPIAS
GROUP BY producto_categoria;

-- ============================================================================
-- 5. FINOPS & LIMPIEZA (Ejecutar al finalizar las pruebas de laboratorio)
-- ============================================================================
-- Suspender la Task para evitar ejecuciones innecesarias cada minuto:
-- ALTER TASK SILVER.TSK_PROCESAR_VENTAS_GLOBAL SUSPEND;

-- Verificar que la Task esté en estado 'SUSPENDED':
-- SHOW TASKS IN SCHEMA SILVER;
