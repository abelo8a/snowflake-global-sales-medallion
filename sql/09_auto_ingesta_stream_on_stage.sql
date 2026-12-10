USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;
USE SCHEMA BRONZE;

-- 1. Crear un Stage dedicado con Directory Table habilitada (requerido para Stream on Stage)
CREATE OR REPLACE STAGE STG_AUTO_INGESTA
  DIRECTORY = (ENABLE = TRUE)
  FILE_FORMAT = FF_CSV_GLOBAL_SALES;

-- 2. Crear el Stream directamente sobre el Stage (detecta archivos nuevos subidos)
CREATE OR REPLACE STREAM STR_STAGE_AUTO_INGESTA 
ON STAGE STG_AUTO_INGESTA;

-- 3. Asegurar que el Stream de BRONZE -> SILVER exista y esté limpio
CREATE OR REPLACE STREAM BRONZE.STR_RAW_VENTAS_GLOBAL 
ON TABLE BRONZE.RAW_VENTAS_GLOBAL 
APPEND_ONLY = TRUE;

-- 4. TASK RAÍZ: Detecta archivo nuevo en el Stage y ejecuta COPY INTO a BRONZE
CREATE OR REPLACE TASK BRONZE.TSK_01_STAGE_TO_BRONZE
  WAREHOUSE = WH_PRACTICA_ETL
  SCHEDULE = '1 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.STR_STAGE_AUTO_INGESTA')
AS
COPY INTO BRONZE.RAW_VENTAS_GLOBAL (
  id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario,
  total, region, cliente, pais, ciudad, es_venta, cancelada, archivo_origen
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, METADATA$FILENAME
  FROM @BRONZE.STG_AUTO_INGESTA
)
FILE_FORMAT = (FORMAT_NAME = 'BRONZE.FF_CSV_GLOBAL_SALES');

-- 5. TASK HIJA (en el mismo esquema BRONZE que su predecesora)
CREATE OR REPLACE TASK BRONZE.TSK_02_BRONZE_TO_SILVER
  WAREHOUSE = WH_PRACTICA_ETL
  AFTER BRONZE.TSK_01_STAGE_TO_BRONZE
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

-- 6. ENCENDER EL ÁRBOL DE TASKS (primero la hija y luego la raíz)
ALTER TASK BRONZE.TSK_02_BRONZE_TO_SILVER RESUME;
ALTER TASK BRONZE.TSK_01_STAGE_TO_BRONZE RESUME;




--Esperar 1 minuto y comprobar que todo el pipeline corrió solo

-- 1. Ver el historial de ejecución de ambas Tasks encadenadas
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY())
WHERE NAME IN ('TSK_01_STAGE_TO_BRONZE', 'TSK_02_BRONZE_TO_SILVER')
ORDER BY SCHEDULED_TIME DESC
LIMIT 6;

-- 2. Confirmar que los registros aparecieron solos en SILVER
SELECT * FROM SILVER.VENTAS_GLOBAL_LIMPIAS WHERE id_venta LIKE 'VTA-AUTO-%';

-- 3. Confirmar que ya impactaron en los KPIs financieros de GOLD
SELECT * FROM GOLD.VW_KPIS_FINANCIEROS_PAIS WHERE pais IN ('Mexico', 'USA');

-- 4. IMPORTANTE: Suspender el árbol de Tasks al terminar (siempre primero la raíz y luego la hija)
ALTER TASK BRONZE.TSK_02_BRONZE_TO_SILVER SUSPEND;
ALTER TASK BRONZE.TSK_01_STAGE_TO_BRONZE SUSPEND;
