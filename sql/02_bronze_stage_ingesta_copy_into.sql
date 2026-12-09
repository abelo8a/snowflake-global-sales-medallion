USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;
USE SCHEMA BRONZE;

-- 3. Crear el Internal Stage y el File Format para tu CSV
CREATE OR REPLACE STAGE STG_SALES_FILES;

CREATE OR REPLACE FILE FORMAT FF_CSV_GLOBAL_SALES
  TYPE = 'CSV'
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"' -- Clave por si Ciudad o Cliente traen comas internas
  NULL_IF = ('NULL', 'null', '', 'N/A');

-- 4. Crear la tabla cruda en BRONZE (todas STRING por resiliencia + auditoría)
CREATE OR REPLACE TABLE RAW_VENTAS_GLOBAL (
  id_venta STRING,
  fecha_orden STRING,
  producto_categoria STRING,
  cantidad STRING,
  precio_unitario STRING,
  total STRING,
  region STRING,
  cliente STRING,
  pais STRING,
  ciudad STRING,
  es_venta STRING,
  cancelada STRING,
  archivo_origen STRING,
  fecha_carga TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Verificar el archivo en el Stage
LIST @STG_SALES_FILES;

-- Ingestar a RAW_VENTAS_GLOBAL
COPY INTO RAW_VENTAS_GLOBAL (
  id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario,
  total, region, cliente, pais, ciudad, es_venta, cancelada, archivo_origen
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, METADATA$FILENAME
  FROM @STG_SALES_FILES/SalesSampleTest_Day1.csv
)
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_GLOBAL_SALES');

-- Inspeccionar los primeros registros crudos
--SELECT * FROM RAW_VENTAS_GLOBAL LIMIT 20;


/*Correr despues del paso 03*/

/*Siguiente carga*/

-- 1. Cargar SalesSampleTest_Day2.csv a BRONZE
COPY INTO BRONZE.RAW_VENTAS_GLOBAL (
  id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario,
  total, region, cliente, pais, ciudad, es_venta, cancelada, archivo_origen
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, METADATA$FILENAME
  FROM @BRONZE.STG_SALES_FILES/SalesSampleTest_Day2.csv
)
FILE_FORMAT = (FORMAT_NAME = 'BRONZE.FF_CSV_GLOBAL_SALES');

-- 2. Verificar inmediatamente que el Stream capturó las filas nuevas del Día 2
SELECT COUNT(*) AS filas_pendientes_en_stream FROM BRONZE.STR_RAW_VENTAS_GLOBAL;


--Esperar 1 minuto, validar resultados y suspender la Task

-- 1. Confirmar que el Stream quedó vacío (0 filas) tras ser consumido por la Task
SELECT COUNT(*) AS filas_pendientes_en_stream FROM BRONZE.STR_RAW_VENTAS_GLOBAL;

-- 2. Consultar los KPIs financieros por País en GOLD
SELECT * FROM GOLD.VW_KPIS_FINANCIEROS_PAIS ORDER BY ventas_netas DESC;

-- 3. Consultar desempeño por Categoría en GOLD
SELECT * FROM GOLD.VW_DESEMPENO_CATEGORIAS ORDER BY ingresos_netos DESC;

-- 4. IMPORTANTE: Suspender la Task al terminar para cuidar tus créditos
ALTER TASK SILVER.TSK_PROCESAR_VENTAS_GLOBAL SUSPEND;