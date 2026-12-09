USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;

-- 1. ZERO-COPY CLONING: Crear un ambiente QA instantáneo sin duplicar almacenamiento
CREATE OR REPLACE DATABASE DB_GLOBAL_SALES_QA CLONE DB_GLOBAL_SALES;

USE DATABASE DB_GLOBAL_SALES_QA;
USE SCHEMA SILVER;

-- 2. SIMULAR UN DESASTRE: Un script defectuoso marca todas las ventas de Japan como canceladas por error

/*UPDATE VENTAS_GLOBAL_LIMPIAS 
SET cancelada = TRUE, estado_orden = 'Cancelada'
WHERE pais = 'Japan';*/

-- Comprobar el daño (en Japan ya no queda ninguna 'Venta Efectiva')

/*SELECT pais, estado_orden, COUNT(*) AS total
FROM VENTAS_GLOBAL_LIMPIAS
WHERE pais = 'Japan'
GROUP BY pais, estado_orden;*/

-- 3. OBTENER EL QUERY_ID DEL INCIDENTE

/*SELECT QUERY_ID, QUERY_TEXT, START_TIME
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
WHERE QUERY_TEXT ILIKE 'UPDATE VENTAS_GLOBAL_LIMPIAS%'
ORDER BY START_TIME DESC
LIMIT 1;*/

--Query ID 01c8f60f-0004-8c7b-0002-875a00025b5e

--Paso 2:Restaurar con Time Travel y limpiar el ambiente QA

-- 4. TIME TRAVEL: Restaurar la tabla exactamente como estaba antes del UPDATE erróneo

CREATE OR REPLACE TABLE VENTAS_GLOBAL_LIMPIAS AS
SELECT * FROM VENTAS_GLOBAL_LIMPIAS BEFORE (STATEMENT => '01c8f60f-0004-8c7b-0002-875a00025b5e');

-- Verificar que Japan recuperó sus ventas efectivas intactas

/*SELECT pais, estado_orden, COUNT(*) AS total
FROM VENTAS_GLOBAL_LIMPIAS
WHERE pais = 'Japan'
GROUP BY pais, estado_orden;*/

-- 5. Eliminar la base de datos temporal de QA
DROP DATABASE DB_GLOBAL_SALES_QA;


