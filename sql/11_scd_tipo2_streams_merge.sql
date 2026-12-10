USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;

-- 1. Tabla fuente en BRONZE (simulando el sistema operacional CRM)
CREATE OR REPLACE TABLE BRONZE.CRM_CLIENTES_SOURCE (
    cliente_id STRING,
    nombre_cliente STRING,
    pais STRING,
    ciudad STRING,
    tier_comercial STRING,
    ultima_modificacion TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 2. Stream sobre la tabla fuente para capturar INSERTs y UPDATEs
CREATE OR REPLACE STREAM BRONZE.STR_CRM_CLIENTES 
ON TABLE BRONZE.CRM_CLIENTES_SOURCE;

-- 3. Tabla Dimensión SCD Tipo 2 en SILVER
CREATE OR REPLACE TABLE SILVER.DIM_CLIENTES_SCD2 (
    sk_cliente NUMBER AUTOINCREMENT START 1 INCREMENT 1, -- Surrogate Key (Clave subrogada)
    cliente_id STRING,                                   -- Business Key (Clave de negocio)
    nombre_cliente STRING,
    pais STRING,
    ciudad STRING,
    tier_comercial STRING,
    fecha_inicio TIMESTAMP_NTZ,
    fecha_fin TIMESTAMP_NTZ,
    es_vigente BOOLEAN
);

----------------------------------------------------------------
--Carga inicial (Día 1) y primer MERGE SCD Tipo 2
----------------------------------------------------------------

-- 1. Insertar 3 clientes iniciales en el CRM
INSERT INTO BRONZE.CRM_CLIENTES_SOURCE (cliente_id, nombre_cliente, pais, ciudad, tier_comercial)
VALUES
    ('CLI-01', 'Femsa Oxxo', 'Mexico', 'Monterrey', 'Mid-Market'),
    ('CLI-02', 'Google LLC', 'USA', 'Mountain View', 'Enterprise'),
    ('CLI-03', 'Samsung Electronics', 'Japan', 'Tokyo', 'Mid-Market');

-- 2. Ejecutar el MERGE SCD Tipo 2 (Este mismo bloque es el que iría dentro de una TASK)
MERGE INTO SILVER.DIM_CLIENTES_SCD2 AS target
USING (
    -- Rama A: Registros nuevos o actualizados que se INSERTARÁN como vigentes (merge_key = NULL)
    SELECT 
        NULL AS merge_key,
        cliente_id,
        nombre_cliente,
        pais,
        ciudad,
        tier_comercial,
        ultima_modificacion AS fecha_inicio
    FROM BRONZE.STR_CRM_CLIENTES
    WHERE METADATA$ACTION = 'INSERT'

    UNION ALL

    -- Rama B: Si es una actualización (METADATA$ISUPDATE = TRUE), buscamos la fila vigente para CERRARLA
    SELECT 
        cliente_id AS merge_key,
        cliente_id,
        nombre_cliente,
        pais,
        ciudad,
        tier_comercial,
        ultima_modificacion AS fecha_fin
    FROM BRONZE.STR_CRM_CLIENTES
    WHERE METADATA$ACTION = 'INSERT' AND METADATA$ISUPDATE = TRUE
) AS source
ON target.cliente_id = source.merge_key AND target.es_vigente = TRUE

-- Cuando hay match (Rama B), cerramos la vigencia del registro histórico
WHEN MATCHED THEN
    UPDATE SET 
        target.fecha_fin = source.fecha_inicio,
        target.es_vigente = FALSE

-- Cuando no hay match (Rama A), insertamos la nueva versión activa
WHEN NOT MATCHED THEN
    INSERT (cliente_id, nombre_cliente, pais, ciudad, tier_comercial, fecha_inicio, fecha_fin, es_vigente)
    VALUES (source.cliente_id, source.nombre_cliente, source.pais, source.ciudad, source.tier_comercial, source.fecha_inicio, NULL, TRUE);

-- Verificar carga inicial (3 filas vigentes)
SELECT * FROM SILVER.DIM_CLIENTES_SCD2 ORDER BY cliente_id, sk_cliente;


----------------------------------------------------------------
--Simular cambios (Día 2) y ejecutar exactamente el mismo MERGE
----------------------------------------------------------------


-- 1. Actualizar clientes en el CRM (Femsa sube a Enterprise y Samsung se muda a Osaka)
UPDATE BRONZE.CRM_CLIENTES_SOURCE 
SET tier_comercial = 'Enterprise', ultima_modificacion = CURRENT_TIMESTAMP()
WHERE cliente_id = 'CLI-01';

UPDATE BRONZE.CRM_CLIENTES_SOURCE 
SET ciudad = 'Osaka', ultima_modificacion = CURRENT_TIMESTAMP()
WHERE cliente_id = 'CLI-03';

-- (Opcional) Inspeccionar qué capturó el Stream antes de consumirlo: verás 4 filas (2 DELETE + 2 INSERT con ISUPDATE=TRUE)
SELECT cliente_id, ciudad, tier_comercial, METADATA$ACTION, METADATA$ISUPDATE 
FROM BRONZE.STR_CRM_CLIENTES;

-- 2. Volver a correr el MISMO bloque MERGE del Paso 2
MERGE INTO SILVER.DIM_CLIENTES_SCD2 AS target
USING (
    SELECT 
        NULL AS merge_key,
        cliente_id,
        nombre_cliente,
        pais,
        ciudad,
        tier_comercial,
        ultima_modificacion AS fecha_inicio
    FROM BRONZE.STR_CRM_CLIENTES
    WHERE METADATA$ACTION = 'INSERT'

    UNION ALL

    SELECT 
        cliente_id AS merge_key,
        cliente_id,
        nombre_cliente,
        pais,
        ciudad,
        tier_comercial,
        ultima_modificacion AS fecha_fin
    FROM BRONZE.STR_CRM_CLIENTES
    WHERE METADATA$ACTION = 'INSERT' AND METADATA$ISUPDATE = TRUE
) AS source
ON target.cliente_id = source.merge_key AND target.es_vigente = TRUE
WHEN MATCHED THEN
    UPDATE SET 
        target.fecha_fin = source.fecha_inicio,
        target.es_vigente = FALSE
WHEN NOT MATCHED THEN
    INSERT (cliente_id, nombre_cliente, pais, ciudad, tier_comercial, fecha_inicio, fecha_fin, es_vigente)
    VALUES (source.cliente_id, source.nombre_cliente, source.pais, source.ciudad, source.tier_comercial, source.fecha_inicio, NULL, TRUE);

-- 3. Verificar la dimensión histórica completa (5 filas con Surrogate Keys únicas sk_cliente 1..5)
SELECT * FROM SILVER.DIM_CLIENTES_SCD2 ORDER BY cliente_id, sk_cliente;

