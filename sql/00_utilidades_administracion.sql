-- ============================================================================
-- MÓDULO 00: UTILIDADES, DIAGNÓSTICO Y FINOPS EN SNOWFLAKE
-- Objetivo: Consultas de soporte rápido para obtener identificadores de conexión,
-- auditar cargas COPY INTO, revisar historial de Tasks y monitorear créditos.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. CONTEXTO DE SESIÓN E IDENTIFICADOR DE CUENTA (PARA DBT, PYTHON O BI)
-- ----------------------------------------------------------------------------
SELECT 
    CURRENT_USER() AS usuario_actual,
    CURRENT_ROLE() AS rol_activo,
    CURRENT_WAREHOUSE() AS warehouse_activo,
    CURRENT_DATABASE() AS base_datos_activa,
    CONCAT(CURRENT_ORGANIZATION_NAME(), '-', CURRENT_ACCOUNT_NAME()) AS account_identifier;

-- ----------------------------------------------------------------------------
-- 2. AUDITORÍA DE CARGAS MASIVAS (COPY INTO - ÚLTIMAS 24 HORAS)
-- ----------------------------------------------------------------------------
SELECT 
    TABLE_NAME, 
    FILE_NAME, 
    STATUS, 
    ROW_COUNT, 
    ROW_PARSED,
    FIRST_ERROR_MESSAGE,
    LAST_LOAD_TIME
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'DB_GLOBAL_SALES.BRONZE.RAW_VENTAS_GLOBAL',
    START_TIME => DATEADD(hours, -24, CURRENT_TIMESTAMP())
))
ORDER BY LAST_LOAD_TIME DESC;

-- ----------------------------------------------------------------------------
-- 3. MONITOREO DE TAREAS AUTOMATIZADAS (TASK HISTORY)
-- ----------------------------------------------------------------------------
SELECT 
    NAME, 
    STATE, 
    SCHEDULED_TIME, 
    COMPLETED_TIME, 
    RETURN_VALUE,
    ERROR_CODE,
    ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY())
ORDER BY SCHEDULED_TIME DESC
LIMIT 15;

-- ----------------------------------------------------------------------------
-- 4. REVISIÓN DE HISTORIAL DE CONSULTAS Y QUERY ID (PARA TIME TRAVEL)
-- ----------------------------------------------------------------------------
SELECT 
    QUERY_ID,
    QUERY_TEXT,
    EXECUTION_STATUS,
    WAREHOUSE_NAME,
    TOTAL_ELAPSED_TIME / 1000 AS segundos_ejecucion,
    BYTES_SCANNED,
    START_TIME
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
WHERE USER_NAME = CURRENT_USER()
ORDER BY START_TIME DESC
LIMIT 15;

-- ----------------------------------------------------------------------------
-- 5. FINOPS: CONSUMO DE CRÉDITOS POR VIRTUAL WAREHOUSE (ÚLTIMOS 7 DÍAS)
-- ----------------------------------------------------------------------------
SELECT 
    WAREHOUSE_NAME, 
    ROUND(SUM(CREDITS_USED), 4) AS total_creditos_usados,
    ROUND(SUM(CREDITS_USED_COMPUTE), 4) AS creditos_computo,
    ROUND(SUM(CREDITS_USED_CLOUD_SERVICES), 4) AS creditos_cloud_services
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE START_TIME >= DATEADD(day, -7, CURRENT_TIMESTAMP())
GROUP BY WAREHOUSE_NAME
ORDER BY total_creditos_usados DESC;

-- ----------------------------------------------------------------------------
-- 6. FINOPS: LISTADO DE OBJETOS ACTIVOS QUE CONSUMEN CRÉDITOS (TASKS Y DTs)
-- ----------------------------------------------------------------------------
SHOW TASKS IN DATABASE DB_GLOBAL_SALES;
SHOW DYNAMIC TABLES IN DATABASE DB_GLOBAL_SALES;
