-- ============================================================================
-- MÓDULO 14: INGESTA CONTINUA (SNOWPIPE) DESDE AZURE ADLS GEN2
-- Objetivo: Configurar Storage Integration, Notification Integration (Event Grid)
-- y un Pipe con AUTO_INGEST = TRUE para carga automática desde Azure Storage.
-- ============================================================================

-- Template de referencia para producción en Azure

USE ROLE ACCOUNTADMIN;
USE DATABASE DB_GLOBAL_SALES;
USE SCHEMA BRONZE;

-- ----------------------------------------------------------------------------
-- 1. STORAGE INTEGRATION (Autenticación segura sin llaves expuestas hacia Azure)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE STORAGE INTEGRATION INT_AZURE_ADLS_SALES
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE
  AZURE_TENANT_ID = '<TU_AZURE_TENANT_ID>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<TU_STORAGE_ACCOUNT>.blob.core.windows.net/raw-sales/');

-- Obtener AZURE_CONSENT_URL y AZURE_MULTI_TENANT_APP_NAME para autorizar en Azure IAM
DESC STORAGE INTEGRATION INT_AZURE_ADLS_SALES;

-- ----------------------------------------------------------------------------
-- 2. EXTERNAL STAGE APUNTANDO A ADLS GEN2
-- ----------------------------------------------------------------------------
CREATE OR REPLACE STAGE STG_AZURE_ADLS_SALES
  STORAGE_INTEGRATION = INT_AZURE_ADLS_SALES
  URL = 'azure://<TU_STORAGE_ACCOUNT>.blob.core.windows.net/raw-sales/'
  FILE_FORMAT = FF_CSV_GLOBAL_SALES;

-- ----------------------------------------------------------------------------
-- 3. NOTIFICATION INTEGRATION (Conexión con Azure Event Grid Queue)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE NOTIFICATION INTEGRATION INT_EVENT_GRID_SALES
  ENABLED = TRUE
  TYPE = QUEUE
  NOTIFICATION_PROVIDER = AZURE_STORAGE_QUEUE
  AZURE_STORAGE_QUEUE_PRIMARY_URI = 'https://<TU_STORAGE_ACCOUNT>.queue.core.windows.net/<TU_COLA_EVENTOS>'
  AZURE_TENANT_ID = '<TU_AZURE_TENANT_ID>';

DESC NOTIFICATION INTEGRATION INT_EVENT_GRID_SALES;

-- ----------------------------------------------------------------------------
-- 4. SNOWPIPE CON AUTO_INGEST (Ingesta serverless en tiempo real)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PIPE PIPE_INGESTA_AZURE_SALES
  AUTO_INGEST = TRUE
  INTEGRATION = 'INT_EVENT_GRID_SALES'
AS
COPY INTO DB_GLOBAL_SALES.BRONZE.RAW_VENTAS_GLOBAL (
  id_venta, fecha_orden, producto_categoria, cantidad, precio_unitario,
  total, region, cliente, pais, ciudad, es_venta, cancelada, archivo_origen
)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, METADATA$FILENAME
  FROM @STG_AZURE_ADLS_SALES
)
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_GLOBAL_SALES');

-- 5. Monitoreo de estado y consumo de créditos serverless de Snowpipe
SELECT SYSTEM$PIPE_STATUS('PIPE_INGESTA_AZURE_SALES');
