-- ============================================================================
-- MÓDULO 13: SECURE DATA SHARING (COMPARTICIÓN DE DATOS SIN COPIAS)
-- Objetivo: Crear un objeto SHARE en la capa GOLD para exponer KPIs financieros
-- a socios externos en tiempo real sin duplicar almacenamiento.
-- ============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE WH_PRACTICA_ETL;
USE DATABASE DB_GLOBAL_SALES;

-- 1. Crear un objeto SHARE saliente (Outbound Share)
CREATE OR REPLACE SHARE SHARE_KPIS_VENTAS_GLOBALES
  COMMENT = 'Compartición segura de KPIs financieros de capa GOLD para socios externos';

-- 2. Otorgar permisos de uso sobre la base de datos y el esquema GOLD al Share
GRANT USAGE ON DATABASE DB_GLOBAL_SALES TO SHARE SHARE_KPIS_VENTAS_GLOBALES;
GRANT USAGE ON SCHEMA DB_GLOBAL_SALES.GOLD TO SHARE SHARE_KPIS_VENTAS_GLOBALES;

-- 3. Crear una SECURE VIEW específica para el socio (exponiendo solo datos agregados)
-- Nota: Snowflake bloquea compartir vistas normales; deben ser SECURE VIEW.
CREATE OR REPLACE SECURE VIEW GOLD.VW_SECURE_PARTNER_KPIS AS
SELECT 
    region,
    pais,
    total_registros,
    ventas_netas,
    tasa_cancelacion_pct
FROM GOLD.VW_KPIS_FINANCIEROS_PAIS;

-- 4. Agregar la Secure View al Share
GRANT SELECT ON VIEW DB_GLOBAL_SALES.GOLD.VW_SECURE_PARTNER_KPIS 
TO SHARE SHARE_KPIS_VENTAS_GLOBALES;

-- 5. Auditar qué objetos exactamente tiene expuestos el Share (Verificación de seguridad)
SHOW GRANTS TO SHARE SHARE_KPIS_VENTAS_GLOBALES;

-- 6. (Referencia de producción) Cómo se vincula a una cuenta externa real:
-- ALTER SHARE SHARE_KPIS_VENTAS_GLOBALES ADD ACCOUNTS = <ORGNAME.CONSUMER_ACCOUNT>;
-- Nota: Si el socio externo está en otra nube/región (ej. tú en AWS y él en Azure),
-- se utiliza Data Replication + Auto-Fulfillment antes de compartir.
