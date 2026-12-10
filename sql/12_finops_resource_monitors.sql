-- ============================================================================
-- MÓDULO 12: GOBERNANZA FINOPS CON RESOURCE MONITORS
-- Objetivo: Configurar un cortacircuitos financiero con alertas escalonadas
-- y suspensión automática para proteger el presupuesto de créditos.
-- ============================================================================

-- 1. Solo ACCOUNTADMIN puede crear y asignar Resource Monitors
USE ROLE ACCOUNTADMIN;

-- 2. Crear un Resource Monitor mensual de 50 créditos con 3 niveles de acción
CREATE OR REPLACE RESOURCE MONITOR RM_PRACTICA_ETL_MENSUAL
  WITH 
    CREDIT_QUOTA = 50               -- Presupuesto máximo de 50 créditos por ciclo
    FREQUENCY = MONTHLY             -- Se reinicia automáticamente cada mes
    START_TIMESTAMP = IMMEDIATELY   -- Entra en vigor en este instante
  TRIGGERS 
    ON 75 PERCENT DO NOTIFY             -- Al 75% (37.5 créditos): Envía alerta preventiva
    ON 90 PERCENT DO SUSPEND            -- Al 90% (45.0 créditos): Permite terminar consultas actuales y apaga el WH
    ON 100 PERCENT DO SUSPEND_IMMEDIATE;-- Al 100% (50.0 créditos): Cancela consultas activas y apaga al instante

-- 3. Vincular el Resource Monitor directamente a nuestro Virtual Warehouse
ALTER WAREHOUSE WH_PRACTICA_ETL 
SET RESOURCE_MONITOR = RM_PRACTICA_ETL_MENSUAL;

-- 4. Verificar la configuración y el consumo actual del monitor
SHOW RESOURCE MONITORS LIKE 'RM_PRACTICA_ETL_MENSUAL';

-- 5. Confirmar en las propiedades del Warehouse que quedó protegido
SHOW WAREHOUSES LIKE 'WH_PRACTICA_ETL';
