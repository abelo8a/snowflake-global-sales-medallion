# 📊 Global Sales Analytics Dashboard (Power BI + Snowflake)

Interactive Business Intelligence report built in **Power BI Desktop** connected directly to the curated Silver layer (`DB_GLOBAL_SALES.SILVER.VENTAS_GLOBAL_LIMPIAS`) in **Snowflake**.

Reporte interactivo de Business Intelligence desarrollado en **Power BI Desktop** conectado directamente a la capa curada Silver (`DB_GLOBAL_SALES.SILVER.VENTAS_GLOBAL_LIMPIAS`) en **Snowflake**.

---

## 🏗️ Data Model & Architecture / Modelo de Datos y Arquitectura

* **Connection Mode / Modo de Conexión:** Import Mode from Snowflake (`COMPUTE_WH`) / Modo Importación desde Snowflake (`COMPUTE_WH`).
* **Power Query Optimization / Optimización en Power Query:** Removed ingestion audit metadata (`ARCHIVO_ORIGEN`, `FECHA_INGESTA_BRONZE`) and standardized regional labels (`Japón (APAC)`, `Estados Unidos (NA)`, `México (LATAM)`, `España (EMEA)`) / Eliminación de metadatos de auditoría (`ARCHIVO_ORIGEN`, `FECHA_INGESTA_BRONZE`) y estandarización de etiquetas regionales.
* **Star Schema / Esquema Estrella:**
  * **Fact Table / Tabla de Hechos:** `VENTAS_GLOBAL_LIMPIAS` (Transactional granularity / Granularidad transaccional).
  * **Date Dimension / Dimensión Fecha:** `Dim_Calendario` generated via `CALENDARAUTO()` and linked (`1:*`) to `FECHA_ORDEN` / generada con `CALENDARAUTO()` y relacionada (`1:*`) con `FECHA_ORDEN`.
  * **Measures Table / Tabla de Medidas:** Centralized `_Measures` table structured into 5 Display Folders / Tabla centralizada `_Measures` organizada en 5 carpetas.

👉 **[View complete DAX Measures Catalog / Ver catálogo completo de medidas DAX](dax_measures.md)**

---

## 🖥️ Report Pages / Páginas del Reporte

### 1. Executive Overview / Resumen Ejecutivo
* **KPI Cards / Tarjetas KPI:** Net Sales / Ventas Netas (`$490.99K`), Units Sold / Unidades Vendidas (`1,055`), Valid Orders / Órdenes Válidas (`361`), Average Order Value / Ticket Promedio (`$1.36K`), and Cancellation Rate / Tasa de Cancelación (`37.62%`).
* **Visuals / Visualizaciones:** Monthly sales trend vs. prior month, geographic distribution map, net sales by category, and regional comparison of Net Sales vs. Cancelled Revenue / Tendencia mensual de ventas vs. mes anterior, mapa de distribución geográfica, ventas netas por categoría y comparativa regional de Ventas Netas vs. Monto Cancelado.

![Executive Overview](../images/powerbi_executive_overview.png)

### 2. Customer & Order Operations / Clientes y Operaciones
* **KPI Cards / Tarjetas KPI:** Active Customers / Clientes Activos (`16`), Avg Revenue per Customer / Venta Promedio por Cliente (`$30.69K`), Avg Unit Price / Precio Unitario Promedio (`$480.44`), and Cancelled Amount / Monto Cancelado (`$516.14K`).
* **Visuals / Visualizaciones:** Top 10 Customers ranking, Customer Segmentation Scatter Plot (Order Frequency vs. Net Sales), Order Status Donut Chart, and Drill-Down Matrix (`PAIS` > `CIUDAD` > `PRODUCTO_CATEGORIA`) with conditional formatting / Ranking Top 10 Clientes, gráfico de dispersión de segmentación de clientes (Frecuencia vs. Ventas Netas), gráfico de anillos por estado de orden y matriz jerárquica con formato condicional.

![Customer & Operations](../images/powerbi_customer_operations.png)
