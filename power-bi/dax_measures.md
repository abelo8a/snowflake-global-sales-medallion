# 📐 DAX Measures Catalog (`_Measures`)

Complete reference of all DAX measures implemented in `global_sales_report.pbix`, organized by Display Folder.

---

## 📁 `01. KPIs Principales`

```dax
Ventas Netas = 
CALCULATE(
    SUM(VENTAS_GLOBAL_LIMPIAS[TOTAL_VENTA]),
    VENTAS_GLOBAL_LIMPIAS[ES_VENTA] = TRUE(),
    VENTAS_GLOBAL_LIMPIAS[CANCELADA] = FALSE()
)

Unidades Vendidas = 
CALCULATE(
    SUM(VENTAS_GLOBAL_LIMPIAS[CANTIDAD]),
    VENTAS_GLOBAL_LIMPIAS[ES_VENTA] = TRUE(),
    VENTAS_GLOBAL_LIMPIAS[CANCELADA] = FALSE()
)

Total Órdenes Válidas = 
CALCULATE(
    DISTINCTCOUNT(VENTAS_GLOBAL_LIMPIAS[ID_VENTA]),
    VENTAS_GLOBAL_LIMPIAS[ES_VENTA] = TRUE(),
    VENTAS_GLOBAL_LIMPIAS[CANCELADA] = FALSE()
)

Total Órdenes Registradas = 
DISTINCTCOUNT(VENTAS_GLOBAL_LIMPIAS[ID_VENTA])

Ticket Promedio = 
DIVIDE([Ventas Netas], [Total Órdenes Válidas], 0)
```

---

## 📁 `02. Participación y Ranking`

```dax
% Participación Ventas Categoría = 
DIVIDE(
    [Ventas Netas],
    CALCULATE([Ventas Netas], ALL(VENTAS_GLOBAL_LIMPIAS[PRODUCTO_CATEGORIA])),
    0
)

% Participación Ventas País = 
DIVIDE(
    [Ventas Netas],
    CALCULATE([Ventas Netas], ALL(VENTAS_GLOBAL_LIMPIAS[PAIS])),
    0
)

Ranking Categoría = 
RANKX(
    ALL(VENTAS_GLOBAL_LIMPIAS[PRODUCTO_CATEGORIA]),
    [Ventas Netas],
    ,
    DESC,
    DENSE
)
```

---

## 📁 `03. Clientes y Precios`

```dax
Clientes Activos = 
CALCULATE(
    DISTINCTCOUNT(VENTAS_GLOBAL_LIMPIAS[CLIENTE]),
    VENTAS_GLOBAL_LIMPIAS[ES_VENTA] = TRUE(),
    VENTAS_GLOBAL_LIMPIAS[CANCELADA] = FALSE()
)

Venta Promedio por Cliente = 
DIVIDE([Ventas Netas], [Clientes Activos], 0)

Precio Unitario Promedio = 
CALCULATE(
    AVERAGE(VENTAS_GLOBAL_LIMPIAS[PRECIO_UNITARIO]),
    VENTAS_GLOBAL_LIMPIAS[ES_VENTA] = TRUE(),
    VENTAS_GLOBAL_LIMPIAS[CANCELADA] = FALSE()
)
```

---

## 📁 `04. Inteligencia de Tiempo`

```dax
Ventas Año Anterior = 
CALCULATE(
    [Ventas Netas],
    SAMEPERIODLASTYEAR(Dim_Calendario[Date])
)

Crecimiento YoY % = 
DIVIDE([Ventas Netas] - [Ventas Año Anterior], [Ventas Año Anterior], 0)

Ventas Acumuladas Año (YTD) = 
TOTALYTD([Ventas Netas], Dim_Calendario[Date])

Ventas Mes Anterior = 
CALCULATE(
    [Ventas Netas],
    DATEADD(Dim_Calendario[Date], -1, MONTH)
)

Crecimiento MoM % = 
DIVIDE([Ventas Netas] - [Ventas Mes Anterior], [Ventas Mes Anterior], 0)
```

---

## 📁 `05. Cancelaciones`

```dax
Monto Cancelado = 
CALCULATE(
    SUM(VENTAS_GLOBAL_LIMPIAS[TOTAL_VENTA]),
    VENTAS_GLOBAL_LIMPIAS[CANCELADA] = TRUE()
)

% Tasa Cancelación = 
DIVIDE(
    CALCULATE(DISTINCTCOUNT(VENTAS_GLOBAL_LIMPIAS[ID_VENTA]), VENTAS_GLOBAL_LIMPIAS[CANCELADA] = TRUE()),
    DISTINCTCOUNT(VENTAS_GLOBAL_LIMPIAS[ID_VENTA]),
    0
)
```

---

## 📅 Date Dimension (`Dim_Calendario`)

```dax
Dim_Calendario = 
ADDCOLUMNS (
    CALENDARAUTO(),
    "Año", YEAR ( [Date] ),
    "Mes Num", MONTH ( [Date] ),
    "Mes", FORMAT ( [Date], "mmmm" ),
    "Trimestre", "T" & QUARTER ( [Date] ),
    "Año-Mes", FORMAT ( [Date], "yyyy-MM" )
)
```
