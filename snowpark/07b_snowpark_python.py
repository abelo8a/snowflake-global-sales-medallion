import snowflake.snowpark as snowpark
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import col, sum as sum_, count, when, lit, dense_rank
from snowflake.snowpark.window import Window

def main(session: snowpark.Session):
    # 1. Leer la tabla limpia de SILVER como DataFrame distribuido (Lazy Evaluation)
    df_ventas = session.table("DB_GLOBAL_SALES.SILVER.VENTAS_GLOBAL_LIMPIAS")
    
    # 2. Filtrar únicamente ventas efectivas (es_venta = True y cancelada = False)
    df_efectivas = df_ventas.filter(
        (col("ES_VENTA") == True) & (col("CANCELADA") == False)
    )
    
    # 3. Definir ventana para rankear clientes dentro de cada país por ingresos netos
    ventana_pais = Window.partition_by("PAIS").order_by(col("INGRESOS_NETOS").desc())
    
    # 4. Agregar métricas por cliente/país, segmentar por nivel y asignar ranking
    df_analisis_clientes = (
        df_efectivas
        .group_by("PAIS", "REGION", "CLIENTE")
        .agg(
            count("ID_VENTA").alias("ORDENES_EFECTIVAS"),
            sum_("CANTIDAD").alias("UNIDADES_COMPRADAS"),
            sum_("TOTAL_VENTA").alias("INGRESOS_NETOS")
        )
        .with_column(
            "TIER_CLIENTE",
            when(col("INGRESOS_NETOS") >= 5000, lit("Enterprise"))
            .when(col("INGRESOS_NETOS") >= 1500, lit("Mid-Market"))
            .otherwise(lit("SMB"))
        )
        .with_column("RANKING_PAIS", dense_rank().over(ventana_pais))
        .sort(col("INGRESOS_NETOS").desc())
    )
    
    # 5. Materializar el resultado en la capa GOLD
    df_analisis_clientes.write.mode("overwrite").save_as_table(
        "DB_GLOBAL_SALES.GOLD.ANALISIS_CLIENTES_GLOBAL_PY"
    )
    
    return df_analisis_clientes

# --- Ejecución directa en Snowsight Workspaces ---
session = get_active_session()
resultado = main(session)
resultado.show(20)


