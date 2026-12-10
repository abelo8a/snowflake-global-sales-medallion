import os
from datetime import datetime, timezone
from pyspark.sql import Row
import snowflake.connector

# 1. Crear y transformar el DataFrame en PySpark (Databricks)
datos_lakehouse = [
    Row(ID_VENTA="VTA-DBX-01", PAIS="Mexico", REGION="Región-Mx", PRODUCTO="Databricks Lakehouse License", CANTIDAD=2, MONTO_TOTAL=4500.00),
    Row(ID_VENTA="VTA-DBX-02", PAIS="USA", REGION="Región-Us", PRODUCTO="Delta Live Tables Addon", CANTIDAD=1, MONTO_TOTAL=6200.00),
    Row(ID_VENTA="VTA-DBX-03", PAIS="Japan", REGION="Región-Jp", PRODUCTO="Unity Catalog Enterprise", CANTIDAD=3, MONTO_TOTAL=5100.00),
    Row(ID_VENTA="VTA-DBX-04", PAIS="Spain", REGION="Región-Es", PRODUCTO="MLflow Governance Pack", CANTIDAD=1, MONTO_TOTAL=2800.00)
]

df_spark = spark.createDataFrame(datos_lakehouse)
fecha_ingesta = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
filas_para_snowflake = [
    (row["ID_VENTA"], row["PAIS"], row["REGION"], row["PRODUCTO"], row["CANTIDAD"], row["MONTO_TOTAL"], fecha_ingesta)
    for row in df_spark.collect()
]

# 2. Conexión segura usando variables de entorno o Databricks Secrets
conn = snowflake.connector.connect(
    account=os.getenv("SNOWFLAKE_ACCOUNT", "<TU_ORGNAME-TU_ACCOUNTNAME>"),
    user=os.getenv("SNOWFLAKE_USER", "<TU_USUARIO_SNOWFLAKE>"),
    password=os.getenv("SNOWFLAKE_PASSWORD", "<TU_PASSWORD_SNOWFLAKE>"),
    warehouse="WH_PRACTICA_ETL",
    database="DB_GLOBAL_SALES",
    schema="BRONZE",
    role="ACCOUNTADMIN"
)

try:
    cursor = conn.cursor()
    cursor.execute("""
        CREATE OR REPLACE TABLE DB_GLOBAL_SALES.BRONZE.RAW_VENTAS_DATABRICKS (
            ID_VENTA STRING,
            PAIS STRING,
            REGION STRING,
            PRODUCTO STRING,
            CANTIDAD NUMBER(10,0),
            MONTO_TOTAL NUMBER(12,2),
            FECHA_CARGA_DBX TIMESTAMP_NTZ
        )
    """)
    sql_insert = """
        INSERT INTO DB_GLOBAL_SALES.BRONZE.RAW_VENTAS_DATABRICKS
        (ID_VENTA, PAIS, REGION, PRODUCTO, CANTIDAD, MONTO_TOTAL, FECHA_CARGA_DBX)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """
    cursor.executemany(sql_insert, filas_para_snowflake)
    conn.commit()
    print(f"¡Éxito! Se cargaron {cursor.rowcount} filas desde Databricks hacia Snowflake.")
finally:
    cursor.close()
    conn.close()
