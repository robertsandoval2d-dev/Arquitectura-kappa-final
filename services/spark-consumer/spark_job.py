from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

# Importamos el esquema específico de la capa Bronce
from schemas import bronze_taxi_trip_schema
from layers import write_to_bronze

def process_medallion_layers(df_batch, batch_id):
    """
    Orquestador de las capas Medallion por cada micro-lote.
    """
    # 1. TRANSICIÓN A BRONCE: Aplicamos el mega-esquema aquí.
    # El string JSON se convierte en columnas estructuradas en memoria.
    df_bronze = df_batch.withColumn("data", from_json(col("json_str"), bronze_taxi_trip_schema)) \
                        .select("data.*")
    
    # Se guardará en MongoDB con todas las columnas expandidas (BSON nativo).
    write_to_bronze(df_bronze, batch_id)
    
    # 2. CAPA PLATA (Próximamente)
    # Aquí cargaríamos el silver_schema y las reglas de negocio
    # df_silver = apply_silver_transformations(df_bronze)
    # write_to_silver_and_audit(df_silver, batch_id)

def main():
    print("Iniciando sesión de PySpark...")
    spark = SparkSession.builder.appName("TaxiDataStreaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print("Conectando a Kafka...")
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "taxi_trips") \
        .option("startingOffsets", "earliest") \
        .load()

    # --- LECTURA AGNÓSTICA ---
    # El lector principal no sabe nada de esquemas. 
    # Solo extrae el mensaje binario de Kafka y lo convierte a texto.
    df_raw = df_kafka.selectExpr("CAST(value AS STRING) as json_str")

    print("Iniciando flujo hacia las capas Medallion...")
    query = df_raw.writeStream \
        .foreachBatch(process_medallion_layers) \
        .option("checkpointLocation", "/tmp/spark-checkpoints") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()