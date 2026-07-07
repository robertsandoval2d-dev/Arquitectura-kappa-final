def write_to_bronze(df, batch_id):
    """
    Guarda el micro-lote crudo en la capa Bronce de MongoDB.
    
    Args:
        df: DataFrame de PySpark con el micro-lote actual.
        batch_id: ID del micro-lote (epoch) generado por Spark Structured Streaming.
    """
    if df.isEmpty():
        return

    print(f"[{batch_id}] Escribiendo {df.count()} registros en la Capa Bronce...")
    
    # Escribimos en MongoDB usando modo append
    df.write \
        .format("mongodb") \
        .mode("append") \
        .option("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/tlc_data.bronze_taxi_trips") \
        .save()