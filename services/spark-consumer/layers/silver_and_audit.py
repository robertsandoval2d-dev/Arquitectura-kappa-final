from pyspark.sql.functions import col, when, to_timestamp, lit, struct

def process_silver_layer(df_bronze, batch_id):
    """
    Aplica reglas de calidad de datos, transformaciones y enruta los registros.
    """
    print(f"[{batch_id}] Procesando Capa Plata (Limpieza y Reglas de Calidad)...")

    # 1. CASTEO ESTRICTO (Transformaciones técnicas)
    # Convertimos los Strings a Timestamps e Integers reales para MongoDB.
    df_transformed = df_bronze \
        .withColumn("pickup_datetime_ts", to_timestamp(col("pickup_datetime"))) \
        .withColumn("dropoff_datetime_ts", to_timestamp(col("dropoff_datetime"))) \
        .withColumn("PULocationID_int", col("PULocationID").cast("int")) \
        .withColumn("DOLocationID_int", col("DOLocationID").cast("int"))

    # 2. REGLAS DE NEGOCIO Y CALIDAD DE DATOS (Data Quality)
    # Evaluamos condiciones imposibles o datos corruptos.
    df_validated = df_transformed.withColumn(
        "rejection_reason",
        when(col("pickup_datetime_ts").isNull(), lit("Falta fecha de inicio (pickup)"))
        .when(col("PULocationID_int").isNull() & col("DOLocationID_int").isNull(), lit("Ambas ubicaciones nulas"))
        .when((col("total_amount") < 0) | (col("fare_amount") < 0), lit("Tarifas negativas detectadas"))
        .when(col("pickup_datetime_ts") > col("dropoff_datetime_ts"), lit("Viaje termina antes de iniciar"))
        .otherwise(lit("VALID")) # Si pasa todas las reglas, es válido
    )

    # 3. ENRUTAMIENTO (Branching)
    
    # --- RAMA A: DATOS LIMPIOS (Silver) ---
    df_valid = df_validated.filter(col("rejection_reason") == "VALID") \
        .drop("rejection_reason") # Quitamos la bandera interna
    
    # Guardar datos válidos en la colección Silver
    df_valid.write \
        .format("mongodb") \
        .option("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/tlc_data") \
        .option("spark.mongodb.write.collection", "silver_taxi_trips") \
        .option("spark.mongodb.write.operationType", "insert") \
        .mode("append") \
        .save()

    # --- RAMA B: DEAD LETTER QUEUE (Rechazos) ---
    df_rejected = df_validated.filter(col("rejection_reason") != "VALID")
    
    # Si hay registros malos en este micro-lote, los procesamos
    if df_rejected.count() > 0:
        # Anidamos el motivo de rechazo en un objeto estructurado _dq_audit
        df_rejected_final = df_rejected.withColumn(
            "_dq_audit", 
            struct(
                col("rejection_reason"),
                lit("silver_validation").alias("failed_at_layer")
            )
        ).drop("rejection_reason") # Limpiamos la columna temporal
        
        # Guardamos en la colección de cuarentena
        df_rejected_final.write \
            .format("mongodb") \
            .option("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/tlc_data") \
            .option("spark.mongodb.write.collection", "audit_rejected") \
            .option("spark.mongodb.write.operationType", "insert") \
            .mode("append") \
            .save()
        
        print(f"[{batch_id}] ALERTA: {df_rejected.count()} registros enviados a audit_rejected.")