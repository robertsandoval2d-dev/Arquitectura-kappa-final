from pyspark.sql.types import (
    StructType, 
    StructField, 
    StringType, 
    DoubleType
)

# 1. Esquema de auditoría inyectado por el Productor
audit_schema = StructType([
    StructField("ingestion_time", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("producer_version", StringType(), True)
])

# 2. MEGA-ESQUEMA BRONCE (Superconjunto de Yellow, Green, FHV y FHVHV)
bronze_taxi_trip_schema = StructType([
    # --- Identificadores Core y Auditoría ---
    StructField("taxi_type", StringType(), True),
    StructField("_audit", audit_schema, True),

    # --- Tiempos y Fechas (Se mantienen como String en Bronce) ---
    StructField("pickup_datetime", StringType(), True),
    StructField("dropoff_datetime", StringType(), True),
    StructField("request_datetime", StringType(), True),   # Exclusivo FHVHV
    StructField("on_scene_datetime", StringType(), True),  # Exclusivo FHVHV

    # --- Ubicaciones (IDs espaciales) ---
    StructField("PULocationID", StringType(), True),
    StructField("DOLocationID", StringType(), True),

    # --- Metadatos Operativos y Banderas ---
    StructField("VendorID", StringType(), True),
    StructField("RatecodeID", StringType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("payment_type", StringType(), True),
    StructField("dispatching_base_num", StringType(), True), # FHV / FHVHV
    StructField("Affiliated_base_number", StringType(), True), # FHV
    StructField("SR_Flag", StringType(), True),              # FHV
    StructField("hvfhs_license_num", StringType(), True),    # FHVHV
    StructField("originating_base_num", StringType(), True), # FHVHV

    # --- Métricas del Viaje ---
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("trip_miles", DoubleType(), True),           # FHVHV usa "miles" en vez de "distance"
    StructField("trip_time", DoubleType(), True),            # FHVHV

    # --- Finanzas, Tarifas y Propinas (Yellow & Green) ---
    StructField("fare_amount", DoubleType(), True),
    StructField("extra", DoubleType(), True),
    StructField("mta_tax", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("tolls_amount", DoubleType(), True),
    StructField("improvement_surcharge", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("congestion_surcharge", DoubleType(), True),
    StructField("airport_fee", DoubleType(), True),
    StructField("cbd_congestion_fee", DoubleType(), True),

    # --- Finanzas Desglosadas (FHVHV) ---
    StructField("base_passenger_fare", DoubleType(), True),
    StructField("tolls", DoubleType(), True),
    StructField("bcf", DoubleType(), True),
    StructField("sales_tax", DoubleType(), True),
    StructField("tips", DoubleType(), True),
    StructField("driver_pay", DoubleType(), True),

    # --- Banderas de Accesibilidad y Carpooling (FHVHV) ---
    StructField("shared_request_flag", StringType(), True),
    StructField("shared_match_flag", StringType(), True),
    StructField("access_a_ride_flag", StringType(), True),
    StructField("wav_request_flag", StringType(), True),
    StructField("wav_match_flag", StringType(), True)

])