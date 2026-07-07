from pyspark.sql.types import (
    StructType, 
    StructField, 
    StringType, 
    TimestampType,
    IntegerType
)

# Bloque de auditoría de Calidad de Datos (Data Quality)
# Se inyecta solo en los registros que fallan las reglas de negocio.
dq_audit_schema = StructType([
    StructField("rejection_reason", StringType(), True),
    StructField("failed_at_layer", StringType(), True)
])

# (No necesitas reescribir todo el mega-esquema aquí si vas a inferirlo
# dinámicamente durante el casteo, pero es buena práctica tener el bloque DQ).