"""
Módulo de esquemas de la Arquitectura Medallion para el consumidor Spark.
Expone los esquemas estructurados para cada capa de procesamiento.
"""

# Importamos los esquemas específicos de la capa Bronce
from .bronze_schemas import (
    bronze_taxi_trip_schema,
    audit_schema
)

# En el futuro importarás aquí los esquemas de Plata y Oro:
# from .silver_schemas import silver_taxi_trip_schema
# from .gold_schemas import dim_location_schema, fact_trip_schema

__all__ = [
    "bronze_taxi_trip_schema",
    "audit_schema"
]