import os
import time
from pathlib import Path
from typing import Iterator
import pandas as pd
import pyarrow.parquet as pq

class ParquetEventGenerator:
    """Lee un archivo Parquet específico por lotes, detecta su tipo y lo normaliza."""

    def __init__(self, file_path: str, interval_seconds: float = 1.0) -> None:
        self._file_path = Path(file_path)
        self._interval_seconds = interval_seconds
        self._taxi_type = self._detect_taxi_type(self._file_path.name)

    def _detect_taxi_type(self, filename: str) -> str:
        name = filename.lower()
        if "yellow" in name: return "yellow"
        if "green" in name: return "green"
        if "fhvhv" in name: return "fhvhv"
        if "fhv" in name: return "fhv"
        return "unknown"

    def _normalize_event(self, event: dict, taxi_type: str) -> dict:
        normalized = event.copy()
        normalized["taxi_type"] = taxi_type

        if taxi_type == "yellow":
            normalized["pickup_datetime"] = event.get("tpep_pickup_datetime")
            normalized["dropoff_datetime"] = event.get("tpep_dropoff_datetime")
        elif taxi_type == "green":
            normalized["pickup_datetime"] = event.get("lpep_pickup_datetime")
            normalized["dropoff_datetime"] = event.get("lpep_dropoff_datetime")
        elif taxi_type in ["fhv", "fhvhv"]:
            normalized["pickup_datetime"] = event.get("pickup_datetime")
            normalized["dropoff_datetime"] = event.get("dropOff_datetime")
            normalized["PULocationID"] = event.get("PULocationID") or event.get("PUlocationID")
            normalized["DOLocationID"] = event.get("DOLocationID") or event.get("DOlocationID")

        for key, val in normalized.items():
            if pd.notnull(val) and isinstance(val, pd.Timestamp):
                normalized[key] = val.isoformat()
            elif pd.isnull(val):
                normalized[key] = None

        return normalized

    def stream(self) -> Iterator[dict]:
        if not self._file_path.exists():
            print(f"Error: No se encontró el archivo {self._file_path}")
            return

        print(f"\n--- Iniciando streaming concurrente de: {self._file_path.name} ({self._taxi_type.upper()}) ---")
        
        parquet_file = pq.ParquetFile(self._file_path)
        for batch in parquet_file.iter_batches(batch_size=5000):
            df_chunk = batch.to_pandas()
            
            for _, row in df_chunk.iterrows():
                raw_event = row.to_dict()
                normalized_event = self._normalize_event(raw_event, self._taxi_type)
                yield normalized_event

                if self._interval_seconds > 0:
                    time.sleep(self._interval_seconds)