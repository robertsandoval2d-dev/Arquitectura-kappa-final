# Imagen base ligera y reciente
FROM python:3.12-slim

# Salida de logs sin buffer y sin .pyc
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Instalar dependencias primero (mejor uso de cache de capas)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copiar el código de la aplicación (actualizado con el nuevo generador)
COPY config.py parquet_generator.py producer.py ./
# Copiamos explícitamente el módulo de auditoría
COPY auditing/ ./auditing/

# Crear el directorio para los parquets y ajustar permisos
RUN mkdir -p data && \
    useradd --create-home --uid 1000 appuser && \
    chown -R appuser:appuser /app

# Ejecutar como usuario no root
USER appuser

CMD ["python", "producer.py"]