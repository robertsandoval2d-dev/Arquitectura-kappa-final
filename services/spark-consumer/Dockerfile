FROM python:3.10-bookworm

# Instalar Java 17 (La versión más estable para Spark 3.5)
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless && \
    rm -rf /var/lib/apt/lists/*

# Instalar PySpark
RUN pip install --no-cache-dir pyspark==3.5.0

# Configurar el directorio de trabajo
WORKDIR /app

# Ejecutar el script de arranque
CMD ["/bin/bash", "/app/start_job.sh"]