FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.py validation.py db.py dead_letter.py consumer.py ./

# Carpeta para eventos inválidos (dead-letter), montada como volumen en compose
RUN mkdir -p /app/dead_letter

RUN useradd --create-home --uid 1000 appuser \
    && chown -R appuser:appuser /app
USER appuser

CMD ["python", "consumer.py"]