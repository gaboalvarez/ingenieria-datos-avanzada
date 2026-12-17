FROM apache/airflow:3.4.1

# Cambiamos al usuario airflow antes de instalar dependencias de Python
USER airflow

# Copiamos el listado de librerías
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

# Instalamos las librerías sin guardar caché para mantener la imagen más liviana
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt