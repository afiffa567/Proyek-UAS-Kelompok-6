# Image untuk menjalankan notebook (Extract/Transform/Load/Benchmark) maupun
# worker produksi, lengkap dengan dependensi yang dibutuhkan (pika, psycopg2,
# rapidfuzz, APScheduler, JupyterLab).

FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/ ./common/
COPY notebooks/ ./notebooks/
COPY db/ ./db/

# Jalankan JupyterLab secara default supaya notebook bisa dibuka & dieksekusi
# manual dari browser (http://localhost:8888). Worker produksi sesungguhnya
# cukup dijalankan dengan `python -m common.pipeline` atau dipanggil dari
# notebook masing-masing.
EXPOSE 8888
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--NotebookApp.token=''"]
