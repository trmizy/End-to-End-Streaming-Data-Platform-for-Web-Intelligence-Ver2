FROM python:3.11-slim

WORKDIR /app

# Cài dependencies trước (cache layer tốt hơn)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY crawler.py .

# Không chạy với quyền root
RUN useradd -m crawler
USER crawler

CMD ["python", "-u", "crawler.py"]
