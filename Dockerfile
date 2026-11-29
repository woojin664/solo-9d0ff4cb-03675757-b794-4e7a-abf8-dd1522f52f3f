FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./
COPY templates ./templates
COPY static ./static

EXPOSE 5000

# 抓取线程在容器内访问自身的指标地址
ENV SCRAPE_URL=http://127.0.0.1:5000/metrics
CMD ["python", "app.py"]
