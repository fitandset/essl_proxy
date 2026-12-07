FROM python:3.12-slim-bookworm

RUN apt-get update \
  && apt-get install -y --no-install-recommends nginx ca-certificates \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proxy.py .
COPY start.sh /start.sh
RUN chmod +x /start.sh \
  && rm -f /etc/nginx/sites-enabled/default

EXPOSE 8080

CMD ["/start.sh"]
