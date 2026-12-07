# One image for Render: OpenWA and the ESSL proxy share this container.
# Local Compose sets START_OPENWA=false and runs OpenWA as its own service.
FROM ghcr.io/rmyndharis/openwa:latest

USER root

RUN apt-get update \
  && apt-get install -y --no-install-recommends python3 python3-venv nginx ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && python3 -m venv /opt/essl-venv \
  && rm -f /etc/nginx/sites-enabled/default

COPY requirements.txt /essl/requirements.txt
RUN /opt/essl-venv/bin/pip install --no-cache-dir -r /essl/requirements.txt

COPY proxy.py /essl/proxy.py
COPY start.sh /start.sh
RUN chmod +x /start.sh

ENV START_OPENWA=true

WORKDIR /app

# The OpenWA image wraps every command in an entrypoint that drops to the
# openwa user. This script must stay root so it can write the nginx config.
USER root
ENTRYPOINT ["/start.sh"]
