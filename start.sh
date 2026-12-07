#!/bin/sh
set -eu

# Render sets PORT (often 10000). nginx listens there.
# Gunicorn and OpenWA use other ports so they do not collide with nginx.
PUBLIC_PORT="${PORT:-8080}"
ESSL_PORT="${ESSL_PORT:-10001}"
OPENWA_PORT="${OPENWA_PORT:-2785}"
START_OPENWA="${START_OPENWA:-true}"

if [ "$ESSL_PORT" = "$PUBLIC_PORT" ]; then
  if [ "$PUBLIC_PORT" = "10001" ]; then
    ESSL_PORT=10002
  else
    ESSL_PORT=10001
  fi
  echo "start.sh: ESSL_PORT collided with PORT; using ${ESSL_PORT}" >&2
fi

if [ "$OPENWA_PORT" = "$PUBLIC_PORT" ] || [ "$OPENWA_PORT" = "$ESSL_PORT" ]; then
  OPENWA_PORT=2786
  echo "start.sh: OPENWA_PORT collided; using ${OPENWA_PORT}" >&2
fi

mkdir -p /etc/nginx/conf.d
if [ "$START_OPENWA" = "true" ]; then
  cat > /etc/nginx/conf.d/default.conf <<EOF
server {
    listen ${PUBLIC_PORT};
    server_name _;
    client_max_body_size 50m;

    location /iclock {
        proxy_pass http://127.0.0.1:${ESSL_PORT};
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_read_timeout 120s;
        proxy_send_timeout 120s;
    }

    location = /health {
        proxy_pass http://127.0.0.1:${ESSL_PORT};
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
    }

    location / {
        proxy_pass http://127.0.0.1:${OPENWA_PORT};
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_set_header Upgrade \$http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_read_timeout 120s;
        proxy_send_timeout 120s;
    }
}
EOF
else
  cat > /etc/nginx/conf.d/default.conf <<EOF
server {
    listen ${PUBLIC_PORT};
    server_name _;
    client_max_body_size 50m;

    location / {
        proxy_pass http://127.0.0.1:${ESSL_PORT};
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_read_timeout 120s;
        proxy_send_timeout 120s;
    }
}
EOF
fi

cd /essl
/opt/essl-venv/bin/gunicorn --bind "0.0.0.0:${ESSL_PORT}" --workers 1 --threads 6 --timeout 120 proxy:app &
GUNICORN_PID=$!

nginx -g "daemon off;" &
NGINX_PID=$!

OPENWA_LOOP_PID=""
if [ "$START_OPENWA" = "true" ]; then
  openwa_loop() {
    while true; do
      echo "start.sh: starting OpenWA on ${OPENWA_PORT}" >&2
      (
        cd /app
        export PORT="${OPENWA_PORT}"
        export NODE_ENV=production
        export TZ=UTC
        export HOME=/app/data
        export XDG_CONFIG_HOME=/tmp/.config
        export XDG_CACHE_HOME=/tmp/.cache
        export LOG_LEVEL="${LOG_LEVEL:-info}"
        export ENABLE_SWAGGER="${ENABLE_SWAGGER:-true}"
        export ENGINE_TYPE=baileys
        export AUTO_START_SESSIONS=true
        export DATABASE_TYPE=sqlite
        export DATABASE_SYNCHRONIZE=true
        export SESSION_DATA_PATH=/app/data/sessions
        export STORAGE_TYPE=local
        export STORAGE_LOCAL_PATH=/app/data/media
        export PLUGINS_DIR=/app/data/plugins
        exec dumb-init -- /usr/local/bin/docker-entrypoint.sh node dist/main
      ) &
      echo $! > /tmp/openwa.pid
      wait "$(cat /tmp/openwa.pid)" || true
      echo "start.sh: OpenWA stopped; starting again in 5s" >&2
      sleep 5
    done
  }
  openwa_loop &
  OPENWA_LOOP_PID=$!
fi

stop_children() {
  trap '' TERM INT
  if [ -n "$OPENWA_LOOP_PID" ]; then
    kill -TERM "$OPENWA_LOOP_PID" 2>/dev/null || true
  fi
  if [ -f /tmp/openwa.pid ]; then
    kill -TERM "$(cat /tmp/openwa.pid)" 2>/dev/null || true
  fi
  kill -TERM "$GUNICORN_PID" 2>/dev/null || true
  wait "$GUNICORN_PID" 2>/dev/null || true
  kill -TERM "$NGINX_PID" 2>/dev/null || true
  wait "$NGINX_PID" 2>/dev/null || true
}

trap 'echo "start.sh: stopping" >&2; stop_children; exit 0' TERM INT

status=0
wait "$NGINX_PID" || status=$?
echo "start.sh: nginx exited (${status})" >&2
stop_children
exit "$status"
