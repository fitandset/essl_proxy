#!/bin/sh
set -eu

# Render sets PORT (often 10000) — nginx must listen there.
# Gunicorn must use a different internal port or it collides with nginx.
PUBLIC_PORT="${PORT:-8080}"
ESSL_PORT="${ESSL_PORT:-10001}"

if [ "$ESSL_PORT" = "$PUBLIC_PORT" ]; then
  if [ "$PUBLIC_PORT" = "10001" ]; then
    ESSL_PORT=10002
  else
    ESSL_PORT=10001
  fi
  echo "start.sh: ESSL_PORT collided with PORT; using ${ESSL_PORT}" >&2
fi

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

gunicorn --bind "0.0.0.0:${ESSL_PORT}" --workers 1 --threads 6 --timeout 120 proxy:app &
GUNICORN_PID=$!

nginx -g "daemon off;" &
NGINX_PID=$!

stop_children() {
  trap '' TERM INT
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
