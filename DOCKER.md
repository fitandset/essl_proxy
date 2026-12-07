# Local Docker (ESSL + OpenWA)

Test on your PC. Do not point live `essl.fitandset.com` at this until you have tested.

## What you get

| URL | App |
|-----|-----|
| http://localhost:8080/iclock/... | ESSL device proxy |
| http://localhost:2785 | OpenWA dashboard and API |
| http://localhost:2785/api/docs | OpenWA API docs |

OpenWA uses the published image `ghcr.io/rmyndharis/openwa` with `ENGINE_TYPE=baileys`. Session data stays in `openwa-data/` on this machine. It does not use the old Bailey login.

## Run

1. Docker Desktop is running.
2. From this folder (`essl_proxy`):

```bash
docker compose up --build
```

3. Open http://localhost:2785 and link a dedicated gym number (WhatsApp → Linked Devices → scan the QR).
4. The first boot writes an admin API key to `openwa-data/.api-key`. Read that file and use it as the `X-API-Key` header.

```bash
curl -X POST http://localhost:2785/api/sessions/SESSION_ID/messages/send-text -H "Content-Type: application/json" -H "X-API-Key: YOUR_API_KEY" -d "{\"chatId\":\"91xxxxxxxxxx@c.us\",\"text\":\"Hello\"}"
```

Create the session in the dashboard first. `SESSION_ID` is the id OpenWA shows for it.

## Render (one service)

The image starts the door proxy and OpenWA in the same container. Leave Render’s `PORT` as-is. Set `ESSL_PORT` to `10001` if you set it at all.

On the public address:

| Path | App |
|------|-----|
| `/iclock/...` | Door proxy |
| `/health` | Door proxy health check |
| `/` and `/api/...` | OpenWA |

`OPENWA_BASE_URL` is that public address, with no port and no path. The first boot writes the API key to `/app/data/.api-key` inside the container. There is no disk yet, so a deploy clears the WhatsApp login and that key. Scan the QR again and copy the new key.

Local Compose still runs OpenWA as its own container and sets `START_OPENWA=false` on the door proxy.
