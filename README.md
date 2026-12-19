# StreamXBot (StreamGO)

Minimal Go server for streaming music from Telegram with MongoDB metadata and built-in Listen Together (Jam).  
Forked from [StreamXProject/StreamXBot](https://github.com/StreamXProject/StreamXBot) for [shadowskytech/StreamX](https://github.com/shadowskytech/StreamX).

## Features

- Stream audio from Telegram channels/groups with HTTP `Range` support
- No-login Listen Together / Jam (`/api/parties`, `/ws/parties/{code}`) on port `8000`
- Disk LRU track cache (`stream_media/track_cache`), coalesced downloads, and next-track pre-warming
- Native ALAC passthrough when `X-StreamX-Client` is `android-native` or `exoplayer`
- Search, playlists, favourites, history, and Telegram bot management

## Run with Docker (GHCR)

GitHub Actions builds and publishes multi-arch images (`linux/amd64`, `linux/arm64`) to `ghcr.io/shadowskytech/streamxbot` (without WebX).

```sh
cp .env.example .env
# configure MONGO_URI, API_ID, API_HASH, BOT_TOKEN, CHANNEL_ID, OWNER_ID, SECRET_KEY
docker compose pull && docker compose up -d
```

Optional Jam env vars: `JAM_TRUST_PROXY`, `JAM_PUBLIC_ORIGIN`, `JAM_PLAY_LEAD_MS`.  
MongoDB runs separately and must be reachable via `MONGO_URI`.

## Run Locally

Requires Go 1.25+, MongoDB, FFmpeg, SoX, and MediaInfo.

```sh
cp .env.example .env
go run ./cmd/server
```

## Endpoints

- Health: `/health` and `/healthz`
- Docs / OpenAPI: `/docs` and `/openapi.json`
- Jam: `/api/parties`, `/ws/parties/{code}`, `/invite/{code}`
