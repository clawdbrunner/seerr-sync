# seerr-sync

One-way request replication for [Overseerr](https://overseerr.dev/) / [Jellyseerr](https://github.com/Fallenbagel/jellyseerr) instances. Polls a primary Seerr instance and mirrors its requests to one or more subordinates — with user attribution, status propagation, and state persistence.

Derived from [I-am-PUID-0/DUMB](https://github.com/I-am-PUID-0/DUMB) `utils/seerr_sync.py`. See `docs/upstream.diff` for the full diff against upstream.

## Why?

Useful during migrations: run two Seerr instances side by side, keep requests in sync, then cutover. Also works for multi-instance setups where a primary approves requests and subordinates serve different Arr stacks.

## Features

- **Polling** — polls the primary every N seconds, creates new requests on subordinates
- **User attribution** — matches users by email / Plex / Jellyfin username so requests are filed under the correct local user (not the API-key owner)
- **Status propagation** — approve/decline changes on the primary mirror to subordinates
- **Delete mirroring** — optionally deletes subordinate requests that disappear from the primary (see warning below)
- **Failure retry** — failed syncs are retried after a configurable cooldown
- **Stdlib only** — no pip dependencies, Python 3.9+

## Patches vs upstream

| # | Change | Why |
|---|--------|-----|
| 1–5 | DUMB internals → standalone, external-only, user attribution, strip_4k, foreground loop | Extraction to run outside DUMB |
| **6** | **Season-aware fingerprints** | Upstream fingerprints TV shows as `tv:tmdbId:is4k` with no season component. Follow-up season requests collapse onto the first request's fingerprint and silently never sync. This fork appends seasons (`tv:12345:False:1,2,3`). |
| **7** | **Existing-request adoption** | Upstream treats 409 ("already exists") as already-synced without recording the subordinate request ID — so it re-POSTs every cycle forever and status changes never propagate. This fork pre-fetches the subordinate's request list each cycle and adopts pre-existing matches into state. |
| **8** | **Non-pending subordinate guard** | Non-pending subordinate guard — stops the permanent approve→409 loop when a subordinate request already completed/failed (e.g. 4K→non-4K via strip_4k) |

## Configuration

JSON file, path from `$SEERR_SYNC_CONFIG` (default `/config/seerr_sync_config.json`):

```json
{
  "enabled": true,
  "poll_interval_seconds": 60,
  "log_level": "INFO",
  "primary": {
    "url": "https://seerr.elfhosted.example",
    "api_key": "PRIMARY_API_KEY"
  },
  "subordinates": [
    {
      "url": "http://192.168.50.81:5055",
      "api_key": "SUBORDINATE_API_KEY"
    }
  ],
  "options": {
    "sync_pending": true,
    "sync_approved": true,
    "sync_declined": false,
    "sync_deletes": false,
    "retry_failed_after_hours": 24,
    "user_mapping": "email_match",
    "user_fallback": "admin",
    "strip_4k_flag": false
  }
}
```

See `seerr_sync_config.example.json` for a template.

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `sync_pending` | `true` | Sync pending requests |
| `sync_approved` | `true` | Sync approved requests |
| `sync_declined` | `false` | Sync declined requests |
| `sync_deletes` | `false` | Delete subordinate requests that disappear from primary |
| `retry_failed_after_hours` | `24` | Cooldown before retrying failed syncs (0 = retry every cycle) |
| `user_mapping` | `"admin"` | `"email_match"` to map users by email/username, `"admin"` to create as API-key owner |
| `user_fallback` | `"admin"` | What to do when no local user matches: `"admin"` (create as owner) or `"skip"` (record as failure) |
| `strip_4k_flag` | `false` | Force `is4k=false` on subordinate requests (for stacks without HD/4K Arr split) |

### ⚠️ Delete mirroring warning

`sync_deletes` compares subordinate state against the **filtered** polled set. If `sync_declined=false` and a request is declined on the primary, it vanishes from the polled set — and `sync_deletes=true` will **delete it from subordinates**. Enable only if that behavior is acceptable.

## State persistence

State file: `$SEERR_SYNC_STATE` (default `/config/seerr_sync_state.json`). Compatible with upstream DUMB format.

## Deployment

### Docker

```bash
docker run -d \
  --name seerr-sync \
  -v /path/to/config:/config \
  -e SEERR_SYNC_CONFIG=/config/seerr_sync_config.json \
  -e SEERR_SYNC_STATE=/config/seerr_sync_state.json \
  --restart unless-stopped \
  ghcr.io/clawdbrunner/seerr-sync:latest
```

### Docker Compose (TrueNAS)

```yaml
services:
  seerr-sync:
    image: ghcr.io/clawdbrunner/seerr-sync:latest
    container_name: seerr-sync
    cpus: 1.0
    restart: unless-stopped
    environment:
      TZ: America/Puerto_Rico
    volumes:
      - /mnt/tank/apps/seerr-sync/config:/config
    networks:
      - smtp-relay

networks:
  smtp-relay:
    external: true
```

### Building

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t ghcr.io/clawdbrunner/seerr-sync:latest .
```

### First-run considerations

- **Import all users** into the subordinate Seerr instance first (via Plex/Jellyfin import) so `email_match` can find them
- **Backfill storm**: the first cycle replicates the entire primary request history. Approved requests will immediately hit the subordinate's Arr stack. Content already in the local library is marked available without re-downloading.
- Consider a first run with `user_fallback: "skip"` to identify missing users before going live

## License

Derived from [DUMB](https://github.com/I-am-PUID-0/DUMB) by I-am-PUID-0. See upstream for licensing.
