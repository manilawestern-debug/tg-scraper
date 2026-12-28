# Manila Western scraper

This is the isolated Manila Western setup. All development changes belong on `manila-test`; keep `main` untouched. Do not delete or reset `state/posts.db`.

## Current runtime

- `scrapy_discovery.py` uses the open-source Scrapy crawler to fetch the configured sites' `/api/posts?page=N` listing APIs.
- `main.py` handles detail retrieval, media processing, queue state, duplicate checks, and Telegram delivery.
- Images are watermarked and converted to high-quality JPEG (quality 95), then sent as documents to avoid Telegram photo compression.
- Videos are processed by FFmpeg into MP4 with the configured watermark.
- SQLite `state/posts.db` is retained and pushed back to `manila-test`. Interrupted sends are marked `uncertain` to avoid automatic duplicate reposts. `run.already_sent_overrides` is a temporary reconciliation list for posts confirmed sent when a previous DB save failed; those entries are marked sent without reposting.
- The sender uses the Telegram Bot API through a Local Bot API server started inside the Actions job.

## Two separate Telegram bots — do not mix them up

### 1. Hourly scheduler bot

- Bot ID: `9297552949`.
- This is the bot used by the Cloudflare Worker `manila-western-scheduler` for scheduler commands such as `/run` and `/status`, and for triggering GitHub Actions.
- Its bot ID is **not** a chat/group destination. Never put `9297552949` in `telegram.group`, `TG_CHAT_ID`, or `TG_GROUP_ID`.
- The Worker authenticates with its own `TELEGRAM_BOT_TOKEN` secret; the numeric bot ID is only the bot's identity.

### 2. Content-sender bot

- This is a different bot. Its token is the GitHub Actions `BOT_TOKEN` secret.
- The destination for posts is the actual Telegram group/channel ID, supplied through `TG_CHAT_ID` or `TG_GROUP_ID`.
- `config.yaml` currently leaves `telegram.group` blank so the destination comes from the sender's GitHub secret.
- The sender bot must be added to the target group/channel and have permission to post.

## GitHub Actions secrets

Under **Settings → Secrets and variables → Actions → Repository secrets**:

- `BOT_TOKEN` — content-sender bot token (not the scheduler bot token).
- `TG_API_ID` — Telegram API application ID for the Local Bot API server.
- `TG_API_HASH` — Telegram API application hash for the Local Bot API server.
- `TG_CHAT_ID` or `TG_GROUP_ID` — actual group/channel destination for the content-sender bot.

No `TG_SESSION` is required.

## GitHub Actions variable

Under **Settings → Secrets and variables → Actions → Variables**:

- `ENABLE_LOCAL_BOT_API_LIVE=true` allows scheduled runs to send live. Without it, scheduled runs stay in dry-run mode.

Manual workflow runs default to dry-run. Live manual runs require `dry_run=false` and `approve_live_send=true`. Ordinary code pushes are always dry-run.

The workflow schedule is `15 * * * *` (hourly). The Cloudflare scheduler Worker can also dispatch runs and supports `/run` and `/status`.

## Cloudflare Worker

Worker: `manila-western-scheduler`

Set these under **Workers & Pages → manila-western-scheduler → Settings → Variables and Secrets**:

- `GITHUB_TOKEN` — fine-grained GitHub token scoped to this repository with Actions read/write.
- `TELEGRAM_BOT_TOKEN` — token for the **hourly scheduler bot**, not the content-sender bot.
- `WEBHOOK_SECRET` — random secret used to authenticate Telegram webhook requests.

After setting the secrets, register the Telegram webhook with a POST to `/setup-webhook` and header `Authorization: Bearer <WEBHOOK_SECRET>`. Health endpoint: `/health`.

Worker URL: https://manila-western-scheduler.jamesbaroyofficial.workers.dev

## Scraper configuration

The active source websites are listed only in `config.yaml` under `sites:`. Do not replace them with guessed domains. `FALLBACK_CDN` in `main.py` contains video playback CDN mappings, not the website listing sources.

Current media settings: JPEG images, watermark `TG: @Sulasok_official`, JPEG quality 95, video CRF 18, up to 3 posts per run, 25-second delay between posts, and one historical page scanned per site per run.

To test safely, use **Actions → Manila Western scraper → Run workflow** with `dry_run=true`. Check the logs and output before enabling live delivery.
