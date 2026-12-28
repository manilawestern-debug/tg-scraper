# Manila Western scraper — Bot API setup

This branch is the isolated Manila Western test setup. All changes are on `manila-test`; keep `main` unchanged.

## Current runtime

- `main.py` uses Telegram Bot API (no Telethon user session for posting).
- Images are converted to PNG and sent as documents to avoid Telegram photo compression.
- Videos are transcoded to MP4 by FFmpeg and sent as videos.
- SQLite `state/posts.db` is retained and pushed back to `manila-test`; do not delete or reset it.
- A send interrupted after a Telegram request begins is marked `uncertain` to avoid automatic duplicate reposting.
- Local Telegram Bot API runs in the Actions job. Telegram's own rate limits still apply.
- Cloudflare Worker `manila-western-scheduler` dispatches hourly runs and supports Telegram `/run` and `/status`.

## Required GitHub Actions secrets

Add these under **Settings → Secrets and variables → Actions → Repository secrets**:

- `BOT_TOKEN` — dedicated Manila Western bot token.
- `TG_API_ID` — Telegram API application ID for Local Bot API.
- `TG_API_HASH` — Telegram API application hash for Local Bot API.
- `TG_CHAT_ID` or `TG_GROUP_ID` — destination group ID (the existing config group is used if neither secret is set).

No `TG_SESSION` is required.

## Required GitHub Actions variable

Under **Settings → Secrets and variables → Actions → Variables**:

- `ENABLE_LOCAL_BOT_API_LIVE=true` to allow scheduled live sends. Without this variable, scheduled runs remain dry-run.

Manual workflow runs default to dry-run. Set `approve_live_send=true` and `dry_run=false` only when ready.

## Cloudflare Worker secrets

Worker: `manila-western-scheduler`

Add these under **Workers & Pages → manila-western-scheduler → Settings → Variables and Secrets**:

- `GITHUB_TOKEN` — fine-grained GitHub token scoped to this repository with Actions read/write.
- `TELEGRAM_BOT_TOKEN` — the dedicated Manila Western bot token.
- `WEBHOOK_SECRET` — random secret string used to authenticate Telegram webhook requests.

After adding the three secrets, register the Telegram webhook by sending a POST request to `/setup-webhook` with header `Authorization: Bearer <WEBHOOK_SECRET>`. The Worker health endpoint is `/health`.

Worker URL: https://manila-western-scheduler.jamesbaroyofficial.workers.dev

## Important source-site note

The `FALLBACK_CDN` entries in `main.py` are video CDN mappings, not the website list that the scraper scans. Scanned websites are loaded from `config.yaml` under `sites:`. Keep Manila Western's own domains there; do not copy the primary repo's sources and do not add `pinoyhunky.com`.

# tg-scraper

Telegram auto-poster: kumukuha ng posts sa mga site → pictures (PNG, may watermark) → videos (MP4, may watermark) → ipinopost sa group: **Title → Pictures → Videos**.

## Ano ang kaya

- **Watermark**: `TG: @Sulasok_official` sa baba (bottom-center) ng picture at video.
- **Order per post**: Title message (bold + post link) → pictures (PNG, `force_document=True` para walang Telegram compression) → videos (MP4, streamable).
- **Automatic**: bawat run, sini-scan ang page 1 ng bawat site, may bagong post → ipopost.
- **Old posts**: may backfill cursor na gumagalaw pababa ng pages, dahan-dahan dahil sa `max_posts_per_run` limit (default 3 posts/run) + `delay_between_posts` (25s).
- **Walang paulit-ulit**: SQLite `state/posts.db` (primary key `site + post_id`), plus duplicate-title check, plus tinitignan ang recent messages sa group (kung nandun na ang URL, skip).
- **Maraming sites**: 9 sites na kasalukuyang gumagana sa `config.yaml`; magdagdag lang ng `name` + `base_url`.
- **Dry run**: `Actions → Run workflow → dry_run=true` (walang send; hindi nito kinakain ang queue o backfill cursor, kaya safe i-test bago ang tunay na run).

## Files

```
main.py
config.yaml
requirements.txt
tools/make_session.py     <- gumawa ng TG_SESSION (one-time, sa PC)
tools/list_dialogs.py     <- hanapin ang TG_GROUP_ID
state/posts.db            <- auto-gawa pag-first run, naka-commit pabalik
.github/workflows/scrape.yml
```

## Setup (GitHub)

1. Gumawa ng **Public** repo (hal. `tg-scraper`) → Create (huwag i-check ang "Add a README").
2. I-push ang folder na ito — naka-initialize na ito bilang git repo (`main`, may initial commit):

   ```powershell
   cd C:\temp\tg_scraper
   git remote add origin https://github.com/<GITHUB-USERNAME>/tg-scraper.git
   git push -u origin main
   ```

   (Sa unang push, magbubukas ng browser para sa GitHub sign-in.) Alternatibo kung ayaw mag-git: **Add file → Upload files** (isama ang `.github/workflows/scrape.yml`).
3. **Settings → Secrets and variables → Actions → New repository secret**:
   - `TG_API_ID`
   - `TG_API_HASH`
   - `TG_SESSION`
   - `TG_GROUP_ID` (o ilagay sa `config.yaml` → `telegram.group`)
4. **Settings → Actions → General → Workflow permissions → Read and write permissions → Save** (kailangan para makapag-commit ng `state/posts.db`).
5. **Actions → tg-scraper → Run workflow** → i-check ang `dry_run` → Run (scrape + watermark lang, walang send). Tingnan ang logs.
6. Pag OK, Run workflow ulit na hindi naka-check ang dry_run → magsisimula na ang posting.
7. Ang schedule (`*/5 * * * *`) ay automatic na tatakbo pagkatapos.

> Note: Kapag naka-set na ang 4 secrets, ang schedule mismo ang magsisimula ng live posting (max 3 posts/run).
> Kaya kung gusto mong i-test muna ang dry run, gawin ang step 5 bago i-add ang mga secrets.

## Kunin ang TG_GROUP_ID (one-time, sa PC)

```powershell
cd C:\temp\tg_tools
$env:TG_API_ID="31222609"
$env:TG_API_HASH="<ang 32-char api_hash mo>"
python list_dialogs.py
```

Ang `session.txt` sa parehong folder ay awtomatikong gagamitin. Yung `-100…` na ID ang `TG_GROUP_ID`.
Shortcut (walang script): sa Telegram Desktop, i-copy ang message link ng isang post sa group
(`https://t.me/c/1234567890/55`) → ang group ID ay `-1001234567890`.

Para kopyahin ang session para sa `TG_SESSION` secret (hindi lumalabas sa screen):

```powershell
Get-Content C:\temp\tg_tools\session.txt -Raw | Set-Clipboard
```

## Mga dapat i-tune sa `config.yaml`

| Setting | Default | Meaning |
|---|---|---|
| `run.max_posts_per_run` | 3 | ilang post bawat run (limit para hindi spam) |
| `run.backfill_pages_per_run` | 1 | ilang lumang page ang scan bawat run bawat site |
| `run.queue_limit` | 1500 | max pending posts sa DB |
| `run.time_budget_minutes` | 40 | humihinto nang maayos bago ang 55-min job timeout (0 = walang limit) |
| `telegram.delay_between_posts` | 25 | seconds bawat post |
| `media.max_video_seconds` | 0 | 0 = buong video; hal. 300 = 5 min cap |
| `media.video_crf` | 18 | 18 = visually lossless; 16 = mas mataas |

## Magdagdag ng website

```yaml
sites:
  - name: bagong_site
    base_url: https://bagong-site.com
```

Dapat may `/api/posts?page=N` at `/api/posts/{id}` ang site (parehong CMS ng mga kasalukuyang naka-list). Ang video CDN mapping ay kusang kinukuha sa JS ng embed player (`garpf.com`, `player2.*`, etc.).
