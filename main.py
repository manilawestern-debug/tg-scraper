#!/usr/bin/env python3
"""tg-scraper — isang run bawat execution (para sa GitHub Actions cron).

Flow:
  discover (listing API ng bawat site) -> queue sa SQLite
  -> pick N pending posts (newest first) -> title message -> pictures (JPEG)
  -> videos (MP4) -> mark sent.

Tumatakbo rin sa PC:  python main.py   (dry run: DRY_RUN=1 o sa config)
"""
import asyncio
import base64
import hashlib
import html as html_mod
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from urllib.parse import urlparse, urljoin, parse_qs

import requests
import yaml
from PIL import Image, ImageDraw, ImageFont, ImageOps
from scrapy_discovery import run_scrapy_discovery

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.join(HERE, "state")
STATE_DB = os.path.join(STATE_DIR, "posts.db")
OUT_DIR = os.path.join(HERE, "out")

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})

FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "C:/Windows/Fonts/arialbd.ttf",
    "C:/Windows/Fonts/arial.ttf",
]

# Fallback lang ito kung hindi ma-fetch ang player page.
# Ang totoong mapping ay kinukuha mismo sa JS ng embed player (mas updated).
FALLBACK_CDN = {
    "kadyot": "https://cdn.kadyot.com/{code}/master.m3u8",
    "kantotbold": "https://cdn2.kantotbold.org/{code}/master.m3u8",
    "pokpok": "https://cdn4.pokpoktv.cc/{code}/master.m3u8",
    "pokpoktv": "https://cdn4.pokpoktv.cc/{code}/master.m3u8",
    "banyoqueen": "https://cdn.banyoqueen.cc/{code}/master.m3u8",
    "crispinay": "https://cdn.crispinay.com/{code}/master.m3u8",
    "kinantot": "https://cdn.kinantot.com/{code}/master.m3u8",
    "lostgemtv": "https://cdn.lostgemtv.com/{code}/master.m3u8",
    "pinayvirgin": "https://cdn.pinayvirgin.com/{code}/master.m3u8",
    "kupaldo": "https://cdn.kupaldo.com/{code}/master.m3u8",
    "pinaygems": "https://cdn.pinaygems.com/{code}/master.m3u8",
    "pinaylibog": "https://cdn.pinaylibog.com/{code}/master.m3u8",
    "supektibol": "https://cdn.supektibol.com/{code}/master.m3u8",
    "pinaykantot": "https://cdn3.pinaykantot.cc/{code}/master.m3u8",
    "geopf": "https://cdn3.geopf.com/{code}/master.m3u8",
    "pahindot": "https://cdn3.pahindot.vip/{code}/master.m3u8",
    "pinayflix": "https://cdn.pinayflix.xxx/{code}/master.m3u8",
    "pinayflix2": "https://cdn.katorsex.cc/{code}/master.m3u8",
    "pinayflixtv": "https://cdn.pinayflix.xxx/{code}/master.m3u8",
    "pinayporn": "https://cdn.pinayporn.cc/{code}/master.m3u8",
    "sarapbabe": "https://cdn.sarapbabe.cc/{code}/master.m3u8",
    "pinaytg": "https://cdn.pinaytg.com/{code}/master.m3u8",
    "kaltokan": "https://cdn.kaltokan.cc/{code}/master.m3u8",
    "kantotin": "https://cdn.kantotin.com.ph/{code}/master.m3u8",
    "katorsex": "https://cdn.katorsex.cc/{code}/master.m3u8",
    "pinayumcc": "https://cdn3.pinayum.cc/{code}/master.m3u8",
    "pinaybold": "https://cdn2.pinaybold.tv/{code}/master.m3u8",
    "bokepindotv": "https://cdn.bokepindotv.com/{code}/master.m3u8",
    "pinayhorny": "https://cdn2.pinayhorny.com/{code}/master.m3u8",
}


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------
# config / db
# --------------------------------------------------------------------------

def load_config():
    with open(os.path.join(HERE, "config.yaml"), encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def is_dry(cfg):
    env = str(os.environ.get("DRY_RUN", "")).strip().lower()
    if env in ("1", "true", "yes"):
        return True
    return bool((cfg.get("run") or {}).get("dry_run"))


def validate_config(cfg):
    """Fail closed when source websites are missing or still placeholders."""
    sites = cfg.get("sites") or []
    if not sites:
        raise ValueError(
            "Walang scraper source websites sa config.yaml. "
            "Ilagay ang aktuwal na Manila Western source domains bago mag-run."
        )
    seen = set()
    for site in sites:
        name = str(site.get("name") or "").strip()
        base = str(site.get("base_url") or "").strip()
        parsed = urlparse(base)
        if not name or name in seen:
            raise ValueError("Bawat site ay kailangang may unique na name.")
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"Invalid base_url para sa site {name!r}.")
        if any(word in parsed.netloc.lower() for word in ("halimbawa", "example.com", "localhost")):
            raise ValueError(f"Placeholder domain pa ang base_url para sa site {name!r}.")
        seen.add(name)


SCHEMA = """
CREATE TABLE IF NOT EXISTS posts (
  site TEXT NOT NULL,
  post_id INTEGER NOT NULL,
  url TEXT,
  title TEXT,
  date TEXT,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  discovered_at TEXT,
  sent_at TEXT,
  PRIMARY KEY (site, post_id)
);
CREATE TABLE IF NOT EXISTS site_state (
  site TEXT PRIMARY KEY,
  backfill_page INTEGER NOT NULL DEFAULT 2,
  last_scan TEXT
);
CREATE TABLE IF NOT EXISTS titles (
  title_hash TEXT PRIMARY KEY,
  site TEXT,
  post_id INTEGER,
  at TEXT
);
CREATE TABLE IF NOT EXISTS gofile_posts (
  site TEXT NOT NULL,
  post_id INTEGER NOT NULL,
  account_name TEXT,
  folder_id TEXT,
  folder_url TEXT,
  created_at TEXT,
  updated_at TEXT,
  PRIMARY KEY (site, post_id)
);
CREATE TABLE IF NOT EXISTS gofile_files (
  site TEXT NOT NULL,
  post_id INTEGER NOT NULL,
  file_name TEXT NOT NULL,
  file_id TEXT,
  uploaded_at TEXT,
  PRIMARY KEY (site, post_id, file_name)
);
"""


def init_db(conn):
    conn.executescript(SCHEMA)
    conn.commit()


def title_hash(title):
    norm = re.sub(r"[^a-z0-9]+", "", (title or "").lower())
    if len(norm) < 8:
        return None
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()


def count_pending(conn):
    return conn.execute("SELECT COUNT(*) FROM posts WHERE status='pending'").fetchone()[0]


# --------------------------------------------------------------------------
# discovery
# --------------------------------------------------------------------------

def api_list(base, page):
    r = HTTP.get(f"{base}/api/posts?page={page}",
                 headers={"Accept": "application/json"}, timeout=40)
    r.raise_for_status()
    d = (r.json() or {}).get("data") or {}
    return d.get("videos") or [], d.get("pagination") or {}


def enqueue(conn, site_name, base, items):
    added = 0
    stamp = now_iso()
    for it in items:
        pid = it.get("id")
        if not isinstance(pid, int):
            continue
        raw_title = it.get("title") or ""
        if isinstance(raw_title, dict):
            raw_title = raw_title.get("rendered") or raw_title.get("raw") or ""
        title = html_mod.unescape(re.sub(r"<[^>]+>", "", str(raw_title))).strip()
        date = it.get("date") or ""
        url = (it.get("link") or "").strip()
        if not url:
            model = it.get("primaryModelSlug") or it.get("slug") or ""
            slug = it.get("slug") or ""
            url = f"{base}/{model}/post/{slug}" if (model and slug) else base
        cur = conn.execute(
            "INSERT OR IGNORE INTO posts(site, post_id, url, title, date, status, discovered_at) "
            "VALUES(?,?,?,?,?, 'pending', ?)",
            (site_name, pid, url, title, date, stamp))
        added += 1 if cur.rowcount and cur.rowcount > 0 else 0
    return added


def discover(conn, site, cfg, listing_results=None):
    name = site["name"]
    base = site["base_url"].rstrip("/")
    run = cfg.get("run") or {}
    queue_limit = int(run.get("queue_limit", 1500))
    backfill_pages = int(run.get("backfill_pages_per_run", 1))
    listing_results = listing_results or {}

    def get_page(page):
        if is_wp(site):
            return site_list(site, base, page)
        result = listing_results.get((name, page))
        if not result:
            raise RuntimeError(f"Scrapy did not return listing page {page}")
        if result.get("error"):
            raise RuntimeError(f"Scrapy page {page} failed: {result['error']}")
        return result.get("videos") or [], result.get("pagination") or {}

    added = 0
    # Scrapy has already fetched page 1 and the planned backfill pages.
    vids, pg = get_page(1)
    added += enqueue(conn, name, base, vids)
    total_pages = int(pg.get("totalPages") or 0)

    if run.get("backfill_enabled", True) and total_pages > 1 and backfill_pages > 0:
        row = conn.execute(
            "SELECT backfill_page FROM site_state WHERE site=?", (name,)
        ).fetchone()
        page = max(2, int(row[0]) if row and row[0] else 2)
        if page > total_pages:
            page = 2

        page1_result = listing_results.get((name, 1), {})
        planned_pages = page1_result.get("backfill_pages")
        if planned_pages is None:
            planned_pages = []
            for _ in range(backfill_pages):
                if page > total_pages:
                    page = 2
                planned_pages.append(page)
                page += 1

        for planned_page in planned_pages:
            if count_pending(conn) >= queue_limit:
                break
            v2, _p2 = get_page(planned_page)
            added += enqueue(conn, name, base, v2)
            page = planned_page + 1
            if page > total_pages:
                page = 2

        if not is_dry(cfg):
            # Keep the same backfill cursor behavior as the original scraper.
            conn.execute(
                "INSERT INTO site_state(site, backfill_page, last_scan) VALUES(?,?,?) "
                "ON CONFLICT(site) DO UPDATE SET backfill_page=excluded.backfill_page, "
                "last_scan=excluded.last_scan",
                (name, page, now_iso()))
    conn.commit()
    return added



def is_wp(site):
    return str(site.get("type") or "").strip().lower() in ("wordpress", "wp")


def wp_list(base, page, per_page=100):
    url = f"{base}/wp-json/wp/v2/posts"
    params = {"per_page": per_page, "page": page, "_fields": "id,date,slug,link,title"}
    r = HTTP.get(url, params=params, headers={"Accept": "application/json", "Referer": base + "/"}, timeout=60)
    if r.status_code == 400:
        return [], {"totalPages": max(1, page - 1)}
    r.raise_for_status()
    items = r.json() or []
    total = int(r.headers.get("X-WP-TotalPages") or 0)
    if not total:
        total = page if len(items) >= per_page else max(1, page - 1)
    return items, {"totalPages": total}


def _wp_parse_rss(xml_text):
    items = []
    try:
        root = ET.fromstring(xml_text)
    except Exception:
        return items
    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        date = (item.findtext("pubDate") or "").strip()
        if link:
            pid = int(hashlib.sha1(link.encode("utf-8")).hexdigest()[:8], 16)
            items.append({"id": pid, "title": title, "link": link, "date": date})
    return items


def site_list(site, base, page):
    if is_wp(site):
        try:
            return wp_list(base, page)
        except requests.RequestException as exc:
            if page != 1:
                raise
            log(f"  [wp] REST listing unavailable; trying /feed/: {exc}")
            r = HTTP.get(f"{base}/feed/", headers={"Accept": "application/rss+xml,application/xml,*/*"}, timeout=35)
            r.raise_for_status()
            items = _wp_parse_rss(r.text)
            if not items:
                raise RuntimeError("WordPress REST and RSS returned no posts")
            log(f"  [wp] RSS fallback: {len(items)} posts")
            return items, {"totalPages": 1}
    return api_list(base, page)


def _wp_best_srcset(tag):
    m = re.search(r"""srcset=["']([^"']+)["']""", tag, re.I)
    if not m:
        return None
    best, best_width = None, -1
    for part in m.group(1).split(","):
        bits = part.strip().split()
        if not bits:
            continue
        width = int(bits[-1][:-1]) if len(bits) > 1 and bits[-1].endswith("w") and bits[-1][:-1].isdigit() else 0
        if width > best_width:
            best, best_width = bits[0], width
    return best


def wp_normalize_post(post):
    raw_title = post.get("title") or ""
    if isinstance(raw_title, dict):
        raw_title = raw_title.get("rendered") or ""
    title = html_mod.unescape(re.sub(r"<[^>]+>", "", str(raw_title))).strip()
    content_obj = post.get("content") or ""
    content = content_obj.get("rendered", "") if isinstance(content_obj, dict) else str(content_obj)
    images, seen_images = [], set()
    for tag in re.findall(r"<img[^>]+>", content, re.I):
        u = _wp_best_srcset(tag)
        if not u:
            m = re.search(r"""(?:data-src|src)=["']([^"']+)["']""", tag, re.I)
            u = m.group(1) if m else None
        if not u:
            continue
        u = html_mod.unescape(u).strip()
        if not u.startswith("http"):
            u = urljoin(post.get("link") or "", u)
        key = urlparse(u)._replace(query="").geturl()
        if key not in seen_images:
            seen_images.add(key)
            images.append({"url": u})
    sources, seen_sources = [], set()
    for pattern in (r"""<source[^>]+src=["']([^"']+)["']""",
                    r"""<video[^>]+src=["']([^"']+)["']""",
                    r"""<iframe[^>]+src=["']([^"']+)["']"""):
        for u in re.findall(pattern, content, re.I):
            u = urljoin(post.get("link") or "", html_mod.unescape(u).strip())
            key = urlparse(u)._replace(query="").geturl()
            if key not in seen_sources:
                seen_sources.add(key)
                sources.append({"embedUrl": u})
    return {"id": post.get("id"), "title": title, "link": post.get("link") or "",
            "images": images, "sources": sources}


def wp_fetch_detail(base, pid, url=""):
    r = HTTP.get(f"{base}/wp-json/wp/v2/posts/{pid}",
                 headers={"Accept": "application/json", "Referer": base + "/"}, timeout=60)
    if r.ok:
        post = r.json() or {}
        d = wp_normalize_post(post)
        featured = post.get("featured_media")
        if featured:
            try:
                media = HTTP.get(f"{base}/wp-json/wp/v2/media/{featured}",
                                 params={"_fields": "id,source_url,media_details"},
                                 headers={"Accept": "application/json", "Referer": base + "/"}, timeout=35)
                if media.ok:
                    m = media.json() or {}
                    md = m.get("media_details") or {}
                    sizes = list((md.get("sizes") or {}).values())
                    sizes.sort(key=lambda x: int(x.get("width") or 0) * int(x.get("height") or 0), reverse=True)
                    image_url = (sizes[0].get("source_url") if sizes else None) or m.get("source_url")
                    if image_url and all(x.get("url") != image_url for x in d["images"]):
                        d["images"].insert(0, {"url": image_url})
            except Exception as exc:                log(f"  [wp] featured image lookup failed: {exc}")
        return d
    if url:
        log(f"  [wp] detail API unavailable ({r.status_code}); trying post page")
        page = HTTP.get(url, headers={"Accept": "text/html,*/*", "Referer": base + "/"}, timeout=45)
        page.raise_for_status()
        title_m = re.search(r"<title[^>]*>(.*?)</title>", page.text, re.S | re.I)
        title = html_mod.unescape(re.sub(r"<[^>]+>", "", title_m.group(1))).strip() if title_m else ""
        return wp_normalize_post({"id": pid, "title": title, "link": url, "content": page.text})
    r.raise_for_status()



# --------------------------------------------------------------------------
# media: images
# --------------------------------------------------------------------------

def find_font(cfg):
    cand = [((cfg.get("media") or {}).get("font_path") or "").strip()] + FONT_CANDIDATES
    for p in cand:
        if p and os.path.exists(p):
            return p
    return None


def download(url, dst, referer=None, max_seconds=300):
    headers = {}
    if referer:
        headers["Referer"] = referer
    deadline = time.monotonic() + max_seconds
    with HTTP.get(url, headers=headers, stream=True, timeout=(15, 30)) as r:
        r.raise_for_status()
        with open(dst, "wb") as f:
            for chunk in r.iter_content(1 << 16):
                if time.monotonic() > deadline:
                    raise TimeoutError(f"download timeout after {max_seconds}s")
                if chunk:
                    f.write(chunk)


def save_jpeg(image, dst, cfg):
    """Flatten transparency and save a high-quality JPEG file."""
    quality = int((cfg.get("media") or {}).get("jpeg_quality", 95))
    quality = min(100, max(70, quality))
    image = ImageOps.exif_transpose(image)
    if "A" in image.getbands() or "transparency" in image.info:
        rgba = image.convert("RGBA")
        background = Image.new("RGB", rgba.size, (255, 255, 255))
        background.paste(rgba, mask=rgba.getchannel("A"))
        image = background
    else:
        image = image.convert("RGB")
    image.save(
        dst,
        format="JPEG",
        quality=quality,
        optimize=True,
        progressive=True,
        subsampling=0,
    )


def watermark_image(src, dst, text, cfg):
    im = ImageOps.exif_transpose(Image.open(src)).convert("RGBA")
    w, h = im.size
    size = max(10, int(round(h * 0.03)))
    size = min(size, max(10, int(round(w * 0.045))))
    fp = find_font(cfg)
    try:
        font = ImageFont.truetype(fp, size) if fp else ImageFont.load_default()
    except Exception:
        font = ImageFont.load_default()
    stroke = max(1, size // 14)
    overlay = Image.new("RGBA", im.size, (0, 0, 0, 0))
    d = ImageDraw.Draw(overlay)
    bbox = d.textbbox((0, 0), text, font=font, stroke_width=stroke)
    tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
    x = (w - tw) // 2 - bbox[0]
    y = h - th - int(round(h * 0.03)) - bbox[1]
    d.text((x, y), text, font=font, fill=(255, 255, 255, 191),
           stroke_width=stroke, stroke_fill=(0, 0, 0, 153))
    out = Image.alpha_composite(im, overlay)
    save_jpeg(out, dst, cfg)


def fetch_images(cfg, base, detail, tmp, prefix):
    out = []
    imgs = detail.get("images") or []
    max_n = int((cfg.get("media") or {}).get("max_images_per_post", 20))
    wm = (cfg.get("telegram") or {}).get("watermark", "") if (cfg.get("media") or {}).get("watermark", True) else ""
    for i, it in enumerate(imgs[:max_n]):
        u = it.get("url") if isinstance(it, dict) else None
        if not u:
            continue
        try:
            absu = urljoin(base + "/", u)
            src = os.path.join(tmp, f"img_{i:02d}.src")
            dst = os.path.join(tmp, f"{prefix}_{i + 1:02d}.jpg")
            download(absu, src, referer=base + "/")
            if wm:
                watermark_image(src, dst, wm, cfg)
            else:
                with Image.open(src) as image:
                    save_jpeg(image, dst, cfg)
            out.append(dst)
        except Exception as e:
            log(f"  image {i + 1} failed: {e}")
    return out


# --------------------------------------------------------------------------
# media: videos (HLS -> MP4 na may watermark)
# --------------------------------------------------------------------------

def decode_embedded_src(code):
    """May mga code na base64 ng 'post_id=..&tag=<video src=...>'."""
    try:
        pad = "=" * (-len(code) % 4)
        raw = base64.b64decode(code + pad).decode("utf-8", "ignore")
        if "src=" not in raw:
            return None
        qs = parse_qs(raw)
        tag = (qs.get("tag") or [""])[0]
        m = re.search(r'src="([^"]+)"', tag) or re.search(r"src='([^']+)'", tag)
        if m and m.group(1).startswith("http"):
            return m.group(1)
    except Exception:
        return None
    return None


def resolve_video_url(embed):
    """Embed page (garpf / player2 / r2 ...) -> direct m3u8 o mp4 URL."""
    try:
        p = urlparse(embed)
        path = p.path or ""
        if path.lower().endswith((".mp4", ".m3u8", ".ts")):
            return embed
        parts = [x for x in path.split("/") if x]
        if len(parts) < 2:
            return None
        site, code = parts[0], parts[1]

        direct = decode_embedded_src(code)
        if direct:
            return direct

        html = ""
        try:
            r = HTTP.get(embed, timeout=(10, 20))
            if r.ok:
                html = r.text
        except Exception:
            html = ""

        if html:
            hm = re.search(r"HLS_SITES\s*=\s*new Set\(\[(.*?)\]\)", html, re.S)
            hls = set(re.findall(r"[\"']([A-Za-z0-9_]+)[\"']", hm.group(1))) if hm else set()
            mapping = {}
            for pat in (r"first\s*===\s*'([^']+)'\s*\)\s*\{\s*finalSrc\s*=\s*`([^`]+)`",
                        r'first\s*===\s*"([^"]+)"\s*\)\s*\{\s*finalSrc\s*=\s*`([^`]+)`'):
                for k, v in re.findall(pat, html, re.S):
                    mapping[k] = v
            if site in mapping:
                url = mapping[site].replace("${code}", code).replace("${first}", site)
                if url.startswith("http"):
                    return url
            if "_" in site:
                s, srv = site.split("_", 1)
                host = "cdn2.geopf.com" if srv == "2" else "cdn.geopf.com"
                return f"https://{host}/{s}/{code}.mp4"
            if site in hls:
                return f"https://cdn.geopf.com/cdn-downloads/{site}/{code}/master.m3u8"
            if not hm and site in FALLBACK_CDN:
                return FALLBACK_CDN[site].format(code=code)
            if hm and site not in hls:
                return f"https://cdn.geopf.com/{site}/{code}.mp4"

        if site in FALLBACK_CDN:
            return FALLBACK_CDN[site].format(code=code)
        return None
    except Exception:
        return None


def ffprobe_ok(path, timeout_sec=30):
    try:
        p = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=codec_name", "-of", "csv=p=0", path],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout_sec)
        return p.returncode == 0 and bool(p.stdout.strip())
    except subprocess.TimeoutExpired:
        log("  ffprobe timeout")
        return False


def make_video(url, dst, wm, cfg, referer=None):
    m = cfg.get("media") or {}
    font = find_font(cfg)
    ffmpeg_timeout = int(m.get("ffmpeg_timeout_seconds") or 300)
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", "-user_agent", UA]
    if referer:
        cmd += ["-referer", referer]
    cmd += ["-rw_timeout", "15000000", "-i", url]
    max_s = int(m.get("max_video_seconds") or 0)
    if max_s > 0:
        cmd += ["-t", str(max_s)]
    if wm and font:
        esc_text = (wm.replace("\\", "\\\\").replace(":", "\\:")
                      .replace("'", "\\'").replace("%", "\\%"))
        ff = font.replace("\\", "/").replace(":", "\\:")
        cmd += ["-vf",
                f"drawtext=fontfile='{ff}':text='{esc_text}':fontcolor=white@0.75:"
                f"fontsize=h*0.03:x=(w-text_w)/2:y=h-text_h-h*0.03:"
                f"borderw=1:bordercolor=black@0.6"]
    cmd += ["-c:v", "libx264", "-preset", str(m.get("video_preset", "veryfast")),
            "-crf", str(m.get("video_crf", 18)), "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", dst]
    try:
        p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True,
                           text=True, timeout=ffmpeg_timeout)
    except subprocess.TimeoutExpired:
        log(f"  ffmpeg timeout after {ffmpeg_timeout}s")
        return False
    if p.returncode != 0:
        log(f"  ffmpeg error: {(p.stderr or '')[:300]}")
        return False
    return ffprobe_ok(dst)


def fetch_videos(cfg, base, detail, tmp, prefix):
    out = []
    srcs = detail.get("sources") or []
    max_n = int((cfg.get("media") or {}).get("max_videos_per_post", 10))
    wm = (cfg.get("telegram") or {}).get("watermark", "") if (cfg.get("media") or {}).get("watermark", True) else ""
    seen = set()
    for i, s in enumerate(srcs):
        if len(out) >= max_n:
            break
        eu = (s.get("embedUrl") or "").strip() if isinstance(s, dict) else ""
        if not eu or eu in seen:
            continue
        seen.add(eu)
        try:
            man = resolve_video_url(eu)
            if not man:
                log(f"  video {i + 1}: walang manifest ({eu[:80]})")
                continue
            dst = os.path.join(tmp, f"{prefix}_{len(out) + 1:02d}.mp4")
            if make_video(man, dst, wm, cfg, referer=eu) and os.path.exists(dst) and os.path.getsize(dst) > 2048:
                out.append(dst)
            else:
                log(f"  video {i + 1}: invalid output ({man[:80]})")
        except Exception as e:
            log(f"  video {i + 1} failed: {e}")
    return out


# --------------------------------------------------------------------------
# Telegram sending
# --------------------------------------------------------------------------

class BotAPI:
    """Telegram Bot API client; supports cloud API or local Bot API server."""
    def __init__(self, cfg):
        self.token = os.environ.get("BOT_TOKEN", "").strip()
        self.base = os.environ.get("BOT_API_BASE_URL", "https://api.telegram.org").rstrip("/")
        self.chat = (os.environ.get("TG_CHAT_ID", "").strip()
                     or os.environ.get("TG_GROUP_ID", "").strip()
                     or str((cfg.get("telegram") or {}).get("group") or "").strip())
        if not self.token or not self.chat:
            raise RuntimeError("Kulang ang BOT_TOKEN o TG_CHAT_ID/TG_GROUP_ID.")
        self.root = f"{self.base}/bot{self.token}"
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": UA})
        self.send_started = False
        r = self.session.get(f"{self.root}/getMe", timeout=20)
        r.raise_for_status()
        data = r.json()
        if not data.get("ok"):
            raise RuntimeError("Telegram Bot API getMe failed.")
        self.username = (data.get("result") or {}).get("username", "")
        self.send_started = False
        log(f"[telegram] Bot API authenticated: @{self.username}")

    def call(self, method, data=None, files=None, timeout=600):
        if method != "getMe":
            self.send_started = True
        r = self.session.post(f"{self.root}/{method}", data=data or {}, files=files, timeout=timeout)
        if r.status_code == 429:
            try:
                retry = int((r.json().get("parameters") or {}).get("retry_after", 5))
            except Exception:
                retry = 5
            time.sleep(min(max(retry, 1), 120))
            if files:
                for value in files.values():
                    if isinstance(value, tuple) and len(value) > 1 and hasattr(value[1], "seek"):
                        value[1].seek(0)
            r = self.session.post(f"{self.root}/{method}", data=data or {}, files=files, timeout=timeout)
        # Telegram normally returns JSON even for HTTP 400/403/429.
        # Read that body before raise_for_status so the real Bot API reason
        # is preserved in Actions logs. An explicit ok:false means Telegram
        # rejected the request; it was not accepted and is safe to retry.
        try:
            payload = r.json()
        except ValueError:
            r.raise_for_status()
            raise RuntimeError(f"Telegram {method} returned non-JSON response (HTTP {r.status_code}).")
        if isinstance(payload, dict) and payload.get("ok") is False:
            self.send_started = False
            description = str(payload.get("description") or "Telegram API rejected the request")
            raise RuntimeError(f"Telegram {method} rejected (HTTP {r.status_code}): {description}")
        r.raise_for_status()
        if not isinstance(payload, dict) or not payload.get("ok"):
            raise RuntimeError(f"Telegram {method} returned an invalid API response (HTTP {r.status_code}).")
        return payload.get("result")

    def send_message(self, chat, text, parse_mode="HTML", link_preview=False):
        return self.call("sendMessage", {
            "chat_id": chat, "text": text, "parse_mode": parse_mode,
            "disable_web_page_preview": str(not link_preview).lower()
        }, timeout=45)

    def send_post_media(self, chat, images, videos, caption):
        """Send one post's photos then videos as contiguous Telegram media groups."""
        media = [("photo", path) for path in images] + [("video", path) for path in videos]
        if not media:
            return []

        results = []
        for offset in range(0, len(media), 10):
            batch = media[offset:offset + 10]
            batch_caption = caption if offset == 0 else ""
            if len(batch) == 1:
                kind, path = batch[0]
                method = "sendPhoto" if kind == "photo" else "sendVideo"
                field = "photo" if kind == "photo" else "video"
                data = {"chat_id": chat}
                if batch_caption:
                    data.update({"caption": batch_caption, "parse_mode": "HTML"})
                if kind == "video":
                    data["supports_streaming"] = "true"
                with open(path, "rb") as f:
                    results.append(self.call(
                        method, data=data,
                        files={field: (os.path.basename(path), f)}, timeout=900
                    ))
                continue

            media_payload = []
            file_handles = []
            files = {}
            try:
                for index, (kind, path) in enumerate(batch):
                    attach_name = f"file{index}"
                    item = {"type": kind, "media": f"attach://{attach_name}"}
                    if index == 0 and batch_caption:
                        item["caption"] = batch_caption
                        item["parse_mode"] = "HTML"
                    media_payload.append(item)
                    handle = open(path, "rb")
                    file_handles.append(handle)
                    files[attach_name] = (os.path.basename(path), handle)
                results.append(self.call(
                    "sendMediaGroup",
                    data={"chat_id": chat, "media": json.dumps(media_payload)},
                    files=files, timeout=900
                ))
            finally:
                for handle in file_handles:
                    handle.close()
        return results


def build_post_caption(title, cfg):
    tg = cfg.get("telegram") or {}
    wm = tg.get("watermark", "")
    link = tg.get("watermark_link") or ""
    caption = html_mod.escape(title or "")
    if wm:
        if link:
            caption += f'\n<a href="{html_mod.escape(link)}">{html_mod.escape(wm)}</a>'
        else:
            caption += f"\n{html_mod.escape(wm)}"
    return caption[:1024]


async def tg_send_post(client, chat, title, images, videos, cfg):
    # Send the title as its own Telegram message first, then photos, then videos.
    title_text = build_post_caption(title, cfg)
    await asyncio.to_thread(client.send_message, chat, title_text)
    await asyncio.to_thread(client.send_post_media, chat, images, videos, "")


# --------------------------------------------------------------------------
# GoFile uploads (optional; Telegram delivery must continue if this fails)
# --------------------------------------------------------------------------

GOFILE_API = "https://api.gofile.io"
GOFILE_UPLOAD = "https://upload.gofile.io/uploadfile"
GOFILE_ACCOUNT_CACHE = {}


def gofile_accounts():
    """Load numbered per-token secrets; retain legacy JSON/raw secret support."""
    accounts = []
    seen_tokens = set()
    seen_names = set()

    def add_account(name, token, sites=None):
        token = str(token or "").strip()
        name = str(name or "").strip()
        if not token or token in seen_tokens:
            return
        if not name:
            name = f"gofile{len(accounts) + 1}"
        # Names are used as stable DB keys; avoid collisions with legacy entries.
        base_name = name
        suffix = 2
        while name in seen_names:
            name = f"{base_name}_{suffix}"
            suffix += 1
        seen_tokens.add(token)
        seen_names.add(name)
        accounts.append({
            "name": name,
            "token": token,
            "sites": [str(x).strip() for x in (sites or []) if str(x).strip()],
        })

    # Preferred setup: create one GitHub Actions secret per token.
    # Add GOFILE_TOKEN_1, GOFILE_TOKEN_2, ... as needed (up to 50 slots).
    for index in range(1, 51):
        add_account(f"gofile{index}", os.environ.get(f"GOFILE_TOKEN_{index}", ""))

    # Backward compatibility: keep the existing GOFILE_ACCOUNTS_JSON secret usable.
    raw = os.environ.get("GOFILE_ACCOUNTS_JSON", "").strip()
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = [{"name": "legacy_default", "token": raw}]
        if isinstance(parsed, dict):
            parsed = parsed.get("accounts") or [parsed]
        if not isinstance(parsed, list):
            raise ValueError("GOFILE_ACCOUNTS_JSON must be a JSON list of account objects.")
        for item in parsed:
            if isinstance(item, dict):
                add_account(item.get("name") or "legacy_default",
                            item.get("token"), item.get("sites"))
    return accounts


def gofile_api(method, path, token, payload=None):
    headers = {"Authorization": "Bearer " + token}
    url = GOFILE_API + path
    if method == "GET":
        response = HTTP.get(url, headers=headers, timeout=40)
    else:
        response = HTTP.request(method, url, headers=headers, json=payload, timeout=40)
    response.raise_for_status()
    data = response.json() or {}
    if data.get("status") != "ok":
        raise RuntimeError("GoFile API returned " + str(data.get("status") or "unknown error"))
    return data.get("data") or {}


def gofile_account_root(account):
    token = account["token"]
    cache_key = hashlib.sha256(token.encode("utf-8")).hexdigest()
    if cache_key not in GOFILE_ACCOUNT_CACHE:
        identity = gofile_api("GET", "/accounts/getid", token)
        account_id = identity.get("id")
        if not account_id:
            raise RuntimeError("GoFile did not return account ID.")
        details = gofile_api("GET", "/accounts/" + str(account_id), token)
        root = details.get("rootFolder")
        if not root:
            raise RuntimeError("GoFile did not return rootFolder.")
        GOFILE_ACCOUNT_CACHE[cache_key] = root
    return GOFILE_ACCOUNT_CACHE[cache_key]


def gofile_upload_post_media(conn, site_name, post_id, videos, images):
    """Upload videos first, then pictures, into one Sulasok_official folder per post."""
    media = []
    for kind, paths, extension, mime_type in (
        ("video", videos or [], ".mp4", "video/mp4"),
        ("picture", images or [], ".jpg", "image/jpeg"),
    ):
        for index, path in enumerate(paths, 1):
            numbered = f"_{index:02d}" if len(paths) > 1 else ""
            media.append((kind, path, f"TG: @Sulasok_official{numbered}{extension}", mime_type))

    if not media:
        return None, 0
    accounts = gofile_accounts()
    if not accounts:
        log("[gofile] GOFILE_ACCOUNTS_JSON missing; skipping media mirror")
        return None, 0

    # Reuse the account already attached to an existing post folder.
    row = conn.execute(
        "SELECT account_name, folder_id, folder_url FROM gofile_posts WHERE site=? AND post_id=?",
        (site_name, post_id),
    ).fetchone()

    eligible = [a for a in accounts if site_name in a["sites"]] or accounts
    if row and row[1] and row[2]:
        account = next((a for a in eligible if a["name"] == row[0]), None)
        if account is None:
            log(f"[gofile] saved folder for {site_name}#{post_id} belongs to account "
                f"{row[0]!r}, which is not configured; leaving existing folder untouched")
            return None, 0
        # Preserve the existing folder and its owning account.
        folder_id, folder_url = row[1], row[2]
    else:
        # Balance NEW post folders across configured eligible accounts. This is
        # deterministic and does not rotate accounts in response to quota/rate-limit errors.
        usage = {
            name: count for name, count in conn.execute(
                "SELECT account_name, COUNT(*) FROM gofile_posts "
                "WHERE account_name IS NOT NULL GROUP BY account_name"
            ).fetchall()
        }
        account = min(eligible, key=lambda a: (usage.get(a["name"], 0), a["name"]))
        root = gofile_account_root(account)
        folder = gofile_api("POST", "/contents/createFolder", account["token"], {
            "parentFolderId": root,
            "folderName": "TG: @Sulasok_official",
            "public": True,
        })
        folder_id = folder.get("id")
        code = folder.get("code")
        if not folder_id or not code:
            raise RuntimeError("GoFile folder creation did not return folder ID/share code.")
        folder_url = "https://gofile.io/d/" + str(code)
        stamp = now_iso()
        conn.execute(
            "INSERT OR REPLACE INTO gofile_posts(site,post_id,account_name,folder_id,folder_url,created_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?)",
            (site_name, post_id, account["name"], folder_id, folder_url, stamp, stamp),
        )
        conn.commit()

    uploaded = 0
    for kind, path, file_name, mime_type in media:
        exists = conn.execute(
            "SELECT 1 FROM gofile_files WHERE site=? AND post_id=? AND file_name=?",
            (site_name, post_id, file_name),
        ).fetchone()
        if exists:
            uploaded += 1
            continue
        try:
            with open(path, "rb") as handle:
                response = HTTP.post(
                    GOFILE_UPLOAD,
                    headers={"Authorization": "Bearer " + account["token"]},
                    data={"folderId": folder_id},
                    files={"file": (file_name, handle, mime_type)},
                    timeout=(30, 1800),
                )
            response.raise_for_status()
            result = response.json() or {}
            if result.get("status") != "ok":
                raise RuntimeError("GoFile upload returned " + str(result.get("status") or "unknown error"))
            file_data = result.get("data") or {}
            if not file_data.get("id"):
                raise RuntimeError("GoFile upload response missing file ID.")
            conn.execute(
                "INSERT OR REPLACE INTO gofile_files(site,post_id,file_name,file_id,uploaded_at) "
                "VALUES(?,?,?,?,?)",
                (site_name, post_id, file_name, file_data["id"], now_iso()),
            )
            conn.execute(
                "UPDATE gofile_posts SET updated_at=? WHERE site=? AND post_id=?",
                (now_iso(), site_name, post_id),
            )
            conn.commit()
            uploaded += 1
            log(f"  [gofile] uploaded {kind}: {file_name}")
        except Exception as exc:
            log(f"  [gofile] upload failed for {file_name}: {type(exc).__name__}: {exc}")
    return (folder_url if uploaded else None), uploaded


# --------------------------------------------------------------------------
# main loop
# --------------------------------------------------------------------------

def fetch_detail(site, base, pid, url=""):
    if is_wp(site):
        return wp_fetch_detail(base, pid, url=url)
    r = HTTP.get(f"{base}/api/posts/{pid}", headers={"Accept": "application/json"}, timeout=40)
    r.raise_for_status()
    return (r.json() or {}).get("data") or {}


def site_base(cfg, name):
    for s in cfg.get("sites") or []:
        if s.get("name") == name:
            return s["base_url"].rstrip("/")
    return ""


def claim_next(conn, cfg):
    env_max = os.environ.get("MAX_POSTS_PER_RUN", "").strip()
    max_posts = int(env_max) if env_max else int((cfg.get("run") or {}).get("max_posts_per_run", 1))
    # A previous run may have stopped after Telegram accepted a send but before
    # SQLite was updated. Never auto-retry that ambiguous item.
    conn.execute("UPDATE posts SET status='uncertain', error='previous run interrupted while sending' WHERE status='sending'")
    rows = conn.execute(
        "SELECT site, post_id, url, title, date, attempts FROM posts "
        "WHERE status='pending' ORDER BY date DESC, post_id DESC LIMIT ?", (max_posts,)).fetchall()
    for r in rows:
        conn.execute("UPDATE posts SET status='sending' WHERE site=? AND post_id=?", (r[0], r[1]))
    conn.commit()
    return rows


def mark_sent(conn, site, pid, title, note=None):
    stamp = now_iso()
    conn.execute("UPDATE posts SET status='sent', sent_at=?, error=? WHERE site=? AND post_id=?",
                 (stamp, note, site, pid))
    h = title_hash(title)
    if h:
        conn.execute("INSERT OR IGNORE INTO titles(title_hash, site, post_id, at) VALUES(?,?,?,?)",
                     (h, site, pid, stamp))
    conn.commit()


def mark_uncertain(conn, site, pid, reason):
    conn.execute("UPDATE posts SET status='uncertain', error=? WHERE site=? AND post_id=?",
                 ((reason or "ambiguous Telegram send")[:500], site, pid))
    conn.commit()


def mark_skipped(conn, site, pid, reason):
    conn.execute("UPDATE posts SET status='skipped', error=? WHERE site=? AND post_id=?",
                 (reason, site, pid))
    conn.commit()


def mark_failed(conn, site, pid, err, max_attempts):
    row = conn.execute("SELECT attempts FROM posts WHERE site=? AND post_id=?", (site, pid)).fetchone()
    attempts = (row[0] if row else 0) + 1
    status = "failed" if attempts >= max_attempts else "pending"
    conn.execute("UPDATE posts SET attempts=?, status=?, error=? WHERE site=? AND post_id=?",
                 (attempts, status, (err or "")[:500], site, pid))
    conn.commit()


def is_dup_title(conn, title):
    h = title_hash(title)
    if not h:
        return False
    return conn.execute("SELECT 1 FROM titles WHERE title_hash=?", (h,)).fetchone() is not None


async def process_post(conn, cfg, row, base, dry, client, chat):
    site_name, pid, url, title, date, attempts = row
    site = next((x for x in (cfg.get("sites") or []) if x.get("name") == site_name), {})
    d = fetch_detail(site, base, pid, url=url or "")
    title = (d.get("title") or title or "").strip()
    if is_wp(site):
        url = d.get("link") or url
    else:
        model = d.get("primaryModelSlug") or ""
        slug = d.get("slug") or ""
        if model and slug:
            url = f"{base}/{model}/post/{slug}"

    prefix = f"{site_name}_{pid}"
    tmp = tempfile.mkdtemp(prefix=f"post_{prefix}_")
    try:
        log(f"  [{site_name}#{pid}] {title[:70]}")
        images = fetch_images(cfg, base, d, tmp, prefix)
        videos = fetch_videos(cfg, base, d, tmp, prefix)
        log(f"  [{site_name}#{pid}] media: {len(images)} images, {len(videos)} videos")
        if not images and not videos:
            raise RuntimeError("walang na-process na media")

        if dry:
            outdir = os.path.join(OUT_DIR, prefix)
            os.makedirs(outdir, exist_ok=True)
            with open(os.path.join(outdir, "title.txt"), "w", encoding="utf-8") as f:
                f.write(f"{title}\n{url}\n")
            for p in images + videos:
                shutil.copy2(p, outdir)
            log(f"  [dry-run] saved -> {outdir}")
            return True, url

        # Keep the existing Telegram order: title, pictures, then videos.
        await tg_send_post(client, chat, title, images, videos, cfg)

        # Mirror the same video files to one GoFile folder per source post.
        # GoFile failures are non-fatal and must never undo Telegram delivery.
        try:
            gofile_url, uploaded_count = gofile_upload_post_media(
                conn, site_name, pid, videos, images
            )
            if gofile_url:
                total_media = len(videos) + len(images)
                link_text = f"GoFile folder ({uploaded_count}/{total_media} media): {gofile_url}"
                try:
                    await asyncio.to_thread(client.send_message, chat, link_text)
                except Exception as send_exc:
                    log(f"  [gofile] folder link Telegram send failed: {send_exc}")
            elif videos or images:
                log(f"  [gofile] no media uploaded for {site_name}#{pid}; Telegram post remains sent")
        except Exception as gofile_exc:
            log(f"  [gofile] non-fatal error for {site_name}#{pid}: {type(gofile_exc).__name__}: {gofile_exc}")
        return True, url
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


async def run_all(cfg, listing_results=None):
    os.makedirs(STATE_DIR, exist_ok=True)
    conn = sqlite3.connect(STATE_DB)
    init_db(conn)
    dry = is_dry(cfg)
    budget_min = float((cfg.get("run") or {}).get("time_budget_minutes", 0) or 0)
    start_ts = time.monotonic()
    only_sites = {x.strip() for x in os.environ.get("ONLY_SITES", "").split(",") if x.strip()}
    if only_sites:
        cfg["sites"] = [s for s in (cfg.get("sites") or []) if s.get("name") in only_sites]
    max_videos_env = os.environ.get("MAX_VIDEOS_PER_POST", "").strip()
    if max_videos_env:
        cfg.setdefault("media", {})["max_videos_per_post"] = int(max_videos_env)
    log(f"start — dry_run={dry}, sites={len(cfg.get('sites') or [])}")

    for site in cfg.get("sites") or []:
        try:
            n = discover(conn, site, cfg, listing_results=listing_results)
            log(f"[discover] {site.get('name')}: +{n} bago sa queue")
        except Exception as e:
            log(f"[discover] {site.get('name')} ERROR: {type(e).__name__}: {e}")

    # Authenticate before claiming queue rows. If Telegram credentials/API are
    # unavailable, pending posts must remain pending for the next run.
    client = None
    chat = None
    if not dry:
        client = BotAPI(cfg)
        chat = client.chat

    rows = claim_next(conn, cfg)
    log(f"[queue] {len(rows)} post ang ipoproseso ngayong run")

    # Reconcile posts confirmed sent by a previous run whose SQLite commit
    # was rejected by GitHub. These are marked sent locally without reposting.
    already_sent_overrides = set()
    for item in (cfg.get("run") or {}).get("already_sent_overrides") or []:
        try:
            already_sent_overrides.add((str(item["site"]), int(item["post_id"])))
        except (KeyError, TypeError, ValueError):
            log(f"[config] ignoring invalid already_sent_overrides entry: {item!r}")

    max_attempts = int((cfg.get("run") or {}).get("max_attempts", 3))
    delay_posts = float((cfg.get("telegram") or {}).get("delay_between_posts", 20) or 0)

    try:
        for idx, row in enumerate(rows):
            site_name, pid, url, title, date, attempts = row
            if (site_name, int(pid)) in already_sent_overrides:
                mark_sent(conn, site_name, pid, title,
                          note="reconciled: confirmed sent in earlier run; not reposted")
                log(f"[reconcile-sent] {site_name}#{pid} marked sent without Telegram send")
                continue
            if budget_min and (time.monotonic() - start_ts) > budget_min * 60:
                # huwag simulan ang bagong post kung malapit na sa timeout ng job
                rest = rows[idx:]
                for r2 in rest:
                    conn.execute("UPDATE posts SET status='pending' WHERE site=? AND post_id=?",
                                 (r2[0], r2[1]))
                conn.commit()
                log(f"[budget] lumagpas sa {budget_min:g} min — {len(rest)} post itinabi sa susunod na run")
                break
            base = site_base(cfg, site_name)
            if is_dup_title(conn, title):
                mark_skipped(conn, site_name, pid, "duplicate title")
                log(f"[skip] {site_name}#{pid} duplicate title")
                continue
            try:
                if client:
                    client.send_started = False
                ok, final_url = await process_post(conn, cfg, row, base, dry, client, chat)
                err = ""
            except Exception as e:
                ok, err = False, f"{type(e).__name__}: {e}"
                log(f"[error] {site_name}#{pid}: {err}")
            if ok:
                if dry:
                    # dry-run: huwag i-mark na sent para ma-post pa sa tunay na run
                    conn.execute("UPDATE posts SET status='pending' WHERE site=? AND post_id=?",
                                 (site_name, pid))
                    conn.commit()
                    log(f"[dry] {site_name}#{pid} OK (nanatiling pending)")
                else:
                    mark_sent(conn, site_name, pid, title)
                    log(f"[sent] {site_name}#{pid}")
            elif dry:
                conn.execute("UPDATE posts SET status='pending' WHERE site=? AND post_id=?",
                             (site_name, pid))
                conn.commit()
                log(f"[dry-fail] {site_name}#{pid}: {err}")
            else:
                if client and client.send_started:
                    mark_uncertain(conn, site_name, pid, err)
                    log(f"[uncertain] {site_name}#{pid}: may have reached Telegram; manual review required")
                else:
                    mark_failed(conn, site_name, pid, err, max_attempts)
                    log(f"[failed] {site_name}#{pid} (attempt {attempts + 1}/{max_attempts})")
            if delay_posts and idx < len(rows) - 1:
                await asyncio.sleep(delay_posts)
    finally:
        conn.close()
    log("done")


def load_backfill_cursors():
    """Read existing cursors without deleting or resetting the SQLite database."""
    os.makedirs(STATE_DIR, exist_ok=True)
    conn = sqlite3.connect(STATE_DB)
    try:
        init_db(conn)
        rows = conn.execute("SELECT site, backfill_page FROM site_state").fetchall()
        return {name: page for name, page in rows}
    finally:
        conn.close()


def main():
    cfg = load_config()
    validate_config(cfg)

    sites = cfg.get("sites") or []
    only_sites = {x.strip() for x in os.environ.get("ONLY_SITES", "").split(",") if x.strip()}
    if only_sites:
        sites = [site for site in sites if site.get("name") in only_sites]

    cursors = load_backfill_cursors()
    backfill_pages = int((cfg.get("run") or {}).get("backfill_pages_per_run", 1))
    log(f"[scrapy] crawling listing APIs for {len(sites)} configured site(s)")
    listing_results = run_scrapy_discovery(
        sites,
        backfill_cursors=cursors,
        backfill_pages=backfill_pages if (cfg.get("run") or {}).get("backfill_enabled", True) else 0,
    )
    log(f"[scrapy] received {len(listing_results)} listing page result(s)")
    asyncio.run(run_all(cfg, listing_results=listing_results))


if __name__ == "__main__":
    main()