"""Scrapy-based listing API crawler for configured Manila Western sources."""
import json
from urllib.parse import urljoin

import scrapy
from scrapy.crawler import CrawlerProcess


USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)


class ApiListingSpider(scrapy.Spider):
    name = "manila_api_listing"

    def __init__(
        self,
        sites=None,
        backfill_cursors=None,
        backfill_pages=1,
        results=None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.sites = sites or []
        self.backfill_cursors = backfill_cursors or {}
        self.backfill_pages = max(0, int(backfill_pages or 0))
        self.results = results if results is not None else {}

    def start_requests(self):
        for site in self.sites:
            name = site["name"]
            base = site["base_url"].rstrip("/") + "/"
            url = urljoin(base, "api/posts?page=1")
            yield scrapy.Request(
                url,
                callback=self.parse_listing,
                errback=self.request_failed,
                headers={"Accept": "application/json"},
                meta={"site_name": name, "base_url": base.rstrip("/"), "page": 1},
                dont_filter=True,
            )

    def parse_listing(self, response):
        name = response.meta["site_name"]
        base = response.meta["base_url"]
        page = int(response.meta["page"])

        try:
            payload = json.loads(response.text or "{}")
            data = payload.get("data") or {}
            videos = data.get("videos") or []
            pagination = data.get("pagination") or {}
            if not isinstance(videos, list):
                raise ValueError("data.videos is not a list")
            if not isinstance(pagination, dict):
                pagination = {}
        except Exception as exc:
            self.results[(name, page)] = {"error": f"{type(exc).__name__}: {exc}"}
            self.logger.error("Could not parse %s page %s: %s", name, page, exc)
            return

        self.results[(name, page)] = {
            "videos": videos,
            "pagination": pagination,
        }
        self.logger.info(
            "Scraped listing %s page %s: %s records",
            name,
            page,
            len(videos),
        )

        if page != 1 or self.backfill_pages <= 0:
            return

        total_pages = int(pagination.get("totalPages") or 0)
        if total_pages <= 1:
            return

        next_page = max(2, int(self.backfill_cursors.get(name, 2) or 2))
        if next_page > total_pages:
            next_page = 2

        # Avoid downloading the same page repeatedly when backfill_pages is
        # greater than the number of available historical pages.
        pages = []
        for _ in range(min(self.backfill_pages, total_pages - 1)):
            if next_page > total_pages:
                next_page = 2
            pages.append(next_page)
            next_page += 1

        self.results[(name, 1)]["backfill_pages"] = pages
        self.results[(name, 1)]["next_backfill_page"] = next_page

        for backfill_page in pages:
            url = urljoin(base + "/", f"api/posts?page={backfill_page}")
            yield scrapy.Request(
                url,
                callback=self.parse_listing,
                errback=self.request_failed,
                headers={"Accept": "application/json"},
                meta={
                    "site_name": name,
                    "base_url": base,
                    "page": backfill_page,
                },
                dont_filter=True,
            )

    def request_failed(self, failure):
        request = failure.request
        name = request.meta.get("site_name", "unknown")
        page = int(request.meta.get("page", 1))
        error = failure.getErrorMessage()
        self.results[(name, page)] = {"error": error}
        self.logger.error("Request failed for %s page %s: %s", name, page, error)


def run_scrapy_discovery(sites, backfill_cursors=None, backfill_pages=1):
    """Fetch listing pages concurrently with Scrapy; return {(site, page): data}."""
    api_sites = [
        site for site in (sites or [])
        if str(site.get("type") or "").strip().lower() not in ("wordpress", "wp")
    ]
    if not api_sites:
        return {}

    results = {}
    process = CrawlerProcess(
        settings={
            "USER_AGENT": USER_AGENT,
            "ROBOTSTXT_OBEY": False,
            "LOG_ENABLED": True,
            "LOG_LEVEL": "WARNING",
            "TELNETCONSOLE_ENABLED": False,
            "DOWNLOAD_TIMEOUT": 40,
            "CONCURRENT_REQUESTS": 12,
            "CONCURRENT_REQUESTS_PER_DOMAIN": 2,
            "DOWNLOAD_DELAY": 0.25,
            "RETRY_ENABLED": True,
            "RETRY_TIMES": 2,
            "COOKIES_ENABLED": True,
        }
    )
    process.crawl(
        ApiListingSpider,
        sites=api_sites,
        backfill_cursors=backfill_cursors or {},
        backfill_pages=backfill_pages,
        results=results,
    )
    process.start(stop_after_crawl=True)
    return results
