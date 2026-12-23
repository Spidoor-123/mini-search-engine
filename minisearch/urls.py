"""URL normalization, so that different spellings of one address are crawled once."""

import ipaddress
from urllib.parse import urljoin

from yarl import URL

MAX_URL_LENGTH = 2000
TRACKING_PARAMS = {"gclid", "fbclid", "msclkid", "mc_cid", "mc_eid", "igshid"}
SKIP_EXTENSIONS = tuple(
    ".7z .avi .bmp .bz2 .css .csv .dmg .doc .docx .epub .exe .gif .gz .ico .iso .jar .jpeg .jpg "
    ".js .json .mov .mp3 .mp4 .mpeg .ogg .pdf .png .ppt .pptx .rar .rss .svg .tar .tgz .tif "
    ".tiff .ttf .wav .webm .webp .whl .woff .woff2 .xls .xlsx .xml .xz .zip".split()
)


def canonicalize(href: str, base: str | None = None) -> str | None:
    """Return the canonical absolute URL, or None if it is not a crawlable web page."""
    try:
        url = URL(urljoin(base, href.strip()) if base else href.strip())
        if url.scheme not in ("http", "https") or not url.host:
            return None
        if url.user or url.password or url.path.lower().endswith(SKIP_EXTENSIONS):
            return None
        params = sorted(
            (k, v)
            for k, v in url.query.items()
            if k.lower() not in TRACKING_PARAMS and not k.lower().startswith("utm_")
        )
        url = url.with_fragment(None).with_query(params or None)
        if url.is_default_port():
            url = url.with_port(None)
        if url.raw_path in ("", "/"):  # http://a.com and http://a.com/ are the same page
            url = url.with_path("/", keep_query=True)
        result = str(url)
    except (ValueError, TypeError):
        return None
    return result if len(result) <= MAX_URL_LENGTH else None


def origin(url: str) -> str:
    """scheme://host[:port], the unit robots.txt and rate limits apply to."""
    return str(URL(url).origin())


def is_public_address(host: str) -> bool:
    """False for literal addresses inside private, loopback or link-local networks."""
    try:
        return ipaddress.ip_address(host).is_global
    except ValueError:
        return True  # a name: checked again when it is resolved
