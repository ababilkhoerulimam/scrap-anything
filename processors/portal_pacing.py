"""Per-domain traffic shaping shared by the backfill and topic harvest workers.

Self-hosted WordPress or low-resource VPS portals require slower request pacing
to prevent upstream HTTP 429/504 errors while CDN portals run unthrottled.
"""

from typing import Final

SLOW_PORTAL_DOMAINS: Final = frozenset({
    "niaga.asia",
    "balipost.com",
    "bantennews.co.id",
    "fajar.co.id",
    "beritajatim.com",
    "rri.co.id",
    "pikiran-rakyat.com",
    "merahputih.com",
    "suaramerdeka.com",
})
