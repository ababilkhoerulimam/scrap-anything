"""
Catalog Registry and Auto-Routing Resolver for Indonesian Media Portals.
Maps declarative topic presets and domains to concrete sitemap and WP-REST endpoints
using empirical fingerprints from the expanded Indonesian news portal catalog.
"""

from __future__ import annotations
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from processors.http_client import default_http_client
from processors.topic_config import TopicConfig, PortalEntry


@dataclass
class ResolvedPortal:
    """A concrete portal crawler target with verified endpoints and extraction adapter."""
    domain: str
    name: str
    adapter: str  # "sitemap" or "wordpress_rest"
    sitemap_url: Optional[str] = None
    wp_api_base: Optional[str] = None
    region: Optional[str] = None
    tier: int = 1

    @property
    def portal_id(self) -> str:
        return self.domain.replace(".", "_").replace("-", "_")


CATALOG_PATH = Path("config/portals_catalog.json")
FINGERPRINTS_PATH = Path("config/portal_fingerprints.json")


def _preferred_sitemap(active_sitemaps: List[str]) -> Optional[str]:
    """Picks the sitemap to use from a fingerprint's list.

    A root /sitemap.xml on a WordPress site is often a stale export from a
    third-party generator; niaga.asia's held only the homepage while
    wp-sitemap.xml listed 23 child sitemaps. A news sitemap keeps priority
    because it carries titles and publication dates.
    """
    if not active_sitemaps:
        return None
    first = active_sitemaps[0]
    if first.rstrip("/").endswith("/sitemap.xml"):
        for candidate in active_sitemaps:
            if "wp-sitemap" in candidate:
                return candidate
    return first


class PortalCatalogRegistry:
    """In-memory index of all fingerprinted Indonesian portals."""

    def __init__(self, catalog_file: Optional[Path] = None, fingerprints_file: Optional[Path] = None):
        self.catalog_file = catalog_file or CATALOG_PATH
        self.fingerprints_file = fingerprints_file or FINGERPRINTS_PATH
        self._fingerprints: Dict[str, Dict[str, Any]] = {}
        self._catalog: Dict[str, Dict[str, Any]] = {}
        self._load_datasets()

    def _load_datasets(self):
        """Loads and indexes portal catalog and technical fingerprints."""
        if self.fingerprints_file.exists():
            try:
                with open(self.fingerprints_file, "r", encoding="utf-8") as f:
                    fp_list = json.load(f)
            except (OSError, ValueError) as exc:
                raise ValueError(f"Invalid fingerprints JSON in {self.fingerprints_file}: {exc}") from exc
            if not isinstance(fp_list, list):
                raise ValueError(f"Fingerprints file {self.fingerprints_file} must contain a JSON list")
            for item in fp_list:
                if not isinstance(item, dict):
                    raise ValueError(f"Fingerprints file {self.fingerprints_file} has a non-object entry")
                dom = str(item.get("domain", "")).lower()
                if dom:
                    self._fingerprints[dom] = item

        if self.catalog_file.exists():
            try:
                with open(self.catalog_file, "r", encoding="utf-8") as f:
                    cat_data = json.load(f)
            except (OSError, ValueError) as exc:
                raise ValueError(f"Invalid catalog JSON in {self.catalog_file}: {exc}") from exc
            if not isinstance(cat_data, dict):
                raise ValueError(f"Catalog file {self.catalog_file} must contain a JSON object")
            portals = cat_data.get("portals", [])
            if not isinstance(portals, list):
                raise ValueError(f"Catalog file {self.catalog_file} field 'portals' must be a list")
            for item in portals:
                if not isinstance(item, dict):
                    raise ValueError(f"Catalog file {self.catalog_file} has a non-object portal entry")
                dom = str(item.get("domain", "")).lower()
                if dom:
                    self._catalog[dom] = item


    def resolve_domain(self, domain: str, overrides: Optional[Dict[str, Any]] = None) -> ResolvedPortal:
        """
        Auto-resolves a domain into a concrete ResolvedPortal instance.
        Infers adapter (sitemap vs WP-REST), endpoints, and regional metadata.
        """
        dom = domain.strip().lower()
        if "://" in dom:
            dom = dom.split("://", 1)[1]
        dom = dom.split("/")[0].split(":")[0]

        ovr = overrides or {}
        fp = self._fingerprints.get(dom, {})
        cat = self._catalog.get(dom, {})

        name = ovr.get("name") or fp.get("name") or cat.get("name") or dom
        region = ovr.get("region")
        tier = ovr.get("tier") or fp.get("tier") or cat.get("tier") or 2

        # 1. Determine adapter
        explicit_adapter = ovr.get("adapter")
        if explicit_adapter and explicit_adapter != "auto":
            adapter = explicit_adapter
        elif fp.get("has_wp_json") and fp.get("wp_json_endpoint"):
            adapter = "wordpress_rest"
        else:
            adapter = "sitemap"

        # 2. Determine endpoints
        sitemap_url = ovr.get("sitemap_url")
        if not sitemap_url:
            sitemap_url = _preferred_sitemap(fp.get("active_sitemaps", []))
            if not sitemap_url:
                sitemap_url = f"https://{dom}/sitemap.xml"

        wp_api_base = ovr.get("wp_api_base")
        if not wp_api_base:
            wp_api_base = fp.get("wp_json_endpoint") or f"https://{dom}/wp-json/wp/v2"

        return ResolvedPortal(
            domain=dom,
            name=name,
            adapter=adapter,
            sitemap_url=sitemap_url,
            wp_api_base=wp_api_base,
            region=region,
            tier=tier,
        )


default_catalog = PortalCatalogRegistry()

# Cache of domain -> WP-REST base. Populated lazily so importing this module stays cheap.
_wp_api_cache: Dict[str, Optional[str]] = {}

WP_PROBE_CACHE_PATH = Path("data/state/wp_rest_probe.json")
_wp_probe_cache: Optional[Dict[str, bool]] = None


def reset_wp_probe_cache() -> None:
    """Drops the in-memory probe cache and the derived WP-REST base cache."""
    global _wp_probe_cache
    _wp_probe_cache = None
    _wp_api_cache.clear()


def _load_wp_probe_cache() -> Dict[str, bool]:
    global _wp_probe_cache
    if _wp_probe_cache is None:
        try:
            data = json.loads(WP_PROBE_CACHE_PATH.read_text(encoding="utf-8"))
            _wp_probe_cache = {str(k): bool(v) for k, v in data.items()} if isinstance(data, dict) else {}
        except (OSError, ValueError):
            _wp_probe_cache = {}
    return _wp_probe_cache


def _save_wp_probe_cache(cache: Dict[str, bool]) -> None:
    try:
        WP_PROBE_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = WP_PROBE_CACHE_PATH.with_suffix(WP_PROBE_CACHE_PATH.suffix + ".tmp")
        tmp.write_text(json.dumps(cache, indent=1, sort_keys=True), encoding="utf-8")
        os.replace(tmp, WP_PROBE_CACHE_PATH)
    except OSError:
        pass


def _normalize_domain(domain: str) -> str:
    dom = (domain or "").strip().lower()
    if "://" in dom:
        dom = dom.split("://", 1)[1]
    return dom.split("/")[0].split(":")[0]


def probe_wp_rest(
    domain: str,
    wp_api_base: Optional[str] = None,
    timeout: float = 6.0,
) -> bool:
    """True when the portal serves a WordPress REST posts endpoint.

    Fingerprints only cover a handful of portals; probing the rest at runtime
    finds WordPress sites the fingerprint file missed. Results persist in
    WP_PROBE_CACHE_PATH so each domain is probed once. A network error is not
    cached, so a transient failure does not blacklist a portal.
    """
    dom = _normalize_domain(domain)
    if not dom:
        return False
    cache = _load_wp_probe_cache()
    if dom in cache:
        return cache[dom]
    base = (wp_api_base or f"https://{dom}/wp-json/wp/v2").rstrip("/")
    if not base.endswith("/posts"):
        base = f"{base}/posts"
    url = f"{base}?per_page=1&_fields=link"
    try:
        status, body, _ = default_http_client.fetch(url, timeout=timeout, use_jitter=False)
    except Exception:
        return False
    if status == 0:
        return False
    available = False
    if status == 200 and body:
        try:
            data = json.loads(body.decode("utf-8", "replace"))
            available = isinstance(data, list)
        except ValueError:
            available = False
    cache[dom] = available
    _save_wp_probe_cache(cache)
    return available


def _lookup_wp_portal(domain: str, catalog: PortalCatalogRegistry) -> Optional[ResolvedPortal]:
    """Walks up the domain labels until a portal known to expose WP-REST is found.

    Article URLs frequently sit on a subdomain (www.balipost.com) while the
    fingerprint is stored for the registrable domain (balipost.com).
    """
    labels = domain.split(".")
    for index in range(len(labels) - 1):
        portal = catalog.resolve_domain(".".join(labels[index:]))
        if portal.adapter == "wordpress_rest":
            return portal
    return None


def _probed_wp_api_base(domain: str) -> Optional[str]:
    """Returns the default WP-REST base when the cached probe marked the domain WP."""
    cache = _load_wp_probe_cache()
    if not cache:
        return None
    labels = domain.split(".")
    for index in range(len(labels) - 1):
        candidate = ".".join(labels[index:])
        if cache.get(candidate) is True:
            return f"https://{candidate}/wp-json/wp/v2"
    return None


def wp_api_base_for(
    domain: str,
    catalog: Optional[PortalCatalogRegistry] = None,
) -> Optional[str]:
    """Returns the WP-REST base URL for a domain, or None when it has no WP-REST.

    Single source of truth for "can this portal give us the article as JSON". The
    adapter check matters: resolve_domain always fills wp_api_base with a guessed
    default, but only a fingerprinted has_wp_json portal actually serves it.
    Cached probe results from probe_wp_rest() are consulted without network I/O.
    """
    key = _normalize_domain(domain)
    if not key:
        return None
    if catalog is not None:
        portal = _lookup_wp_portal(key, catalog)
        return portal.wp_api_base if portal else _probed_wp_api_base(key)
    if key in _wp_api_cache and _wp_api_cache[key]:
        return _wp_api_cache[key]
    portal = _lookup_wp_portal(key, default_catalog)
    base = portal.wp_api_base if portal else _probed_wp_api_base(key)
    _wp_api_cache[key] = base
    return base


# Predefined Topic Presets
CATALOG_PRESETS: Dict[str, List[str]] = {
    # 15 Tier-1 National Mainstream Portals
    "national_wire": [
        "antaranews.com",
        "detik.com",
        "kompas.com",
        "cnnindonesia.com",
        "tempo.co",
        "republika.co.id",
        "jawapos.com",
        "tribunnews.com",
        "tvonenews.com",
        "liputan6.com",
        "sindonews.com",
        "suara.com",
        "merdeka.com",
        "viva.co.id",
        "jpnn.com",
    ],

    # Regional Episenters & Local News Networks
    "regional_epicenters": [
        "kaltengpos.co",
        "riaupos.co",
        "pontianakpost.jawapos.com",
        "jambiekspres.co.id",
        "sumeks.co",
        "beritajatim.com",
        "harianjogja.com",
        "fajar.co.id",
        "banjarmasinpost.co.id",
        "bantennews.co.id",
        "balipost.com",
        "niaga.asia",
        "borneonews.co.id",
        "goriau.com",
    ],

    # Specialized Environmental & Policy Investigative Media
    "investigative_environment": [
        "mongabay.co.id",
        "betahita.id",
        "forestdigest.com",
        "projectmultatuli.org",
    ],

    # Complete 66 Indonesian News Portals Catalog
    "all_66_catalog": [
        "harianjogja.com", "detik.com", "antaranews.com", "beritajatim.com", "tvonenews.com",
        "kompas.com", "cnnindonesia.com", "tribunnews.com", "jawapos.com", "sindonews.com",
        "suara.com", "bolasport.com", "viva.co.id", "jpnn.com", "republika.co.id",
        "liputan6.com", "okezone.com", "skor.id", "merdeka.com", "inews.id",
        "tempo.co", "kumparan.com", "idntimes.com", "bola.net", "bola.com",
        "panditfootball.com", "football5star.com", "liga1skor.com", "ligaindonesiabaru.com", "indosport.com",
        "katadata.co.id", "bisnis.com", "kontan.co.id", "cnbcindonesia.com", "idxchannel.com",
        "tirto.id", "merahputih.com", "thejakartapost.com", "mediaindonesia.com", "koran-jakarta.com",
        "rmol.id", "fajar.co.id", "bantennews.co.id", "balipost.com", "nusabali.com",
        "pikiran-rakyat.com", "poskota.co.id", "suaramerdeka.com", "solopos.com", "rri.co.id",
        "tvrinews.com", "metrotvnews.com", "kompas.tv", "beritasatu.com", "radarsurabaya.jawapos.com",
        "radarjogja.jawapos.com", "radarbanyuwangi.jawapos.com", "radarmalang.jawapos.com", "radarsolo.jawapos.com",
        "kaltengpos.co", "riaupos.co", "jambiekspres.co.id", "sumeks.co", "borneonews.co.id",
        "goriau.com", "niaga.asia"
    ],

    # Expanded 118-portal catalog: original 66 + preset-only domains + new outlets
    "expanded_catalog": [
        "harianjogja.com", "detik.com", "antaranews.com", "beritajatim.com", "tvonenews.com",
        "kompas.com", "cnnindonesia.com", "tribunnews.com", "jawapos.com", "tempo.co",
        "suara.com", "sindonews.com", "okezone.com", "inews.id", "liputan6.com",
        "kumparan.com", "viva.co.id", "balipost.com", "merdeka.com", "republika.co.id",
        "bisnis.com", "jpnn.com", "pikiran-rakyat.com", "suaramerdeka.com", "nusabali.com",
        "beritasatu.com", "mediaindonesia.com", "metrotvnews.com", "poskota.co.id", "fajar.co.id",
        "rri.co.id", "idntimes.com", "voi.id", "merahputih.com", "surabayapagi.com",
        "kontan.co.id", "bantennews.co.id", "tvrinews.com", "ntvnews.id", "indopolitika.com",
        "tirto.id", "thejakartapost.com", "katadata.co.id", "cnbcindonesia.com", "idxchannel.com",
        "investor.id", "wartaekonomi.co.id", "idnfinancials.com", "swa.co.id", "ddtc.co.id",
        "rm.id", "rmol.id", "hukumonline.com", "mojok.co", "goodnewsfromindonesia.id",
        "theconversation.com", "projectmultatuli.org", "jakartaglobe.id", "cna.id", "dailysocial.id",
        "hipwee.com", "mongabay.co.id", "niaga.asia", "pantau.com", "selaras.co.id",
        "independen.id", "bola.com", "bola.net", "bolasport.com", "borneonews.co.id",
        "football5star.com", "goriau.com", "indosport.com", "jambiekspres.co.id", "kaltengpos.co",
        "kompas.tv", "koran-jakarta.com", "liga1skor.com", "ligaindonesiabaru.com", "panditfootball.com",
        "radarbanyuwangi.jawapos.com", "radarjogja.jawapos.com", "radarmalang.jawapos.com",
        "radarsolo.jawapos.com", "radarsurabaya.jawapos.com", "riaupos.co", "skor.id",
        "solopos.com", "sumeks.co", "banjarmasinpost.co.id", "pontianakpost.jawapos.com",
        "betahita.id", "forestdigest.com", "bloombergtechnoz.com", "marketeers.com", "validnews.id",
        "infobanknews.com", "inilah.com", "aktual.com", "jurnas.com", "pojoksatu.id",
        "kilat.com", "timesindonesia.co.id", "tek.id", "nu.or.id", "asumsi.id",
        "trenasia.id", "suarasurabaya.net", "krjogja.com", "harianmerapi.com", "beritajakarta.id",
        "batampos.co.id", "padangekspres.co.id", "manadopost.jawapos.com", "cenderawasihpos.jawapos.com",
        "radarsemarang.jawapos.com", "radarbali.jawapos.com", "radarkediri.jawapos.com",
    ],
}


def resolve_topic_portals(
    cfg: TopicConfig,
    catalog: Optional[PortalCatalogRegistry] = None
) -> List[ResolvedPortal]:
    """
    Expands declarative presets and explicit portal inclusions for a TopicConfig.
    Applies exclusions and resolves each portal's optimal extraction adapter.
    """
    cat = catalog or default_catalog
    resolved_map: Dict[str, ResolvedPortal] = {}
    exclude_set: Set[str] = set()

    # 1. Modern preset-driven configuration
    if cfg.portals:
        for ex in cfg.portals.exclude:
            exclude_set.add(ex.strip().lower())

        for p_name in cfg.portals.presets:
            preset_key = p_name.strip().lower()
            if preset_key not in CATALOG_PRESETS:
                raise ValueError(f"Unknown portal preset '{p_name}'")
            preset_domains = CATALOG_PRESETS[preset_key]
            for dom in preset_domains:
                if dom not in exclude_set and dom not in resolved_map:
                    resolved_map[dom] = cat.resolve_domain(dom)

        for inc in cfg.portals.include:
            if isinstance(inc, str):
                dom = inc.strip().lower()
                if dom not in exclude_set:
                    resolved_map[dom] = cat.resolve_domain(dom)
            elif isinstance(inc, PortalEntry):
                dom = inc.domain.strip().lower()
                if dom not in exclude_set:
                    resolved_map[dom] = cat.resolve_domain(dom, overrides=inc.model_dump())

    # 2. Legacy target_portals support (nested dictionary of portal lists)
    if cfg.target_portals:
        for cat_name, portal_list in cfg.target_portals.items():
            if isinstance(portal_list, list):
                for p in portal_list:
                    if isinstance(p, dict):
                        dom = p.get("domain", "").strip().lower()
                        if dom and dom not in exclude_set:
                            resolved_map[dom] = cat.resolve_domain(dom, overrides=p)

    return list(resolved_map.values())
