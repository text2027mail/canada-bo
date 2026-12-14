#!/usr/bin/env python3
"""
Canada Indian Box Office & Advance Tracker
(+ GitHub private-repo sync)

Chains: Cineplex Canada + Landmark Cinemas + York Cinemas Group (OmniWebTicketing5)

Modes:
  boxoffice → {base_dir}/boxoffice/ddmmyyyy.json  (today in America/Toronto)
  advance   → {base_dir}/advance/ddmmyyyy.json    (+1 day or custom --date)

GH sync (optional):
  Env: GH_TOKEN, GH_REPO, GH_BRANCH (default main)
  Explicit --output disables sync.
  Exit codes: 0 ok · 1 no data · 2 push failed · 3 auth pre-check failed
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import random
import re
import shutil
import sys
import tempfile
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
from curl_cffi import requests as cffi_requests
from rapidfuzz import fuzz

CANADA_TZ = ZoneInfo("America/Toronto")

TRACKED_KEYWORDS = ["Hindi", "Punjabi", "Tamil", "Telugu", "Malayalam", "Kannada"]
ENABLED_CHAINS = ["Cineplex", "Landmark Cinemas", "York Cinemas"]
WEBHOOK_URL = os.getenv(
    "DASHBOARD_WEBHOOK_URL",
    "https://ais-dev-gpyu635mdtlpkdygiixe55-989965189155.asia-northeast1.run.app/api/ingest",
)
WEBHOOK_KEY = os.getenv("TRACKER_INGEST_KEY", "")
USE_PLAYWRIGHT_FALLBACK = True

# ─── GH sync config ─────────────────────────────────────────────────────
GH_TOKEN_ENV = "GH_TOKEN"
GH_REPO_ENV = "GH_REPO"
GH_BRANCH_ENV = "GH_BRANCH"
GH_DEFAULT_BRANCH = "main"

GITHUB_PROXY_FEEDS = [
    "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/CA/data.txt",
    "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/US/data.txt",
    "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/https.txt",
    "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/https.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt",
]

INDIAN_LANGUAGES = ["Hindi", "Punjabi", "Tamil", "Telugu", "Malayalam", "Kannada", "Marathi", "Gujarati", "Bengali"]
LANGUAGE_ALIASES = {"hin": "Hindi", "pun": "Punjabi", "tam": "Tamil", "tel": "Telugu", "mal": "Malayalam", "kan": "Kannada", "mar": "Marathi", "guj": "Gujarati", "ben": "Bengali"}
NON_INDIAN_LANGUAGES = ("arabic", "korean", "japanese", "mandarin", "cantonese", "chinese", "spanish", "french", "italian", "tagalog", "filipino", "persian", "farsi", "russian", "vietnamese", "polish", "turkish", "ukrainian", "portuguese")

NOISE_PATTERNS = [
    r"\s*\((?:Hindi|Punjabi|Tamil|Telugu|Malayalam|Kannada|Marathi|Gujarati|Bengali)?\s*(?:w/?\s*)?e\.?s\.?t\.?\)",
    r"\s*\((?:Hindi|Punjabi|Tamil|Telugu|Malayalam|Kannada|Marathi|Gujarati|Bengali)(?:\s+(?:with\s+english\s+subtitles|subtitled|eng\s*sub))?\)",
    r"\s*[-–]\s*(?:Hindi|Punjabi|Tamil|Telugu|Malayalam|Kannada|Marathi|Gujarati|Bengali)\b",
    r"\s*\((?:IMAX|UltraAVX|AVX|VIP|D-BOX|4DX|ScreenX|3D|2D|CC|OC|Subtitled|Eng\s*Sub)\)",
    r"\s*\[(?:IMAX|UltraAVX|VIP|3D|2D|Subtitled)\]",
    r"\b(?:with\s+english\s+subtitles|w/\s*eng\s*sub|eng\s*sub)\b",
]

FORMAT_CAD_PRICES = {"VIP": 23.50, "4DX": 24.50, "D-BOX": 23.99, "IMAX": 21.99, "ScreenX": 20.99, "UltraAVX": 18.99, "Laser Ultra": 18.50, "3D": 18.50, "Recliner": 16.50, "Standard": 15.99}

PRIORITY_HUB_KEYWORDS = list(dict.fromkeys([
    "courtney park", "scarborough", "vaughan", "orion gate", "strawberry hill",
    "sunridge", "north edmonton", "winston churchill", "yonge-dundas",
    "riverport", "polo park", "silvercity brampton",
]))

CINEPLEX_SUB_KEY = "dcdac5601d864addbc2675a2e96cb1f8"
CINEPLEX_API_BASE = "https://apis.cineplex.com/prod"

LANDMARK_THEATRES = [
    {"slug": "whitby", "name": "Landmark Cinemas 24 Whitby", "city": "Whitby", "province": "ON"},
    {"slug": "waterloo", "name": "Landmark Cinemas 10 Waterloo", "city": "Waterloo", "province": "ON"},
    {"slug": "kanata", "name": "Landmark Cinemas 24 Kanata", "city": "Ottawa", "province": "ON"},
    {"slug": "orleans", "name": "Landmark Cinemas 10 Orleans", "city": "Ottawa", "province": "ON"},
    {"slug": "caledon-bolton", "name": "Landmark Cinemas Bolton", "city": "Bolton", "province": "ON"},
    {"slug": "hamilton-jackson-square", "name": "Landmark Cinemas 6 Jackson Square", "city": "Hamilton", "province": "ON"},
    {"slug": "london", "name": "Landmark Cinemas 8 London", "city": "London", "province": "ON"},
    {"slug": "st-catharines-pen-centre", "name": "Landmark Cinemas 8 Pen Centre", "city": "St. Catharines", "province": "ON"},
    {"slug": "windsor", "name": "Landmark Cinemas Windsor", "city": "Windsor", "province": "ON"},
    {"slug": "kingston", "name": "Landmark Cinemas 10 Kingston", "city": "Kingston", "province": "ON"},
    {"slug": "surrey-guildford", "name": "Landmark Cinemas 12 Guildford", "city": "Surrey", "province": "BC"},
    {"slug": "new-westminster", "name": "Landmark Cinemas 10 New Westminster", "city": "New Westminster", "province": "BC"},
    {"slug": "kelowna-grand-10", "name": "Landmark Cinemas 10 Grand", "city": "Kelowna", "province": "BC"},
    {"slug": "calgary-country-hills", "name": "Landmark Cinemas 16 Country Hills", "city": "Calgary", "province": "AB"},
    {"slug": "calgary-shawnessy", "name": "Landmark Cinemas 10 Shawnessy", "city": "Calgary", "province": "AB"},
    {"slug": "tamarack-edmonton", "name": "Landmark Cinemas 8 Tamarack", "city": "Edmonton", "province": "AB"},
    {"slug": "edmonton-city-centre", "name": "Landmark Cinemas 9 City Centre", "city": "Edmonton", "province": "AB"},
    {"slug": "winnipeg-grant-park", "name": "Landmark Cinemas 8 Grant Park", "city": "Winnipeg", "province": "MB"},
    {"slug": "regina", "name": "Landmark Cinemas 8 Regina", "city": "Regina", "province": "SK"},
    {"slug": "saskatoon", "name": "Landmark Cinemas 7 Saskatoon", "city": "Saskatoon", "province": "SK"},
]

YORK_GROUP_THEATRES = [
    {"slug": "york", "name": "York Cinemas", "city": "Richmond Hill", "province": "ON"},
    {"slug": "central-parkway", "name": "Central Parkway Cinema", "city": "Mississauga", "province": "ON"},
    {"slug": "albion", "name": "Albion Cinemas", "city": "Etobicoke", "province": "ON"},
    {"slug": "woodside", "name": "Woodside Cinemas", "city": "Scarborough", "province": "ON"},
    {"slug": "orleans", "name": "Orleans Cinemas", "city": "Ottawa", "province": "ON"},
    {"slug": "caprice-hollywood3", "name": "Caprice Cinemas", "city": "Surrey", "province": "BC"},
    {"slug": "garden-city", "name": "Garden City Cinemas", "city": "Winnipeg", "province": "MB"},
]


# ---------------------------------------------------------------------------
# Date Resolution
# ---------------------------------------------------------------------------

def resolve_target_date(date_arg: str, mode: str, offset_days: Optional[int]) -> tuple[str, str]:
    raw = (date_arg or "").strip()
    if raw:
        for fmt in ("%Y-%m-%d", "%d%m%Y", "%d-%m-%Y", "%d/%m/%Y"):
            try:
                parsed = datetime.strptime(raw, fmt)
                return parsed.strftime("%Y-%m-%d"), parsed.strftime("%d%m%Y")
            except ValueError:
                continue
        raise ValueError(f"Invalid --date '{raw}'. Use YYYY-MM-DD or DDMMYYYY.")
    eff_offset = offset_days if offset_days is not None else (1 if mode == "advance" else 0)
    t = datetime.now(CANADA_TZ) + timedelta(days=eff_offset)
    return t.strftime("%Y-%m-%d"), t.strftime("%d%m%Y")


def date_to_filename(date_str: str) -> str:
    y, m, d = date_str.split("-")
    return f"{d}{m}{y}.json"


def mode_subdir(mode: str) -> str:
    return "boxoffice" if mode == "boxoffice" else "advance"


# ---------------------------------------------------------------------------
# Normalization & CAD Pricing (unchanged from original)
# ---------------------------------------------------------------------------

def detect_language(raw_title: str, metadata_lang: str = "") -> str:
    combined = f"{raw_title} {metadata_lang}".lower()
    for lang in INDIAN_LANGUAGES:
        if lang.lower() in combined:
            return lang
    for abbr, lang in LANGUAGE_ALIASES.items():
        if re.search(rf"\b{abbr}\b", combined):
            return lang
    return "Other"


def clean_movie_title(raw_title: str) -> str:
    cleaned = raw_title
    for pattern in NOISE_PATTERNS:
        cleaned = re.sub(pattern, "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\s*[-:|]\s*$", "", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return cleaned or raw_title.strip()


def is_indian_release(raw_title: str, keywords: list[str], metadata_lang: str = "") -> bool:
    haystack = f"{raw_title} {metadata_lang}".lower()
    if any(lang.lower() in haystack for lang in INDIAN_LANGUAGES):
        return True
    if any(re.search(rf"\b{re.escape(nl)}\b", haystack) for nl in NON_INDIAN_LANGUAGES):
        return False
    for kw in keywords:
        if kw.lower() in haystack:
            return True
    return any(tag in haystack for tag in ("bollywood", "tollywood", "kollywood", "pollywood", "mollywood"))


def match_canonical_title(candidate: str, existing_titles: list[str], threshold: int = 86) -> str:
    cleaned = clean_movie_title(candidate)
    for existing in existing_titles:
        if fuzz.token_sort_ratio(cleaned.lower(), existing.lower()) >= threshold:
            return existing
    return cleaned


def estimate_ticket_price(format_name: str, chain: str, explicit_price: float | None = None) -> float:
    if explicit_price and explicit_price > 5.0:
        return round(float(explicit_price), 2)
    for key, price in FORMAT_CAD_PRICES.items():
        if key.lower() in format_name.lower():
            return price
    if chain == "York Cinemas":
        return 14.99
    if chain == "Landmark Cinemas":
        return 15.75
    return 15.99


# ---------------------------------------------------------------------------
# Proxy Manager (unchanged)
# ---------------------------------------------------------------------------

class ProxyManager:
    def __init__(self, mode: str = "warp") -> None:
        self.mode = os.getenv("PROXY_MODE", mode).strip().lower()
        self.warp_proxy = os.getenv("WARP_PROXY_URL", "socks5h://127.0.0.1:40000")
        raw_pool = os.getenv("PROXY_POOL", "").replace("\n", ",")
        self.custom_pool = [p.strip() for p in raw_pool.split(",") if p.strip()]
        self._validated_pools: dict[str, list[str]] = {}

    def is_warp_alive(self) -> bool:
        try:
            resp = cffi_requests.get("https://www.cloudflare.com/cdn-cgi/trace",
                                     proxies={"http": self.warp_proxy, "https": self.warp_proxy},
                                     impersonate="chrome124", timeout=4)
            return resp.status_code == 200 and "warp=on" in resp.text
        except Exception:
            return False

    def _probe_single_proxy(self, proxy_url: str, test_url: str) -> Optional[str]:
        try:
            t0 = time.monotonic()
            headers = {"Accept-Language": "en-CA,en;q=0.9"}
            if "apis.cineplex.com" in test_url:
                headers["Ocp-Apim-Subscription-Key"] = CINEPLEX_SUB_KEY
                headers["Accept"] = "application/json"
            resp = cffi_requests.get(test_url, proxies={"http": proxy_url, "https": proxy_url},
                                     impersonate="chrome124", timeout=6, verify=False, headers=headers)
            if resp.status_code == 200 and "Access Denied" not in resp.text and "errors.edgesuite.net" not in resp.text and (time.monotonic() - t0) < 5.5:
                return proxy_url
        except Exception:
            return None
        return None

    def refresh_github_free_proxies(self, test_url: str = "https://www.landmarkcinemas.com/showtimes/whitby",
                                    max_candidates: int = 120, limit_valid: int = 8) -> list[str]:
        ca_https, ca_socks, others = [], [], []
        for feed in GITHUB_PROXY_FEEDS:
            try:
                r = cffi_requests.get(feed, timeout=6, impersonate="chrome124")
                if r.status_code != 200:
                    continue
                for line in r.text.splitlines():
                    raw = line.strip()
                    if not raw or raw.startswith("#"):
                        continue
                    if "://" not in raw:
                        raw = ("socks5h" if "socks5" in feed else "http") + "://" + raw
                    if "/CA/" in feed and raw.startswith(("https://", "http://")):
                        ca_https.append(raw)
                    elif "/CA/" in feed:
                        ca_socks.append(raw)
                    elif len(others) < max_candidates:
                        others.append(raw)
            except Exception:
                continue
        candidates = (list(dict.fromkeys(ca_https + ca_socks + others)) if "landmarkcinemas.com" in test_url
                      else list(dict.fromkeys(ca_socks + ca_https + others)))[:max_candidates]
        valid: list[str] = []
        with ThreadPoolExecutor(max_workers=20) as pool:
            futures = [pool.submit(self._probe_single_proxy, p, test_url) for p in candidates]
            for fut in as_completed(futures):
                res = fut.result()
                if res:
                    valid.append(res)
                    if len(valid) >= limit_valid:
                        break
        self._validated_pools[test_url] = valid
        return valid

    def get_proxy_pool(self, target_url: str) -> list[str]:
        if self.mode == "custom_secret" and self.custom_pool:
            return list(self.custom_pool)
        if self.mode == "warp" and self.is_warp_alive():
            return [self.warp_proxy]
        pool = self._validated_pools.get(target_url)
        if not pool:
            pool = self.refresh_github_free_proxies(test_url=target_url)
        if pool:
            return list(pool)
        return list(self.custom_pool) if self.custom_pool else []

    def get_proxy_dict(self, target_url: str = "https://www.landmarkcinemas.com/showtimes/whitby") -> Optional[dict[str, str]]:
        pool = self.get_proxy_pool(target_url)
        if not pool:
            return None
        chosen = random.choice(pool)
        return {"http": chosen, "https": chosen}

    def get_playwright_proxy(self) -> Optional[dict[str, str]]:
        pd = self.get_proxy_dict()
        if not pd:
            return None
        return {"server": pd["https"].replace("socks5h://", "socks5://")}


# ---------------------------------------------------------------------------
# Cineplex (unchanged)
# ---------------------------------------------------------------------------

def _fetch_cineplex_seat_map(session, cinema_id, vista_id, headers):
    try:
        base = f"{CINEPLEX_API_BASE}/ticketing/api/v1/theatre/{cinema_id}/showtime/{vista_id}"
        lr = session.get(f"{base}/seat-layout", headers=headers, timeout=10, verify=False)
        ar = session.get(f"{base}/seat-availability", headers=headers, timeout=10, verify=False)
        if lr.status_code != 200 or ar.status_code != 200:
            return None
        layout = lr.json()
        avail_map = ar.json().get("seatAvailabilities", {})
        seen_ids: set[str] = set()
        total = sold = avail = blocked = 0
        grid_rows: list[str] = []
        std_area = layout.get("standardSeats") or {}
        total_cols = min(int(layout.get("totalColumns") or 24), 36)
        for row in (std_area.get("rows") or [])[:16]:
            line_arr = ["_"] * total_cols
            for seat in row.get("seats", []):
                st = avail_map.get(seat.get("id"), "Available")
                col_idx = min(max(0, int(seat.get("column") or 0)), total_cols - 1)
                line_arr[col_idx] = ("A" if st == "Available" else "S" if st in ("Occupied", "Sold") else "B")
            row_str = "".join(line_arr)
            if "A" in row_str or "S" in row_str:
                grid_rows.append(row_str)
        for area_key in ("standardSeats", "dboxSeats", "vipSeats", "balconySeats", "accessibleSeats"):
            area = layout.get(area_key) or {}
            for row in area.get("rows", []):
                for seat in row.get("seats", []):
                    sid = seat.get("id")
                    if not sid or sid in seen_ids:
                        continue
                    seen_ids.add(sid)
                    st = avail_map.get(sid, "Available")
                    total += 1
                    if st == "Available":
                        avail += 1
                    elif st in ("Occupied", "Sold"):
                        sold += 1
                    else:
                        blocked += 1
        if total <= 0:
            return None
        seat_matrix = ({"rows": len(grid_rows), "cols": max(len(r) for r in grid_rows), "grid": grid_rows} if grid_rows else None)
        return {"total": total, "sold": sold, "available": avail, "blocked": blocked, "seatMatrix": seat_matrix}
    except Exception:
        return None


def fetch_cineplex_showtimes(target_date, keywords, proxy_mgr):
    session = cffi_requests.Session(impersonate="chrome124")
    headers = {"Ocp-Apim-Subscription-Key": CINEPLEX_SUB_KEY, "Accept": "application/json",
               "Origin": "https://www.cineplex.com", "Referer": "https://www.cineplex.com/"}
    test_url = f"{CINEPLEX_API_BASE}/cpx/theatrical/api/v1/theatres"
    resp = None
    try:
        r = session.get(test_url, headers=headers, timeout=10)
        if r.status_code == 200:
            resp = r
    except Exception:
        resp = None
    if resp is None:
        for proxy_url in proxy_mgr.get_proxy_pool(test_url):
            try:
                session.proxies.update({"http": proxy_url, "https": proxy_url})
                r = session.get(test_url, headers=headers, timeout=10, verify=False)
                if r.status_code == 200:
                    resp = r
                    break
            except Exception:
                continue
    if resp is None or resp.status_code != 200:
        return []
    all_theatres = resp.json().get("otherTheatres", [])
    selected = [t for t in all_theatres if any(kw in t.get("theatreName", "").lower() for kw in PRIORITY_HUB_KEYWORDS)][:14]
    results: list[dict[str, Any]] = []
    for theatre in selected:
        tid = theatre["theatreId"]
        tname = theatre["theatreName"]
        city = (theatre.get("location") or {}).get("city", "GTA")
        prov = (theatre.get("location") or {}).get("provinceCode", "ON")
        try:
            sr = session.get(f"{CINEPLEX_API_BASE}/cpx/theatrical/api/v1/showtimes",
                             params={"locationId": tid, "date": target_date},
                             headers=headers, timeout=12, verify=False)
            if sr.status_code != 200:
                continue
            seen_vista_ids: set[int] = set()
            for entry in sr.json():
                for d in entry.get("dates", []):
                    for film in d.get("movies", []):
                        raw_title = film.get("name", "")
                        genres = film.get("genres") or []
                        if not is_indian_release(raw_title, keywords, " ".join(genres)):
                            continue
                        language = detect_language(raw_title)
                        clean_title = clean_movie_title(raw_title)
                        for exp in film.get("experiences", []):
                            fmt = ", ".join(exp.get("experienceTypes") or ["Standard"])
                            for sess in exp.get("sessions", []):
                                vista_id = sess.get("vistaSessionId")
                                if not vista_id or vista_id in seen_vista_ids:
                                    continue
                                seen_vista_ids.add(vista_id)
                                t0 = time.monotonic()
                                seat_info = _fetch_cineplex_seat_map(session, str(tid), str(vista_id), headers)
                                if not seat_info:
                                    continue
                                total_seats = seat_info["total"]
                                sold = seat_info["sold"]
                                avail = seat_info["available"]
                                blocked = seat_info["blocked"]
                                price = estimate_ticket_price(fmt, "Cineplex")
                                item: dict[str, Any] = {
                                    "id": f"cpx-{tid}-{vista_id}", "movieTitle": clean_title, "language": language,
                                    "chain": "Cineplex", "theatreName": tname, "city": city, "province": prov,
                                    "format": fmt, "startTime": (sess.get("showStartDateTime") or "")[11:16] or "19:00",
                                    "auditorium": str(sess.get("auditoriumName") or "Auditorium"), "ticketPriceCad": price,
                                    "totalSeats": total_seats, "soldSeats": sold, "availableSeats": avail, "blockedSeats": blocked,
                                    "occupancyPct": round((sold / total_seats) * 100, 1) if total_seats else 0.0,
                                    "grossCad": round(sold * price, 2), "scrapeMethod": "Cineplex API + Proxy",
                                    "latencyMs": int((time.monotonic() - t0) * 1000), "status": "Verified",
                                }
                                if seat_info.get("seatMatrix"):
                                    item["seatMatrix"] = seat_info["seatMatrix"]
                                results.append(item)
        except Exception:
            continue
    return results


# ---------------------------------------------------------------------------
# Landmark (unchanged)
# ---------------------------------------------------------------------------

def _is_akamai_blocked(status_code, body):
    if status_code in (403, 429, 503):
        return True
    return "errors.edgesuite.net" in body or "Access Denied" in body


def _extract_showtimesdata_films(html):
    marker = html.find("pc.showtimesdata")
    if marker == -1:
        return []
    key_pos = html.find("'0':", marker)
    if key_pos == -1:
        return []
    arr_start = html.find("[", key_pos)
    if arr_start == -1:
        return []
    data, _ = json.JSONDecoder().raw_decode(html[arr_start:])
    return data if isinstance(data, list) else []


def _extract_landmark_adult_price(html, exp_names):
    base = 15.75
    pos = html.find("Regular (14-64)")
    if pos != -1:
        snippet = html[pos:pos + 600]
        end = snippet.find("</tr>")
        row_html = snippet[:end] if end != -1 else snippet
        prices = [float(p) for p in re.findall(r"\$([0-9]+\.[0-9]{2})", row_html)]
        if len(prices) >= 2:
            base = prices[1]
        elif prices:
            base = prices[0]
    joined = " ".join(exp_names).lower()
    if "imax" in joined: return round(base + 5.50, 2)
    if "laser ultra" in joined or "ultra" in joined: return round(base + 3.00, 2)
    if "extra" in joined: return round(base + 2.50, 2)
    if "3d" in joined: return round(base + 3.00, 2)
    if "luxe" in joined or "18+" in joined: return round(base + 4.50, 2)
    if "premiere" in joined: return round(base + 2.00, 2)
    return base


def _to_24h(time12):
    try:
        return datetime.strptime(time12.strip(), "%I:%M %p").strftime("%H:%M")
    except Exception:
        return time12[:5]


def _parse_umbraco_seat_map(payload):
    if payload.get("ResultCode") != 0:
        return None
    areas = (payload.get("Data") or {}).get("Area") or []
    total = sold = avail = blocked = 0
    grid_rows: list[str] = []
    for area in areas:
        for row in (area.get("Rows") or {}).values():
            seats_dict = row.get("Seats") or {}
            row_chars: list[str] = []
            for key in sorted(seats_dict.keys(), key=lambda x: int(x) if str(x).isdigit() else 999):
                seat = seats_dict[key]
                if not seat or not seat.get("Type"):
                    row_chars.append("_")
                    continue
                st = seat.get("Status", 0)
                total += 1
                if st == 1:
                    sold += 1
                    row_chars.append("S")
                elif st in (0, 5):
                    avail += 1
                    row_chars.append("A")
                else:
                    blocked += 1
                    row_chars.append("B")
            row_str = "".join(row_chars)
            if "A" in row_str or "S" in row_str or "B" in row_str:
                grid_rows.append(row_str)
    if total <= 0:
        return None
    seat_matrix = ({"rows": len(grid_rows[:18]), "cols": max(len(r) for r in grid_rows[:18]), "grid": grid_rows[:18]} if grid_rows else None)
    return {"total": total, "sold": sold, "available": avail, "blocked": blocked, "seatMatrix": seat_matrix}


def _solve_akamai_with_playwright(url, proxy_cfg):
    try:
        from playwright.sync_api import sync_playwright
        from playwright_stealth import stealth_sync
    except ImportError:
        return {}, ""
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=["--disable-blink-features=AutomationControlled", "--no-sandbox", "--disable-dev-shm-usage"], proxy=proxy_cfg)
        context = browser.new_context(locale="en-CA", timezone_id="America/Toronto", viewport={"width": 1366, "height": 900},
                                      user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
        page = context.new_page()
        stealth_sync(page)
        page.goto(url, wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(3000)
        cookies = {c["name"]: c["value"] for c in context.cookies()}
        html = page.content()
        browser.close()
        return cookies, html


def fetch_landmark_showtimes(target_date, keywords, proxy_mgr):
    proxy_pool = proxy_mgr.get_proxy_pool("https://www.landmarkcinemas.com/showtimes/whitby")
    session = cffi_requests.Session(impersonate="chrome124")
    if proxy_pool:
        session.proxies.update({"http": proxy_pool[0], "https": proxy_pool[0]})
    session.headers.update({"Accept": "text/html,application/xhtml+xml,application/json,*/*;q=0.8",
                            "Accept-Language": "en-CA,en;q=0.9", "Referer": "https://www.landmarkcinemas.com/"})
    results: list[dict[str, Any]] = []
    seen_schedules: set[str] = set()
    for theatre in LANDMARK_THEATRES:
        schedule_url = f"https://www.landmarkcinemas.com/showtimes/{theatre['slug']}"
        method = "got-scraping + Akamai Bypass"
        try:
            resp = session.get(schedule_url, timeout=14, verify=False)
            html = resp.text
            if _is_akamai_blocked(resp.status_code, html):
                for alt_proxy in proxy_pool[1:4]:
                    try:
                        session.proxies.update({"http": alt_proxy, "https": alt_proxy})
                        alt_resp = session.get(schedule_url, timeout=14, verify=False)
                        if not _is_akamai_blocked(alt_resp.status_code, alt_resp.text):
                            resp = alt_resp
                            html = alt_resp.text
                            break
                    except Exception:
                        continue
            if _is_akamai_blocked(resp.status_code, html) and USE_PLAYWRIGHT_FALLBACK:
                method = "Playwright Stealth"
                cookies, pw_html = _solve_akamai_with_playwright(schedule_url, proxy_mgr.get_playwright_proxy())
                if pw_html:
                    session.cookies.update(cookies)
                    html = pw_html
            tok_m = re.search(r'id="AntiForgeryToken"[^>]*value="([^"]+)"', html)
            if not tok_m:
                continue
            xsrf_token = tok_m.group(1)
            films = _extract_showtimesdata_films(html)
            for film in films:
                raw_title = film.get("Title") or ""
                if not is_indian_release(raw_title, keywords):
                    continue
                clean_title = clean_movie_title(raw_title)
                language = detect_language(raw_title)
                day_sess = next((s for s in (film.get("Sessions") or []) if s.get("NewDate") == target_date), None)
                if not day_sess:
                    continue
                for exp_type in day_sess.get("ExperienceTypes") or []:
                    attrs = [a.get("Name") or a.get("Id") or "" for a in (exp_type.get("ExperienceAttributes") or [])]
                    attrs = [a for a in attrs if a]
                    fmt_items = [a for a in attrs if a not in ("2D", "English Subtitled", "Recliner Seating")]
                    fmt = ", ".join(fmt_items) if fmt_items else (attrs[0] if attrs else "Standard")
                    price = _extract_landmark_adult_price(html, attrs)
                    for slot in exp_type.get("Times") or []:
                        sched_id = str(slot.get("Scheduleid") or "")
                        if not sched_id or sched_id in seen_schedules:
                            continue
                        seen_schedules.add(sched_id)
                        t0 = time.monotonic()
                        seat_resp = session.post(
                            "https://www.landmarkcinemas.com/Umbraco/Api/SeatMapApi/GetSessionSeatMap",
                            json={"SessionId": sched_id, "CinemaId": slot.get("CinemaId"), "ExternalSessionId": slot.get("ExternalSessionId") or ""},
                            headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json",
                                     "Origin": "https://www.landmarkcinemas.com", "Referer": schedule_url, "X-XSRF-TOKEN": xsrf_token},
                            timeout=12, verify=False)
                        if seat_resp.status_code != 200:
                            continue
                        seat_stats = _parse_umbraco_seat_map(seat_resp.json())
                        if not seat_stats:
                            continue
                        total = seat_stats["total"]
                        sold = seat_stats["sold"]
                        item: dict[str, Any] = {
                            "id": f"lmk-{slot.get('CinemaId')}-{sched_id}", "movieTitle": clean_title, "language": language,
                            "chain": "Landmark Cinemas", "theatreName": theatre["name"], "city": theatre["city"], "province": theatre["province"],
                            "format": fmt, "startTime": _to_24h(slot.get("StartTime") or "19:00"),
                            "auditorium": str(slot.get("Screen") or "Auditorium"), "ticketPriceCad": price,
                            "totalSeats": total, "soldSeats": sold, "availableSeats": seat_stats["available"], "blockedSeats": seat_stats["blocked"],
                            "occupancyPct": round((sold / total) * 100, 1) if total else 0.0,
                            "grossCad": round(sold * price, 2), "scrapeMethod": method,
                            "latencyMs": int((time.monotonic() - t0) * 1000), "status": "Verified",
                        }
                        if seat_stats.get("seatMatrix"):
                            item["seatMatrix"] = seat_stats["seatMatrix"]
                        results.append(item)
        except Exception:
            continue
    return results


# ---------------------------------------------------------------------------
# York (unchanged)
# ---------------------------------------------------------------------------

def _extract_gmoviedata(html):
    marker = "var gMovieData = "
    pos = html.find(marker)
    if pos == -1:
        return {}
    data, _ = json.JSONDecoder().raw_decode(html[pos + len(marker):])
    return data if isinstance(data, dict) else {}


def _fetch_omni_seatchart(session, slug, sch_date, perf_ix):
    try:
        step1 = session.get(f"https://omniwebticketing5.com/{slug}/", params={"schdate": sch_date, "perfix": perf_ix}, timeout=12)
        tok_m = re.search(r'name="securityToken"\s+value="([^"]+)"', step1.text)
        if not tok_m:
            return None
        step2 = session.post(
            f"https://omniwebticketing5.com/{slug}/index.php?main_page=shopping_cart",
            data={"securityToken": tok_m.group(1), "ctl00_dd_1": "1", "ctl00_dd_2": "0", "ctl00_dd_3": "0",
                  "ctl00_from_cats": "default", "ctl00_txtEmail": "", "ctl00_txtConfirmEmail": ""},
            timeout=12)
        soup = BeautifulSoup(step2.text, "lxml")
        chart = soup.select_one("#seatChart")
        if not chart:
            return None
        avail = sold = blocked = 0
        grid_rows: list[str] = []
        for row in chart.select("tr.ow-client-row"):
            row_chars: list[str] = []
            for cell in row.select("td"):
                cls = " ".join(cell.get("class") or [])
                if "ow-client-cell-row-name" in cls:
                    continue
                cell_html = str(cell)
                if "ow-client-cell-aisle" in cls or 'title="Aisle"' in cell_html:
                    row_chars.append("_")
                elif "ow-cb-av" in cell_html:
                    avail += 1
                    row_chars.append("A")
                elif "ow-cb-wch" in cell_html or "ow-cb-cp" in cell_html:
                    blocked += 1
                    row_chars.append("B")
                elif "ow-cb-sp" in cell_html or "ow-cb" in cell_html:
                    sold += 1
                    row_chars.append("S")
            row_str = "".join(row_chars)
            if "A" in row_str or "S" in row_str or "B" in row_str:
                grid_rows.append(row_str)
        total = avail + sold + blocked
        if total <= 0:
            return None
        seat_matrix = ({"rows": len(grid_rows[:18]), "cols": max(len(r) for r in grid_rows[:18]), "grid": grid_rows[:18]} if grid_rows else None)
        return {"total": total, "sold": sold, "available": avail, "blocked": blocked, "seatMatrix": seat_matrix}
    except Exception:
        return None


def fetch_york_showtimes(target_date, keywords):
    session = cffi_requests.Session(impersonate="chrome124")
    session.headers.update({"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", "Accept-Language": "en-CA,en;q=0.9"})
    pending_jobs: list[dict[str, Any]] = []
    aud_max_cap: dict[str, int] = {}
    for theatre in YORK_GROUP_THEATRES:
        slug = theatre["slug"]
        try:
            home = session.get(f"https://omniwebticketing5.com/{slug}/", timeout=12)
            if home.status_code != 200:
                continue
            movies = _extract_gmoviedata(home.text)
            for movie in movies.values():
                raw_title = movie.get("title", "")
                if not is_indian_release(raw_title, keywords):
                    continue
                clean_title = clean_movie_title(raw_title)
                language = detect_language(raw_title)
                for aud_num, aud_data in (movie.get("schAuds") or {}).items():
                    all_perfs = list((aud_data.get("schPerfsReserved") or {}).values()) + list((aud_data.get("schPerfsGeneral") or {}).values())
                    for perf in all_perfs:
                        if perf.get("schDateStr") != target_date:
                            continue
                        rem = int(perf.get("seatsRemaining") or 0)
                        cap_key = f"{slug}::{aud_num}"
                        aud_max_cap[cap_key] = max(aud_max_cap.get(cap_key, 0), rem)
                        price = estimate_ticket_price("Standard", "York Cinemas")
                        cats = list((perf.get("schCats") or {}).values())
                        adult_cat = next((c for c in cats if "ADULT" in str(c.get("priceCategory") or "").upper()), cats[0] if cats else None)
                        if adult_cat and adult_cat.get("ticketPrice"):
                            cents = float(adult_cat["ticketPrice"])
                            if cents > 100:
                                price = round(cents / 100.0, 2)
                        pending_jobs.append({"theatre": theatre, "clean_title": clean_title, "language": language,
                                            "aud_num": aud_num, "perf": perf, "price": price, "cap_key": cap_key})
        except Exception:
            continue
    results: list[dict[str, Any]] = []
    for job in pending_jobs:
        theatre = job["theatre"]
        slug = theatre["slug"]
        perf = job["perf"]
        t0 = time.monotonic()
        rem = int(perf.get("seatsRemaining") or 0)
        is_reserved = (perf.get("type") or "").lower() == "reserved"
        chart = _fetch_omni_seatchart(session, slug, perf["schDateStr"], str(perf["perfIx"])) if is_reserved else None
        if chart:
            aud_max_cap[job["cap_key"]] = max(aud_max_cap.get(job["cap_key"], 0), chart["total"])
        total = chart["total"] if chart else max(rem, aud_max_cap.get(job["cap_key"], rem))
        if total <= 0:
            continue
        avail = chart["available"] if chart else rem
        blocked = chart["blocked"] if chart else 0
        sold = chart["sold"] if chart else max(0, total - avail)
        price = job["price"]
        item: dict[str, Any] = {
            "id": f"omni-{slug}-{perf['perfIx']}", "movieTitle": job["clean_title"], "language": job["language"],
            "chain": "York Cinemas", "theatreName": theatre["name"], "city": theatre["city"], "province": theatre["province"],
            "format": "Reserved" if is_reserved else "Standard", "startTime": perf.get("startTime", "19:00"),
            "auditorium": f"Auditorium {job['aud_num']}", "ticketPriceCad": price,
            "totalSeats": total, "soldSeats": sold, "availableSeats": avail, "blockedSeats": blocked,
            "occupancyPct": round((sold / total) * 100, 1) if total else 0.0,
            "grossCad": round(sold * price, 2), "scrapeMethod": "OmniWebTicketing5 + SeatChart",
            "latencyMs": int((time.monotonic() - t0) * 1000), "status": "Verified" if chart else "Recovered",
        }
        if chart and chart.get("seatMatrix"):
            item["seatMatrix"] = chart["seatMatrix"]
        results.append(item)
    return results


# ---------------------------------------------------------------------------
# Merge / Carry-Over (unchanged)
# ---------------------------------------------------------------------------

def load_shows_from_json(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        shows = payload.get("showtimes")
        if isinstance(shows, list):
            return [s for s in shows if isinstance(s, dict) and s.get("id")]
    except Exception as exc:
        print(f"Warning: could not read {path}: {exc}")
    return []


def merge_showtimes(mode, live_showtimes, advance_path, boxoffice_path, captured_at):
    merged_map: dict[str, dict[str, Any]] = {}
    advance_loaded = 0
    existing_loaded = 0
    if mode == "boxoffice":
        for show in load_shows_from_json(advance_path):
            sid = str(show["id"])
            entry = dict(show)
            entry["carriedFromAdvance"] = True
            merged_map[sid] = entry
            advance_loaded += 1
        for show in load_shows_from_json(boxoffice_path):
            sid = str(show["id"])
            merged_map[sid] = dict(show)
            existing_loaded += 1
    else:
        for show in load_shows_from_json(advance_path):
            sid = str(show["id"])
            merged_map[sid] = dict(show)
            existing_loaded += 1
    for show in live_showtimes:
        sid = str(show.get("id") or "")
        if not sid:
            continue
        entry = dict(show)
        if mode == "boxoffice" and sid in merged_map and merged_map[sid].get("carriedFromAdvance"):
            entry["carriedFromAdvance"] = True
        else:
            entry.setdefault("carriedFromAdvance", False)
        entry["lastUpdatedAt"] = captured_at
        merged_map[sid] = entry
    merged_list = list(merged_map.values())
    merged_list.sort(key=lambda x: (str(x.get("movieTitle", "")).lower(), str(x.get("chain", "")), str(x.get("theatreName", "")), str(x.get("startTime", ""))))
    return merged_list, {
        "advanceCarriedCount": advance_loaded,
        "previousExistingCount": existing_loaded,
        "liveScrapedCount": len(live_showtimes),
        "finalTotalCount": len(merged_list),
    }


def aggregate_movies(showtimes, iso_date, mode):
    canonical_titles: list[str] = []
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for s in showtimes:
        canon = match_canonical_title(str(s.get("movieTitle") or ""), canonical_titles)
        if canon not in canonical_titles:
            canonical_titles.append(canon)
        s["movieTitle"] = canon
        grouped[(canon, str(s.get("language") or "Other"))].append(s)
    movies: list[dict[str, Any]] = []
    for idx, ((title, language), shows) in enumerate(grouped.items(), start=1):
        movie_id = f"mov-{idx}-{abs(hash(title)) % 10000}"
        chains_summary = {}
        for chain_name in ("Cineplex", "Landmark Cinemas", "York Cinemas"):
            c_shows = [x for x in shows if x.get("chain") == chain_name]
            c_total = sum(int(x.get("totalSeats", 0)) for x in c_shows)
            c_sold = sum(int(x.get("soldSeats", 0)) for x in c_shows)
            c_avail = sum(int(x.get("availableSeats", 0)) for x in c_shows)
            c_gross = round(sum(float(x.get("grossCad", 0.0)) for x in c_shows), 2)
            chains_summary[chain_name] = {"shows": len(c_shows), "totalSeats": c_total, "soldSeats": c_sold,
                                          "availableSeats": c_avail, "occupancyPct": round((c_sold / c_total) * 100, 1) if c_total else 0.0,
                                          "grossCad": c_gross}
        total_seats = sum(int(x.get("totalSeats", 0)) for x in shows)
        sold_seats = sum(int(x.get("soldSeats", 0)) for x in shows)
        avail_seats = sum(int(x.get("availableSeats", 0)) for x in shows)
        gross_cad = round(sum(float(x.get("grossCad", 0.0)) for x in shows), 2)
        for x in shows:
            x["movieId"] = movie_id
        movies.append({"id": movie_id, "title": title, "language": language, "releaseDate": iso_date,
                       "trackingDay": "Advance Tracking" if mode == "advance" else "Box-Office Live",
                       "totalShows": len(shows), "totalSeats": total_seats, "soldSeats": sold_seats, "availableSeats": avail_seats,
                       "occupancyPct": round((sold_seats / total_seats) * 100, 1) if total_seats else 0.0,
                       "grossCad": gross_cad, "avgTicketPriceCad": round(gross_cad / sold_seats, 2) if sold_seats else 15.75,
                       "chains": chains_summary})
    movies.sort(key=lambda m: (m["grossCad"], m["totalShows"]), reverse=True)
    return movies


def build_hourly_trend(showtimes):
    buckets: dict[str, dict[str, float]] = {}
    for s in showtimes:
        raw_time = str(s.get("startTime") or "19:00")
        hour_part = raw_time.split(":")[0]
        try:
            label = f"{int(hour_part):02d}:00"
        except ValueError:
            label = "19:00"
        cur = buckets.setdefault(label, {"gross": 0.0, "sold": 0, "total": 0})
        cur["gross"] += float(s.get("grossCad", 0.0))
        cur["sold"] += int(s.get("soldSeats", 0))
        cur["total"] += int(s.get("totalSeats", 0))
    trend: list[dict[str, Any]] = []
    for label in sorted(buckets.keys()):
        b = buckets[label]
        total = int(b["total"])
        sold = int(b["sold"])
        trend.append({"hourLabel": label, "grossCad": round(b["gross"], 2), "soldSeats": sold, "occupancyPct": round((sold / total) * 100, 1) if total else 0.0})
    return trend


def build_chain_health(showtimes, captured_at, proxy_mode):
    health = []
    for chain_name in ("Cineplex", "Landmark Cinemas", "York Cinemas"):
        c_shows = [s for s in showtimes if s.get("chain") == chain_name]
        avg_lat = round(sum(int(s.get("latencyMs", 0)) for s in c_shows) / len(c_shows)) if c_shows else 0
        health.append({"chain": chain_name, "status": "Operational" if c_shows else "Degraded",
                       "method": c_shows[0].get("scrapeMethod", "GitHub Actions Python") if c_shows else "GitHub Actions Python",
                       "proxyMode": proxy_mode, "successRatePct": 100 if c_shows else 0, "avgLatencyMs": avg_lat,
                       "theatresCovered": len({s.get("theatreName") for s in c_shows}), "lastCheckedAt": captured_at,
                       "notes": f"{len(c_shows)} shows aggregated" if c_shows else "No matching shows returned"})
    return health


def run_tracker(mode, iso_date, file_stem, keywords, chains, base_dir: Path = Path("data")) -> tuple[dict[str, Any], Path]:
    proxy_mgr = ProxyManager()
    live_showtimes: list[dict[str, Any]] = []
    if "Cineplex" in chains:
        print(f"[1/3] Tracking Cineplex Canada for {iso_date}...")
        live_showtimes.extend(fetch_cineplex_showtimes(iso_date, keywords, proxy_mgr))
    if "Landmark Cinemas" in chains:
        print(f"[2/3] Tracking Landmark Cinemas for {iso_date} (TLS + CA Proxy)...")
        live_showtimes.extend(fetch_landmark_showtimes(iso_date, keywords, proxy_mgr))
    if "York Cinemas" in chains:
        print(f"[3/3] Tracking York Cinemas Group (7 Theatres) for {iso_date}...")
        live_showtimes.extend(fetch_york_showtimes(iso_date, keywords))
    now_utc = datetime.now(timezone.utc)
    now_canada = now_utc.astimezone(CANADA_TZ)
    captured_at = now_utc.isoformat()
    advance_path = base_dir / "advance" / f"{file_stem}.json"
    boxoffice_path = base_dir / "boxoffice" / f"{file_stem}.json"
    output_path = boxoffice_path if mode == "boxoffice" else advance_path
    output_path.parent.mkdir(parents=True, exist_ok=True)
    merged_showtimes, merge_stats = merge_showtimes(mode=mode, live_showtimes=live_showtimes,
                                                     advance_path=advance_path, boxoffice_path=boxoffice_path, captured_at=captured_at)
    movies = aggregate_movies(merged_showtimes, iso_date, mode)
    total_seats = sum(int(s.get("totalSeats", 0)) for s in merged_showtimes)
    sold_seats = sum(int(s.get("soldSeats", 0)) for s in merged_showtimes)
    avail_seats = sum(int(s.get("availableSeats", 0)) for s in merged_showtimes)
    gross_cad = round(sum(float(s.get("grossCad", 0.0)) for s in merged_showtimes), 2)
    snapshot = {
        "snapshotId": f"gh-{mode}-{file_stem}-{now_utc.strftime('%H%M%S')}", "mode": mode,
        "capturedAt": captured_at, "capturedAtCanada": now_canada.isoformat(),
        "source": "GitHub Actions Sync", "sourceDetail": f"Python {mode} ({file_stem})",
        "trackingDate": iso_date, "trackingDateFile": f"{file_stem}.json",
        "mergeStats": merge_stats,
        "totals": {"grossCad": gross_cad, "soldSeats": sold_seats, "availableSeats": avail_seats, "totalSeats": total_seats,
                   "occupancyPct": round((sold_seats / total_seats) * 100, 1) if total_seats else 0.0,
                   "totalShows": len(merged_showtimes), "activeMovies": len(movies),
                   "activeTheatres": len({s.get("theatreName") for s in merged_showtimes})},
        "chainHealth": build_chain_health(merged_showtimes, captured_at, proxy_mgr.mode),
        "hourlyTrend": build_hourly_trend(merged_showtimes),
        "movies": movies, "showtimes": merged_showtimes,
    }
    return snapshot, output_path


# ─── GitHub Sync ────────────────────────────────────────────────────────
def gh_config() -> Optional[dict[str, str]]:
    tok = os.environ.get(GH_TOKEN_ENV, "").strip()
    repo = os.environ.get(GH_REPO_ENV, "").strip()
    if not tok or not repo:
        return None
    branch = os.environ.get(GH_BRANCH_ENV, GH_DEFAULT_BRANCH).strip() or GH_DEFAULT_BRANCH
    return {"token": tok, "repo": repo, "branch": branch}


def _gh_api(method: str, path: str, token: str, **kwargs):
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
    try:
        return cffi_requests.request(method, f"https://api.github.com{path}", headers=headers, timeout=30, **kwargs)
    except Exception as exc:
        print(f"  ⚠ GitHub API {method} {path}: {exc}", file=sys.stderr)
        return None


def gh_verify_access(cfg: dict[str, str]) -> bool:
    r = _gh_api("GET", f"/repos/{cfg['repo']}", cfg["token"])
    if not r:
        print("✗ GitHub API unreachable", file=sys.stderr); return False
    if r.status_code == 401:
        print("✗ GitHub token invalid/expired (401)", file=sys.stderr); return False
    if r.status_code == 404:
        print(f"✗ Repo {cfg['repo']} not found/no access (404)", file=sys.stderr); return False
    if not r.ok:
        print(f"✗ Auth check HTTP {r.status_code}", file=sys.stderr); return False
    return True


def _gh_download(cfg: dict[str, str], repo_path: str, dest: Path) -> bool:
    r = _gh_api("GET", f"/repos/{cfg['repo']}/contents/{repo_path}?ref={cfg['branch']}", cfg["token"])
    if not r or r.status_code == 404:
        return False
    if not r.ok:
        print(f"  ⚠ download {repo_path}: HTTP {r.status_code}", file=sys.stderr); return False
    try:
        p = r.json()
        if p.get("encoding") != "base64":
            return False
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(base64.b64decode(p["content"]))
        return True
    except Exception as exc:
        print(f"  ⚠ download {repo_path}: {exc}", file=sys.stderr); return False


def _gh_upload(cfg: dict[str, str], local: Path, repo_path: str, msg: str) -> bool:
    try:
        content_b64 = base64.b64encode(local.read_bytes()).decode("ascii")
    except Exception as exc:
        print(f"  ⚠ read {local}: {exc}", file=sys.stderr); return False
    sha = None
    r = _gh_api("GET", f"/repos/{cfg['repo']}/contents/{repo_path}?ref={cfg['branch']}", cfg["token"])
    if r and r.ok:
        try:
            sha = r.json().get("sha")
        except Exception:
            pass
    payload = {"message": msg, "content": content_b64, "branch": cfg["branch"]}
    if sha:
        payload["sha"] = sha
    up = _gh_api("PUT", f"/repos/{cfg['repo']}/contents/{repo_path}", cfg["token"], json=payload)
    if up and up.ok:
        return True
    if up:
        print(f"  ⚠ upload {repo_path}: HTTP {up.status_code} {(up.text or '')[:200]}", file=sys.stderr)
    return False


def gh_sync_down(cfg: dict[str, str], out_dir: Path, target_date: str) -> int:
    fname = date_to_filename(target_date)
    files = [f"advance/{fname}", f"boxoffice/{fname}", "advance/index.json", "boxoffice/index.json"]
    n = 0
    for f in files:
        if _gh_download(cfg, f, out_dir / f):
            print(f"  ↓ {f}")
            n += 1
    return n


def gh_sync_up(cfg: dict[str, str], base_dir: Path, target_date: str, mode: str) -> tuple[int, int]:
    fname = date_to_filename(target_date)
    subdir = mode_subdir(mode)
    files = [f"{subdir}/{fname}", f"{subdir}/index.json"]
    msg = f"Update CA {target_date} ({mode})"
    ok = fail = 0
    for f in files:
        local = base_dir / f
        if not local.exists():
            continue
        if _gh_upload(cfg, local, f, msg):
            print(f"  ↑ {f}")
            ok += 1
        else:
            fail += 1
    return ok, fail


def _write_index(idx_path: Path, mode: str, iso_date: str, file_stem: str, snapshot: dict) -> None:
    dates: dict[str, dict] = {}
    if idx_path.exists():
        try:
            for d in json.loads(idx_path.read_text()).get("dates", []):
                if isinstance(d, dict) and "date" in d:
                    dates[d["date"]] = d
        except Exception:
            dates = {}
    totals = snapshot.get("totals", {})
    dates[iso_date] = {"date": iso_date, "file": f"{file_stem}.json",
                       "showtimes": totals.get("totalShows", 0), "soldSeats": totals.get("soldSeats", 0),
                       "grossCad": totals.get("grossCad", 0.0)}
    idx_path.parent.mkdir(parents=True, exist_ok=True)
    idx_path.write_text(json.dumps({
        "schema_version": 1, "country": "CA", "currency": "CAD", "mode": mode,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "dates": sorted(dates.values(), key=lambda d: d["date"]),
    }, indent=2))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(description="Canada Indian Box Office & Advance Tracker")
    parser.add_argument("--mode", choices=("boxoffice", "advance"), default="boxoffice")
    parser.add_argument("--date", default="", help="YYYY-MM-DD or DDMMYYYY. Overrides --offset-days.")
    parser.add_argument("--offset-days", type=int, default=None)
    parser.add_argument("--movies", default="")
    parser.add_argument("--chains", default="")
    parser.add_argument("--output", default=None, help="Explicit output base dir. Disables GitHub sync.")
    args = parser.parse_args()

    iso_date, file_stem = resolve_target_date(args.date, args.mode, args.offset_days)
    keywords = [k.strip() for k in args.movies.split(",") if k.strip()] or TRACKED_KEYWORDS
    chains = [c.strip() for c in args.chains.split(",") if c.strip()] or ENABLED_CHAINS

    print(f"Mode: {args.mode} | Canada Target Date: {iso_date} | File: {args.mode}/{file_stem}.json")

    explicit_output = args.output is not None
    gh_cfg = None if explicit_output else gh_config()
    sync_enabled = gh_cfg is not None

    temp_dir: Optional[Path] = None
    if sync_enabled:
        print(f"▸ GitHub sync enabled → {gh_cfg['repo']}@{gh_cfg['branch']}")
        if not gh_verify_access(gh_cfg):
            print("✗ Auth check failed", file=sys.stderr)
            return 3
        temp_dir = Path(tempfile.mkdtemp(prefix="ca-gh-"))
        base_dir = temp_dir
        n = gh_sync_down(gh_cfg, temp_dir, iso_date)
        print(f"  ↓ Synced {n} prior file(s)")
    else:
        base_dir = Path(args.output) if args.output else Path("data")
        base_dir.mkdir(parents=True, exist_ok=True)

    try:
        snapshot, output_path = run_tracker(args.mode, iso_date, file_stem, keywords, chains, base_dir=base_dir)

        if not snapshot["showtimes"]:
            print("⚠ No showtimes to write (fresh + prior both empty)")
            if sync_enabled:
                return 1

        output_path.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")

        ms = snapshot["mergeStats"]
        totals = snapshot["totals"]
        print(
            f"Saved {output_path} → {totals['totalShows']} shows "
            f"(live: {ms['liveScrapedCount']}, existing: {ms['previousExistingCount']}, "
            f"advance-carried: {ms['advanceCarriedCount']}) | "
            f"Theatres: {totals['activeTheatres']} | Sold: {totals['soldSeats']:,} | "
            f"Gross: CA$ {totals['grossCad']:,.2f}"
        )

        idx_path = base_dir / mode_subdir(args.mode) / "index.json"
        _write_index(idx_path, args.mode, iso_date, file_stem, snapshot)
        print(f"  → {idx_path} updated")

        if WEBHOOK_URL:
            try:
                headers = {"Content-Type": "application/json"}
                if WEBHOOK_KEY:
                    headers["X-Tracker-Key"] = WEBHOOK_KEY
                r = cffi_requests.post(WEBHOOK_URL, json=snapshot, headers=headers, timeout=15)
                print(f"Dashboard webhook status: {r.status_code}")
            except Exception as exc:
                print(f"Webhook push failed (non-fatal): {exc}")

        if sync_enabled:
            print(f"\n▸ Uploading to {gh_cfg['repo']} …")
            ok, fail = gh_sync_up(gh_cfg, base_dir, iso_date, args.mode)
            print(f"  ↑ Pushed {ok} file(s), {fail} failed")
            if fail > 0:
                return 2

        return 0
    finally:
        if temp_dir and temp_dir.exists():
            shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
