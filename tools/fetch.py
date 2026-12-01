#!/usr/bin/env python3
"""Fetch GoDaddy Auctions public inventory and build a compact seed dataset.

Downloads (no auth required):
  https://inventory.auctions.godaddy.com/all_expiring_auctions.json.zip
  https://inventory.auctions.godaddy.com/closeout_listings.json.zip

Streams each pretty-printed JSON (300MB+ uncompressed) with json.JSONDecoder,
normalizes to the DomainFlipperPro row format, computes the same Flip Score
as the app, keeps the most flip-worthy rows, and writes:

  seed/meta.json
  seed/shard-000.json ... (each <= ~700KB)

Stdlib only. Run:  python tools/fetch.py
"""

from __future__ import annotations

import io
import json
import math
import re
import sys
import time
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

BASE = "https://inventory.auctions.godaddy.com"
FILES = {
    "expiring": f"{BASE}/all_expiring_auctions.json.zip",
    "closeout": f"{BASE}/closeout_listings.json.zip",
}
OUT = Path(__file__).resolve().parent.parent / "seed"
MAX_ROWS_PER_SOURCE = 20000      # cap after ranking, keeps repo light
MIN_SCORE = 42.0                 # floor; closeout gets a cheap-deal exception
CLOSEOUT_CHEAP_PRICE = 25.0
SHARD_BYTES = 700 * 1024

# --- scoring (faithful compact port of DomainFlipperPro/flipper/scoring.py) --

RENEWAL_EST = {
    "com": 23, "net": 15, "org": 12, "io": 60, "ai": 80, "co": 35,
    "app": 20, "dev": 16, "xyz": 15, "me": 25, "cc": 35, "tv": 40,
    "us": 12, "biz": 22, "info": 25, "shop": 40, "online": 35,
    "site": 35, "club": 18, "pro": 25, "ca": 15, "de": 10, "uk": 12,
    "co.uk": 12, "gg": 90, "vc": 45, "so": 80, "to": 50, "in": 12,
    "id": 25, "co.id": 20, "my": 30, "sg": 45, "nl": 10, "fr": 12,
    "es": 12, "it": 12, "eu": 10,
}
TLD_SCORE = {
    "com": 100, "io": 85, "ai": 88, "co": 80, "app": 72, "dev": 70,
    "net": 68, "org": 66, "me": 60, "gg": 55, "cc": 50, "tv": 52,
    "xyz": 42, "us": 45, "ca": 48, "de": 48, "uk": 48, "co.uk": 46,
    "so": 44, "vc": 50, "shop": 45, "inc": 60, "health": 40,
    "id": 40, "co.id": 38, "sg": 42, "my": 38, "nl": 45, "fr": 45,
}
PREMIUM_KEYWORDS = {
    "ai", "crypto", "bitcoin", "nft", "web3", "pay", "bank", "loan", "loans",
    "insurance", "casino", "bet", "betting", "poker", "credit", "mortgage",
    "attorney", "lawyer", "law", "dentist", "doctor", "health", "cbd",
    "realestate", "realty", "homes", "property", "travel", "hotel", "hotels",
    "flight", "flights", "car", "cars", "auto", "truck", "solar", "energy",
    "software", "app", "cloud", "data", "tech", "cyber", "security", "vpn",
    "shop", "store", "buy", "market", "deal", "deals", "coupon", "cheap",
    "finance", "invest", "trading", "stock", "forex", "gold", "tax",
    "jobs", "career", "resume", "hire", "dating", "love", "chat",
    "game", "games", "gaming", "sport", "sports", "news", "blog",
    "food", "recipe", "pizza", "coffee", "wine", "beer", "restaurant",
    "fitness", "gym", "yoga", "diet", "keto", "beauty", "skin", "fashion",
    "pet", "pets", "dog", "cat", "baby", "kids", "toy", "toys",
    "home", "garden", "diy", "tools", "repair", "plumbing", "roofing",
    "marketing", "seo", "ads", "agency", "design", "studio", "media",
    "music", "movie", "movies", "stream", "video", "photo", "art",
    "book", "books", "learn", "school", "course", "courses", "tutor",
    "gift", "gifts", "flower", "flowers", "jewelry", "watch", "watches",
}
VOWELS = set("aeiouy")


def _log1p(x, scale, cap=100.0):
    return 0.0 if x <= 0 else min(cap, math.log1p(x) / math.log(max(scale, 2.0)) * 100.0)


def split_domain(domain):
    parts = domain.lower().strip().split(".")
    if len(parts) >= 3 and parts[-2] in {"co", "com", "net", "org", "ac", "gov"}:
        return ".".join(parts[:-2]), parts[-2] + "." + parts[-1]
    return ".".join(parts[:-1]), parts[-1]


def brandability(sld, tld):
    n = len(sld)
    length = (100 if n <= 3 else 92 if n <= 5 else 78 if n <= 8 else
              60 if n <= 10 else 42 if n <= 13 else 28 if n <= 16 else 12)
    has_hyphen, has_digit = "-" in sld, any(c.isdigit() for c in sld)
    alpha_only = sld.isalpha()
    pattern = 100.0
    if has_hyphen:
        pattern -= 45
    if has_digit:
        pattern -= (25 if not alpha_only and sld.replace("-", "").isalnum() else 15)
    letters = [c for c in sld if c.isalpha()]
    if letters:
        vratio = sum(1 for c in letters if c in VOWELS) / len(letters)
        if 0.25 <= vratio <= 0.6:
            pron = 100.0
        elif 0.15 <= vratio < 0.25 or 0.6 < vratio <= 0.7:
            pron = 60.0
        else:
            pron = 30.0
        if re.search(r"[bcdfghjklmnpqrstvwxz]{5,}", sld):
            pron = min(pron, 25.0)
    else:
        pron = 20.0
    kw = 100.0 if any(k in sld for k in PREMIUM_KEYWORDS) else (65.0 if len(letters) >= 4 else 45.0)
    tld_s = TLD_SCORE.get(tld, 35)
    return min(0.30 * length + 0.20 * max(pattern, 0) + 0.20 * pron + 0.15 * kw + 0.15 * tld_s, 100.0)


def score_record(r, now_ts):
    price = max(r["price"], 0.0)
    valuation = max(r["valuation"], 0.0)
    renewal = RENEWAL_EST.get(r["tld"], 25)
    cost = price + renewal

    ratio = valuation / cost if valuation > 0 and cost > 0 else 0.0
    gap = max(min(40.0 * math.log10(max(ratio, 0.01)), 100.0), 0.0) if ratio else 0.0

    demand = (0.15 * _log1p(r["em_tlds"], 60) + 0.20 * _log1p(r["dev_tlds"], 4000)
              + 0.15 * _log1p(r["kw_regs"], 20000) + 0.30 * _log1p(r["sem_vol"], 3000)
              + 0.20 * min(r["sem_cpc"] / 6.0 * 100.0, 100.0))
    seo = (0.35 * min(r["tf"] * 2.5, 100.0) + 0.25 * min(r["sem_as"] * 2.5, 100.0)
           + 0.25 * _log1p(max(r["refdomains"], r["sem_rds"]), 1500)
           + 0.15 * _log1p(r["backlinks"] or r["sem_bl"], 30000))
    brand = brandability(r["sld"], r["tld"])

    hours_left = (r["end_ts"] - now_ts) / 3600.0 if r["end_ts"] else 9999.0
    time_s = (0.0 if hours_left <= 0 else 100.0 if hours_left <= 12 else
              85.0 if hours_left <= 36 else 65.0 if hours_left <= 72 else
              40.0 if hours_left <= 168 else 20.0)
    bids_s, traffic_s = _log1p(r["bids"], 30), _log1p(r["pageviews"], 1200)
    rev_s = _log1p(r["parking_rev"], 60)
    liq = (0.35 * bids_s + 0.25 * traffic_s + 0.15 * rev_s + 0.25 * 75.0
           if r["source"] == "closeout" else
           0.40 * bids_s + 0.25 * traffic_s + 0.10 * rev_s + 0.25 * time_s)

    score = 0.26 * gap + 0.30 * demand + 0.12 * seo + 0.20 * brand + 0.12 * liq

    if valuation > 0:
        resale_mid = valuation * (0.02 + 0.06 * demand / 100.0)
        resale_mid = max(resale_mid, min(r["sem_vol"] * r["sem_cpc"] * 0.5, valuation * 0.15))
    else:
        resale_mid = max((brand + demand) * 4.0, 20.0)

    tags = []
    if ratio >= 25 and valuation >= 400:
        tags.append("undervalued")
    if seo >= 45:
        tags.append("seo-asset")
    if r["pageviews"] >= 100 or r["parking_rev"] >= 2:
        tags.append("traffic")
    if brand >= 70:
        tags.append("brandable")
    if demand >= 55:
        tags.append("high-demand")
    if r["age"] >= 10:
        tags.append("aged")
    if r["bids"] >= 3:
        tags.append("hot-auction")
    if r["sem_cpc"] >= 2.5:
        tags.append("high-cpc")

    r.update({
        "score": round(score, 1), "s_gap": round(gap, 1), "s_demand": round(demand, 1),
        "s_seo": round(seo, 1), "s_brand": round(brand, 1), "s_liq": round(liq, 1),
        "cost": round(cost, 2), "renewal": renewal, "gap_ratio": round(ratio, 1),
        "resale_low": round(resale_mid * 0.35, 0), "resale_mid": round(resale_mid, 0),
        "resale_high": round(resale_mid * 2.5, 0),
        "roi_x": round(resale_mid / cost, 1) if cost > 0 else 0.0,
        "hours_left": round(hours_left, 1), "tags": ",".join(tags),
    })
    return r


# --- parsing ---------------------------------------------------------------

def _money(v):
    if v in (None, ""):
        return 0.0
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).replace("$", "").replace(",", "").strip() or 0)
    except ValueError:
        return 0.0


def _int(v):
    try:
        return int(float(v or 0))
    except (TypeError, ValueError):
        return 0


def _ts(v):
    if not v:
        return 0
    try:
        return int(datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return 0


def normalize(rec, source):
    domain = str(rec.get("domainName") or "").strip().lower()
    if not domain or "." not in domain or len(domain) > 253:
        return None
    sld, tld = split_domain(domain)
    return {
        "domain": domain, "sld": sld, "tld": tld, "len": len(sld), "source": source,
        "type": str(rec.get("auctionType") or ("BuyNow" if source == "closeout" else "Bid")),
        "price": _money(rec.get("price")), "valuation": _money(rec.get("valuation")),
        "bids": _int(rec.get("numberOfBids")), "age": _int(rec.get("domainAge")),
        "pageviews": _int(rec.get("pageviews")),
        "parking_rev": _money(rec.get("monthlyParkingRevenue")),
        "adult": 1 if rec.get("isAdult") in (True, "true", "True", 1, "1") else 0,
        "tf": _int(rec.get("majesticTf")), "cf": _int(rec.get("majesticCf")),
        "backlinks": _int(rec.get("majesticBacklinks")),
        "refdomains": _int(rec.get("majesticReferringDomains")),
        "em_tlds": _int(rec.get("exactMatchTlds")),
        "kw_regs": _int(rec.get("keywordRegistrations")),
        "dev_tlds": _int(rec.get("developedTlds")),
        "sem_as": _int(rec.get("semrushAs")),
        "sem_rds": _int(rec.get("semrushReferringDomains")),
        "sem_bl": _int(rec.get("semrushBacklinks")),
        "sem_indexed": _int(rec.get("semrushIndexedPages")),
        "sem_vol": float(rec.get("semrushSearchVolume") or 0),
        "sem_cpc": float(rec.get("semrushCpc") or 0.0),
        "end_ts": _ts(rec.get("auctionEndTime")), "link": str(rec.get("link") or ""),
    }


def iter_objects(fobj):
    """Yield JSON objects from a streaming 'data' array (pretty-printed, any size)."""
    dec = json.JSONDecoder()
    buf, pos, started = "", 0, False
    eof = False

    def fill():
        nonlocal buf, pos, eof
        if pos > 1 << 20:
            buf, pos = buf[pos:], 0
        chunk = fobj.read(1 << 20)
        if chunk:
            buf += chunk if isinstance(chunk, str) else chunk.decode("utf-8", "replace")
        else:
            eof = True

    fill()
    while True:
        while pos < len(buf) and buf[pos] in " \t\r\n,":
            pos += 1
        if pos >= len(buf):
            if eof:
                return
            fill()
            continue
        c = buf[pos]
        if c == "]":
            return
        if not started:
            if c == "[":
                started, pos = True, pos + 1
                continue
            pos += 1
            continue
        while True:
            try:
                obj, end = dec.raw_decode(buf, pos)
                pos = end
                yield obj
                break
            except json.JSONDecodeError:
                if eof:
                    return
                fill()


def read_meta_date(fobj):
    head = fobj.read(65536)
    m = re.search(r'"lastBuildDate"\s*:\s*"([^"]+)"', head)
    fobj.seek(0)
    return m.group(1) if m else ""


# --- pipeline ----------------------------------------------------------------

def download(url, dest):
    print(f"download {url}", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "godaddy-data-bridge/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, open(dest, "wb") as out:
        while True:
            chunk = resp.read(1 << 20)
            if not chunk:
                break
            out.write(chunk)
    return dest


def keep(r):
    if r["adult"]:
        return False
    if r["score"] >= MIN_SCORE:
        return True
    return r["source"] == "closeout" and r["price"] <= CLOSEOUT_CHEAP_PRICE and r["score"] >= 36.0


def process(zip_path, source, now_ts):
    kept, scanned = [], 0
    with zipfile.ZipFile(zip_path) as zf:
        name = next(n for n in zf.namelist() if n.endswith(".json"))
        with zf.open(name) as raw:
            fobj = io.TextIOWrapper(raw, encoding="utf-8", errors="replace")
            meta_date = read_meta_date(fobj)
            for rec in iter_objects(fobj):
                scanned += 1
                row = normalize(rec, source)
                if row is None:
                    continue
                score_record(row, now_ts)
                if keep(row):
                    kept.append(row)
                if scanned % 100000 == 0:
                    print(f"  {source}: {scanned:,} scanned, {len(kept):,} kept", flush=True)
    kept.sort(key=lambda r: r["score"], reverse=True)
    kept = kept[:MAX_ROWS_PER_SOURCE]
    print(f"  {source}: done — {scanned:,} scanned, kept top {len(kept):,} (build {meta_date})", flush=True)
    return kept, {"meta": {"lastBuildDate": meta_date}, "scanned": scanned, "kept": len(kept)}


def main():
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    for old in OUT.glob("shard-*.json"):
        old.unlink()

    tmp = OUT.parent / ".tmp"
    tmp.mkdir(exist_ok=True)
    now_ts = datetime.now(timezone.utc).timestamp()

    rows, stats = [], {}
    for source, url in FILES.items():
        zp = tmp / f"{source}.zip"
        download(url, zp)
        kept, stats[source] = process(zp, source, now_ts)
        rows.extend(kept)
        zp.unlink()

    # cheap_rank: score-first, so the best low-price deals surface first
    rows.sort(key=lambda r: (r["score"], -r["price"]), reverse=True)
    for i, r in enumerate(rows, 1):
        r2 = {"id": i}
        r2.update(r)
        rows[i - 1] = r2

    shard_idx, buf, buf_size = 0, [], 2
    for r in rows:
        line = json.dumps(r, separators=(",", ":"), ensure_ascii=False)
        if buf_size + len(line) + 1 > SHARD_BYTES and buf:
            (OUT / f"shard-{shard_idx:03d}.json").write_text("[" + ",".join(buf) + "]", encoding="utf-8")
            shard_idx, buf, buf_size = shard_idx + 1, [], 2
        buf.append(line)
        buf_size += len(line) + 1
    if buf:
        (OUT / f"shard-{shard_idx:03d}.json").write_text("[" + ",".join(buf) + "]", encoding="utf-8")
        shard_idx += 1

    meta = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "shards": shard_idx, "total_kept": len(rows), "stats": stats,
    }
    (OUT / "meta.json").write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    print(f"seed written: {len(rows):,} rows in {shard_idx} shards ({time.time() - t0:.0f}s)", flush=True)


if __name__ == "__main__":
    sys.exit(main())
