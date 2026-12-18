#!/usr/bin/env python3
"""Crawl ShopeeFood / DeliveryNow v6 store dishes API using Playwright.

Supports three discovery modes:
  1. --keyword "Phê La" [--city ha-noi]
  2. --search-url "https://shopeefood.vn/ha-noi/danh-sach-dia-diem-giao-tan-noi?q=Ph%C3%AA%20La"
  3. --ids 1266893,1263631  or  --ids-file restaurant_ids.json

Opens a ShopeeFood page once in Playwright so the official web app initializes
its session and request hooks, optionally discovers restaurant_ids & metadata
via `search_global` + `get_infos`, and fetches `/api/v6/buyer/store/dishes`
for every target store from inside the browser page context.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlencode, urlparse

from playwright.sync_api import Page, Response, sync_playwright

API_BASE_URL = "https://gappapi.deliverynow.vn/api/v6/buyer/store/dishes"
SEARCH_GLOBAL_URL = "https://gappapi.deliverynow.vn/api/delivery/search_global"
GET_INFOS_URL = "https://gappapi.deliverynow.vn/api/delivery/get_infos"

DEFAULT_SEED_URL = "https://shopeefood.vn/ha-noi/bong-bieng-149-nguyen-van-loc"
DEFAULT_CITY_SLUG = "ha-noi"
FALLBACK_CITY_IDS = {
    "ho-chi-minh": 217,
    "ha-noi": 218,
    "da-nang": 219,
    "hai-phong": 220,
    "can-tho": 221,
    "dong-nai": 222,
    "vung-tau": 223,
    "khanh-hoa": 248,
    "nghe-an": 257,
    "hue": 273,
}
DEFAULT_FOODY_HEADERS = {
    "x-foody-access-token": "",
    "x-foody-api-version": "1",
    "x-foody-app-type": "1004",
    "x-foody-client-id": "",
    "x-foody-client-language": "vi",
    "x-foody-client-type": "1",
    "x-foody-client-version": "3.0.0",
}


def slugify(text: str) -> str:
    """Convert Vietnamese text into a clean filesystem-safe slug."""
    normalized = text.replace("đ", "d").replace("Đ", "D")
    normalized = unicodedata.normalize("NFKD", normalized)
    ascii_text = normalized.encode("ascii", "ignore").decode("ascii").lower()
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_text).strip("-")
    return slug or "dataset"


def normalize_text(text: str) -> str:
    """Normalize whitespace and lowercase for comparison."""
    return " ".join((text or "").strip().lower().split())


def parse_search_url(search_url: str) -> tuple[str, str]:
    """Extract (city_slug, keyword) from a ShopeeFood search URL."""
    parsed = urlparse(search_url)
    path_parts = [part for part in parsed.path.split("/") if part]
    city_slug = path_parts[0] if path_parts else DEFAULT_CITY_SLUG
    qs = parse_qs(parsed.query)
    keyword = (qs.get("q") or [""])[0].strip()
    if not keyword:
        raise ValueError(
            f"Could not find non-empty '?q=' query parameter in --search-url: {search_url}"
        )
    return city_slug, keyword


def build_search_url(city_slug: str, keyword: str) -> str:
    return (
        f"https://shopeefood.vn/{city_slug}/danh-sach-dia-diem-giao-tan-noi"
        f"?q={quote(keyword)}"
    )


def load_restaurant_ids(ids_arg: str | None, ids_file: Path) -> list[int]:
    """Load restaurant IDs from CLI --ids or a JSON/text file."""
    if ids_arg:
        raw_items = [item.strip() for item in ids_arg.split(",") if item.strip()]
    else:
        if not ids_file.exists():
            raise FileNotFoundError(f"IDs file not found: {ids_file}")
        text = ids_file.read_text(encoding="utf-8").strip()
        if ids_file.suffix.lower() == ".json":
            parsed = json.loads(text)
            if not isinstance(parsed, list):
                raise ValueError(f"Expected a JSON array in {ids_file}")
            raw_items = [str(x).strip() for x in parsed]
        else:
            raw_items = [line.strip() for line in text.splitlines() if line.strip()]

    result: list[int] = []
    seen: set[int] = set()
    for item in raw_items:
        rid = int(item)
        if rid not in seen:
            seen.add(rid)
            result.append(rid)
    return result


def build_dishes_url(
    restaurant_id: int,
    delivery_type: int,
    shipping_type: int,
    enable_uni_mart_ab: int,
) -> str:
    params = urlencode(
        {
            "restaurant_id": restaurant_id,
            "delivery_type": delivery_type,
            "shipping_type": shipping_type,
            "enable_uni_mart_ab": enable_uni_mart_ab,
        }
    )
    return f"{API_BASE_URL}?{params}"


def open_seed_page(
    page: Page,
    seed_url: str,
    max_retries: int,
    retry_wait: float,
    expect_search: bool = False,
) -> tuple[dict[str, str], dict[str, int]]:
    """Load the seed ShopeeFood page, wait for its API layer, and capture metadata."""
    captured_headers: dict[str, str] = {}
    city_map: dict[str, int] = dict(FALLBACK_CITY_IDS)
    state = {"api_ready": False}

    def on_response(resp: Response) -> None:
        if "gappapi.deliverynow.vn/api/" not in resp.url:
            return
        for k, v in resp.request.headers.items():
            if k.lower().startswith("x-foody-"):
                captured_headers[k.lower()] = v
        if "meta/get_metadata" in resp.url and resp.status == 200:
            try:
                body = resp.json()
                cities = ((body.get("reply") or {}).get("country") or {}).get("cities") or []
                for c in cities:
                    slug = c.get("url_rewrite_name")
                    cid = c.get("id")
                    if slug and cid:
                        city_map[str(slug).lower()] = int(cid)
            except Exception:
                pass
        if expect_search:
            if "delivery/search_global" in resp.url and resp.status == 200:
                state["api_ready"] = True
        else:
            if "/api/v6/buyer/store/dishes" in resp.url and resp.status == 200:
                state["api_ready"] = True

    page.on("response", on_response)

    status = None
    for attempt in range(1, max_retries + 1):
        resp = page.goto(seed_url, wait_until="domcontentloaded", timeout=30_000)
        status = resp.status if resp else None
        remaining = resp.headers.get("x-ratelimit-remaining") if resp else None
        print(
            f"[seed] attempt {attempt}/{max_retries}: HTTP {status} "
            f"(x-ratelimit-remaining={remaining})",
            flush=True,
        )
        if status == 200:
            break
        if attempt < max_retries:
            wait_sec = retry_wait * attempt
            print(
                f"[seed] Received HTTP {status} (likely gateway rate limit). "
                f"Waiting {wait_sec:.0f}s before retry...",
                flush=True,
            )
            time.sleep(wait_sec)
    else:
        raise RuntimeError(
            f"Failed to load seed page {seed_url} after {max_retries} attempts "
            f"(last HTTP status: {status})."
        )

    # Wait up to 15s for the SPA to complete its initial API call
    for _ in range(30):
        if state["api_ready"]:
            break
        page.wait_for_timeout(500)

    if not state["api_ready"]:
        page.wait_for_timeout(2000)

    merged_headers = dict(DEFAULT_FOODY_HEADERS)
    merged_headers.update(captured_headers)
    return merged_headers, city_map


def xhr_request_in_page(
    page: Page,
    method: str,
    url: str,
    foody_headers: dict[str, str],
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute GET/POST via XMLHttpRequest inside the loaded ShopeeFood page."""
    return page.evaluate(
        """async ({ method, url, headers, payload }) => {
            return await new Promise((resolve) => {
                const xhr = new XMLHttpRequest();
                xhr.open(method, url, true);
                xhr.setRequestHeader("Accept", "application/json, text/plain, */*");
                if (payload !== null) {
                    xhr.setRequestHeader("Content-Type", "application/json;charset=UTF-8");
                }
                for (const [k, v] of Object.entries(headers)) {
                    xhr.setRequestHeader(k, v);
                }
                xhr.onload = () => {
                    let json = null;
                    let parseError = null;
                    try {
                        json = JSON.parse(xhr.responseText);
                    } catch (err) {
                        parseError = String(err);
                    }
                    resolve({
                        status: xhr.status,
                        json,
                        rawText: json ? null : xhr.responseText.slice(0, 500),
                        parseError,
                    });
                };
                xhr.onerror = () => resolve({
                    status: 0,
                    json: null,
                    rawText: null,
                    parseError: "XMLHttpRequest network error",
                });
                xhr.send(payload !== null ? JSON.stringify(payload) : null);
            });
        }""",
        {"method": method, "url": url, "headers": foody_headers, "payload": payload},
    )


def xhr_with_retries(
    page: Page,
    method: str,
    url: str,
    foody_headers: dict[str, str],
    payload: dict[str, Any] | None,
    retries: int,
    retry_wait: float,
    ok_check: Any,
    label: str,
) -> dict[str, Any]:
    """Run an in-page XHR with backoff retries on transient HTTP errors."""
    result: dict[str, Any] = {}
    for attempt in range(1, retries + 1):
        result = xhr_request_in_page(page, method, url, foody_headers, payload)
        status = result.get("status")
        body = result.get("json")
        if status == 200 and ok_check(body):
            return result
        if status in (429, 502, 503, 504) and attempt < retries:
            wait_sec = retry_wait * attempt
            print(f"[{label}] HTTP {status}, retrying in {wait_sec:.0f}s...", flush=True)
            time.sleep(wait_sec)
        else:
            break
    return result


def fetch_store_infos(
    page: Page,
    restaurant_ids: list[int],
    foody_headers: dict[str, str],
    retries: int,
    retry_wait: float,
    chunk_size: int = 50,
) -> list[dict[str, Any]]:
    """Fetch store metadata via POST /api/delivery/get_infos in chunks."""
    all_infos: list[dict[str, Any]] = []
    for i in range(0, len(restaurant_ids), chunk_size):
        chunk = restaurant_ids[i : i + chunk_size]
        res = xhr_with_retries(
            page=page,
            method="POST",
            url=GET_INFOS_URL,
            foody_headers=foody_headers,
            payload={"restaurant_ids": chunk},
            retries=retries,
            retry_wait=retry_wait,
            ok_check=lambda b: isinstance(b, dict) and b.get("result") == "success",
            label=f"get_infos {i + 1}-{i + len(chunk)}",
        )
        body = res.get("json")
        if res.get("status") != 200 or not isinstance(body, dict):
            raise RuntimeError(
                f"get_infos failed for chunk starting at {i}: status={res.get('status')}, "
                f"body={body or res.get('rawText')}"
            )
        infos = (body.get("reply") or {}).get("delivery_infos") or []
        all_infos.extend(infos)
        if i + chunk_size < len(restaurant_ids):
            time.sleep(0.5)
    return all_infos


def matches_keyword_word_boundary(text: str, keyword: str) -> bool:
    """Check if keyword matches as whole words (avoiding 'Phê La' matching 'Cà Phê Lang Thang')."""
    t = normalize_text(text)
    k = normalize_text(keyword)
    if not k:
        return True
    pattern = r"(?<!\w)" + re.escape(k) + r"(?!\w)"
    return re.search(pattern, t, flags=re.UNICODE) is not None


def filter_discovered_stores(
    stores: list[dict[str, Any]],
    keyword: str,
    filter_mode: str,
    explicit_brand_id: int | None,
) -> tuple[list[dict[str, Any]], str]:
    """Filter raw search store list according to filter_mode / explicit_brand_id."""
    if explicit_brand_id is not None:
        matched = [s for s in stores if s.get("brand_id") == explicit_brand_id]
        return matched, f"explicit brand_id={explicit_brand_id}"

    if filter_mode == "all":
        return stores, "all search results (unfiltered)"

    if filter_mode == "name":
        matched = [s for s in stores if matches_keyword_word_boundary(s.get("name") or "", keyword)]
        return matched, f"word-boundary name match for '{keyword}'"

    # Default: filter_mode == "brand"
    # Find official brand_ids (> 0) whose brand.name matches the keyword cleanly
    brand_counts: dict[int, tuple[str, int]] = {}
    for s in stores:
        bid = s.get("brand_id") or 0
        brand_obj = s.get("brand")
        bname = brand_obj.get("name") if isinstance(brand_obj, dict) else ""
        if bid > 0 and bname and matches_keyword_word_boundary(bname, keyword):
            prev_name, prev_cnt = brand_counts.get(bid, (bname, 0))
            brand_counts[bid] = (prev_name, prev_cnt + 1)

    if brand_counts:
        # Select matching official brand(s)
        matched_brand_ids = set(brand_counts.keys())
        matched = [s for s in stores if s.get("brand_id") in matched_brand_ids]
        summary = ", ".join(
            f"brand_id={bid} ('{bname}', {cnt} stores)"
            for bid, (bname, cnt) in sorted(brand_counts.items(), key=lambda kv: -kv[1][1])
        )
        return matched, f"official brand match: {summary}"

    # Fallback for independent / non-chain shops
    matched = [s for s in stores if matches_keyword_word_boundary(s.get("name") or "", keyword)]
    return matched, f"no official brand match -> fallback name match for '{keyword}'"


def discover_stores_by_keyword(
    page: Page,
    keyword: str,
    city_id: int,
    foody_headers: dict[str, str],
    filter_mode: str,
    explicit_brand_id: int | None,
    limit: int | None,
    retries: int,
    retry_wait: float,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    """Call search_global + get_infos to discover stores for a keyword."""
    search_payload = {
        "category_group": 1,
        "delivery_only": True,
        "keyword": keyword,
        "sort_type": 8,
        "foody_services": [1],
        "full_restaurant_ids": True,
        "city_id": city_id,
    }
    res = xhr_with_retries(
        page=page,
        method="POST",
        url=SEARCH_GLOBAL_URL,
        foody_headers=foody_headers,
        payload=search_payload,
        retries=retries,
        retry_wait=retry_wait,
        ok_check=lambda b: isinstance(b, dict) and b.get("result") == "success",
        label=f"search_global '{keyword}'",
    )
    body = res.get("json")
    if res.get("status") != 200 or not isinstance(body, dict):
        raise RuntimeError(
            f"search_global failed for '{keyword}': status={res.get('status')}, "
            f"body={body or res.get('rawText')}"
        )

    blocks = (body.get("reply") or {}).get("search_result") or []
    # Prefer foody_service == 1 (Food delivery); fall back to largest block
    food_block = next((b for b in blocks if b.get("foody_service") == 1), None)
    if food_block is None and blocks:
        food_block = max(blocks, key=lambda b: len(b.get("restaurant_ids") or []))

    raw_ids = [int(x) for x in ((food_block or {}).get("restaurant_ids") or [])]
    # Deduplicate preserving order
    seen_ids: set[int] = set()
    unique_ids: list[int] = []
    for rid in raw_ids:
        if rid not in seen_ids:
            seen_ids.add(rid)
            unique_ids.append(rid)

    print(
        f"[search] keyword='{keyword}' (city_id={city_id}) -> "
        f"{len(unique_ids)} raw restaurant_ids from search_global",
        flush=True,
    )
    if not unique_ids:
        return [], [], "no results"

    raw_stores = fetch_store_infos(
        page=page,
        restaurant_ids=unique_ids,
        foody_headers=foody_headers,
        retries=retries,
        retry_wait=retry_wait,
    )
    selected_stores, filter_desc = filter_discovered_stores(
        stores=raw_stores,
        keyword=keyword,
        filter_mode=filter_mode,
        explicit_brand_id=explicit_brand_id,
    )
    if limit is not None and limit > 0:
        selected_stores = selected_stores[:limit]
        filter_desc += f" (limited to {limit})"

    print(
        f"[search] selected {len(selected_stores)}/{len(raw_stores)} stores ({filter_desc})",
        flush=True,
    )
    return selected_stores, raw_stores, filter_desc


def normalize_store_row(store: dict[str, Any]) -> dict[str, Any]:
    """Flatten a get_infos delivery_info object into a clean tabular row."""
    brand_obj = store.get("brand") if isinstance(store.get("brand"), dict) else {}
    rating_obj = store.get("rating") if isinstance(store.get("rating"), dict) else {}
    pos_obj = store.get("position") if isinstance(store.get("position"), dict) else {}
    return {
        "restaurant_id": store.get("restaurant_id"),
        "delivery_id": store.get("delivery_id") or store.get("id"),
        "brand_id": store.get("brand_id"),
        "brand_name": brand_obj.get("name"),
        "restaurant_name": store.get("name"),
        "address": store.get("address"),
        "url": store.get("url"),
        "rating_avg": rating_obj.get("avg"),
        "rating_total_review": rating_obj.get("total_review"),
        "rating_display_total": rating_obj.get("display_total_review"),
        "store_total_order": store.get("total_order"),
        "is_open": store.get("is_open"),
        "is_quality_merchant": store.get("is_quality_merchant"),
        "city_id": store.get("city_id"),
        "district_id": store.get("district_id"),
        "lat": pos_obj.get("latitude"),
        "lng": pos_obj.get("longitude"),
    }


def extract_flat_rows(
    restaurant_id: int,
    payload: dict[str, Any],
    store_meta: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Flatten catalogs -> dishes into tabular rows for CSV export."""
    rows: list[dict[str, Any]] = []
    data = payload.get("data") if isinstance(payload, dict) else None
    catalogs = data.get("catalogs") if isinstance(data, dict) else None
    if not isinstance(catalogs, list):
        return rows

    brand_name = store_meta.get("brand_name") if store_meta else None
    restaurant_name = store_meta.get("restaurant_name") if store_meta else None
    restaurant_address = store_meta.get("address") if store_meta else None

    for catalog in catalogs:
        if not isinstance(catalog, dict):
            continue
        catalog_id = catalog.get("id")
        catalog_name = catalog.get("name")
        is_group_discount = catalog.get("is_group_discount")
        dishes = catalog.get("dishes") or []
        for dish in dishes:
            if not isinstance(dish, dict):
                continue
            price_obj = dish.get("price")
            discount_obj = dish.get("discount_price")
            price_val = price_obj.get("value") if isinstance(price_obj, dict) else price_obj
            discount_val = (
                discount_obj.get("value") if isinstance(discount_obj, dict) else discount_obj
            )
            category_info = dish.get("category_info")
            category_name = (
                category_info.get("name_vi") if isinstance(category_info, dict) else None
            )
            sale_time_info = dish.get("sale_time_info")
            is_in_sale_time = (
                sale_time_info.get("is_in_sale_time")
                if isinstance(sale_time_info, dict)
                else None
            )
            row: dict[str, Any] = {
                "restaurant_id": restaurant_id,
            }
            if store_meta is not None:
                row["brand_name"] = brand_name
                row["restaurant_name"] = restaurant_name
                row["restaurant_address"] = restaurant_address
            row.update(
                {
                    "catalog_id": catalog_id,
                    "catalog_name": catalog_name,
                    "is_group_discount": is_group_discount,
                    "dish_catalog_id": dish.get("catalog_id"),
                    "dish_id": dish.get("id"),
                    "dish_name": dish.get("name"),
                    "description": dish.get("description"),
                    "price": price_val,
                    "discount_price": discount_val,
                    "list_price": dish.get("list_price"),
                    "discount_remaining_quantity": dish.get("discount_remaining_quantity"),
                    "listing_status": dish.get("listing_status"),
                    "is_hidden": dish.get("is_hidden"),
                    "is_in_sale_time": is_in_sale_time,
                    "total_order": dish.get("total_order"),
                    "sales_volume_mask": dish.get("sales_volume_mask"),
                    "total_like": dish.get("total_like"),
                    "rating_good": dish.get("rating_good"),
                    "category_name_vi": category_name,
                    "mms_image": dish.get("mms_image"),
                }
            )
            rows.append(row)
    return rows


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    fieldnames = list(rows[0].keys())
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Crawl ShopeeFood v6 store dishes API responses with Playwright."
    )
    # Discovery options
    parser.add_argument(
        "--keyword",
        type=str,
        default=None,
        help="Search keyword on ShopeeFood (e.g. 'Phê La', 'Katinat') to auto-discover restaurant_ids.",
    )
    parser.add_argument(
        "--search-url",
        type=str,
        default=None,
        help="Full ShopeeFood search URL (e.g. 'https://shopeefood.vn/ha-noi/danh-sach-dia-diem-giao-tan-noi?q=Katinat').",
    )
    parser.add_argument(
        "--city",
        type=str,
        default=DEFAULT_CITY_SLUG,
        help=f"City URL slug used with --keyword (default: {DEFAULT_CITY_SLUG}, e.g. ho-chi-minh, da-nang).",
    )
    parser.add_argument(
        "--filter-mode",
        choices=("brand", "name", "all"),
        default="brand",
        help="How to filter search results: 'brand' (default: official brand match with name fallback), 'name' (word-boundary name match), or 'all' (no filter).",
    )
    parser.add_argument(
        "--brand-id",
        type=int,
        default=None,
        help="Optional explicit brand_id filter when searching.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional max number of discovered stores to crawl.",
    )
    # Direct IDs options
    parser.add_argument(
        "--ids",
        type=str,
        default=None,
        help="Comma-separated restaurant IDs (overrides --ids-file).",
    )
    parser.add_argument(
        "--ids-file",
        type=Path,
        default=Path(__file__).with_name("restaurant_ids.json"),
        help="Path to JSON array or newline-separated file of restaurant IDs.",
    )
    parser.add_argument(
        "--seed-url",
        type=str,
        default=DEFAULT_SEED_URL,
        help="ShopeeFood page used to initialize the browser session (for ID-list mode).",
    )
    # Dishes API query parameters
    parser.add_argument("--delivery-type", type=int, default=1)
    parser.add_argument("--shipping-type", type=int, default=1)
    parser.add_argument("--enable-uni-mart-ab", type=int, default=0)
    # Output & execution controls
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Output directory. Defaults to 'output/datasets/<keyword-slug>' in search mode, or 'output' in ID-list mode.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.0,
        help="Delay in seconds between restaurant API requests.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=4,
        help="Retries on transient HTTP errors (e.g., 503 / 429).",
    )
    parser.add_argument(
        "--retry-wait",
        type=float,
        default=10.0,
        help="Base wait time in seconds before retrying transient errors.",
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        help="Run Chromium with a visible window instead of headless mode.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    search_mode = bool(args.keyword or args.search_url)

    city_slug = args.city.strip().lower()
    keyword: str | None = None
    seed_url = args.seed_url

    if args.search_url:
        parsed_city, parsed_kw = parse_search_url(args.search_url)
        city_slug = parsed_city.lower()
        keyword = args.keyword.strip() if args.keyword else parsed_kw
        seed_url = args.search_url
    elif args.keyword:
        keyword = args.keyword.strip()
        seed_url = build_search_url(city_slug, keyword)

    if args.output_dir is not None:
        output_dir = args.output_dir
    elif search_mode and keyword:
        output_dir = Path(__file__).with_name("output") / "datasets" / slugify(keyword)
    else:
        output_dir = Path(__file__).with_name("output")

    raw_dir = output_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    all_records: list[dict[str, Any]] = []
    flat_rows: list[dict[str, Any]] = []
    failed_ids: list[int] = []
    store_meta_by_id: dict[int, dict[str, Any]] = {}
    selected_stores: list[dict[str, Any]] = []
    raw_search_stores: list[dict[str, Any]] = []
    filter_desc = ""

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=not args.headed)
        context = browser.new_context(locale="vi-VN")
        page = context.new_page()

        try:
            foody_headers, city_map = open_seed_page(
                page=page,
                seed_url=seed_url,
                max_retries=args.retries,
                retry_wait=args.retry_wait,
                expect_search=search_mode,
            )

            if search_mode and keyword:
                city_id = city_map.get(city_slug)
                if city_id is None:
                    raise ValueError(
                        f"Unknown city slug '{city_slug}'. Available examples: "
                        f"{', '.join(sorted(list(city_map.keys()))[:10])}"
                    )
                selected_stores, raw_search_stores, filter_desc = discover_stores_by_keyword(
                    page=page,
                    keyword=keyword,
                    city_id=city_id,
                    foody_headers=foody_headers,
                    filter_mode=args.filter_mode,
                    explicit_brand_id=args.brand_id,
                    limit=args.limit,
                    retries=args.retries,
                    retry_wait=args.retry_wait,
                )
                restaurant_ids = [
                    int(s["restaurant_id"])
                    for s in selected_stores
                    if s.get("restaurant_id") is not None
                ]
                for s in selected_stores:
                    rid = int(s["restaurant_id"])
                    store_meta_by_id[rid] = normalize_store_row(s)

                # Save discovery outputs
                (output_dir / "stores_raw_search.json").write_text(
                    json.dumps(raw_search_stores, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                (output_dir / "stores.json").write_text(
                    json.dumps(selected_stores, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                write_csv(
                    output_dir / "stores.csv",
                    [store_meta_by_id[rid] for rid in restaurant_ids],
                )
                (output_dir / "restaurant_ids.json").write_text(
                    json.dumps(restaurant_ids, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
            else:
                restaurant_ids = load_restaurant_ids(args.ids, args.ids_file)
                if restaurant_ids:
                    try:
                        infos = fetch_store_infos(
                            page=page,
                            restaurant_ids=restaurant_ids,
                            foody_headers=foody_headers,
                            retries=args.retries,
                            retry_wait=args.retry_wait,
                        )
                        for s in infos:
                            if s.get("restaurant_id") is not None:
                                store_meta_by_id[int(s["restaurant_id"])] = normalize_store_row(s)
                        if store_meta_by_id:
                            (output_dir / "stores.json").write_text(
                                json.dumps(infos, ensure_ascii=False, indent=2),
                                encoding="utf-8",
                            )
                            write_csv(
                                output_dir / "stores.csv",
                                [
                                    store_meta_by_id[rid]
                                    for rid in restaurant_ids
                                    if rid in store_meta_by_id
                                ],
                            )
                    except Exception as exc:
                        print(f"[warn] Could not enrich store metadata via get_infos: {exc}", flush=True)

            if not restaurant_ids:
                print("No restaurant IDs to crawl.", file=sys.stderr)
                return 1

            print(f"Crawling {len(restaurant_ids)} restaurant IDs into {output_dir}...", flush=True)

            for idx, rid in enumerate(restaurant_ids, start=1):
                api_url = build_dishes_url(
                    restaurant_id=rid,
                    delivery_type=args.delivery_type,
                    shipping_type=args.shipping_type,
                    enable_uni_mart_ab=args.enable_uni_mart_ab,
                )
                result = xhr_with_retries(
                    page=page,
                    method="GET",
                    url=api_url,
                    foody_headers=foody_headers,
                    payload=None,
                    retries=args.retries,
                    retry_wait=args.retry_wait,
                    ok_check=lambda b: isinstance(b, dict) and b.get("code") == 0,
                    label=f"{idx}/{len(restaurant_ids)} rid={rid}",
                )

                status = result.get("status")
                payload = result.get("json")
                fetched_at = datetime.now(timezone.utc).isoformat()
                meta = store_meta_by_id.get(rid)
                store_label = f" ({meta['restaurant_name']})" if meta and meta.get("restaurant_name") else ""

                if status == 200 and isinstance(payload, dict) and payload.get("code") == 0:
                    raw_path = raw_dir / f"dishes_{rid}.json"
                    raw_path.write_text(
                        json.dumps(payload, ensure_ascii=False, indent=2),
                        encoding="utf-8",
                    )
                    rows = extract_flat_rows(rid, payload, store_meta=meta)
                    flat_rows.extend(rows)
                    catalogs = (payload.get("data") or {}).get("catalogs") or []
                    print(
                        f"[{idx}/{len(restaurant_ids)}] restaurant_id={rid}{store_label} -> "
                        f"OK ({len(catalogs)} catalogs, {len(rows)} dishes)",
                        flush=True,
                    )
                    record: dict[str, Any] = {
                        "restaurant_id": rid,
                        "url": api_url,
                        "status": status,
                        "fetched_at": fetched_at,
                        "response": payload,
                    }
                    if meta:
                        record["store"] = meta
                    all_records.append(record)
                else:
                    failed_ids.append(rid)
                    print(
                        f"[{idx}/{len(restaurant_ids)}] restaurant_id={rid}{store_label} -> "
                        f"FAILED (status={status}, error={result.get('parseError')}, "
                        f"body={payload or result.get('rawText')})",
                        file=sys.stderr,
                        flush=True,
                    )
                    record = {
                        "restaurant_id": rid,
                        "url": api_url,
                        "status": status,
                        "fetched_at": fetched_at,
                        "response": payload,
                        "error": result.get("parseError") or result.get("rawText"),
                    }
                    if meta:
                        record["store"] = meta
                    all_records.append(record)

                if idx < len(restaurant_ids) and args.delay > 0:
                    time.sleep(args.delay)
        finally:
            browser.close()

    combined_path = output_dir / "all_dishes_raw.json"
    combined_path.write_text(
        json.dumps(all_records, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    csv_path = output_dir / "dishes_flat.csv"
    write_csv(csv_path, flat_rows)

    print(
        f"\nDone: {len(restaurant_ids) - len(failed_ids)}/{len(restaurant_ids)} succeeded, "
        f"{len(flat_rows)} total dish rows.",
        flush=True,
    )
    if filter_desc:
        print(f"Discovery filter  : {filter_desc}")
    print(f"Output directory  : {output_dir}")
    print(f"Raw per-store JSON: {raw_dir}")
    print(f"Combined JSON     : {combined_path}")
    if flat_rows:
        print(f"Flattened CSV     : {csv_path}")
    if (output_dir / "stores.csv").exists():
        print(f"Stores CSV        : {output_dir / 'stores.csv'}")

    return 1 if failed_ids else 0


if __name__ == "__main__":
    raise SystemExit(main())
