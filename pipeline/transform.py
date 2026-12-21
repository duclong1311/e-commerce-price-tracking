"""Pure transformation and cleaning logic for ShopeeFood Bronze -> Silver data.

Fixes all audited data quality issues before loading into BigQuery:
  1. Deduplicates virtual promo catalogs (catalog_id < 0, e.g. -1 "Mon Dang Giam")
     while preserving promotion status as a boolean `is_on_promo` flag.
  2. Normalizes Vietnamese strings from NFD to Unicode NFC.
  3. Strips leading/trailing spaces and collapses repeated whitespace.
  4. Handles optional/missing keys and nested dicts consistently with explicit None.
  5. Safely retains stores with empty menus (0 catalogs / 0 dishes).
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass
class TransformStats:
    total_records: int = 0
    bad_records_skipped: int = 0
    stores_emitted: int = 0
    empty_menu_stores: int = 0
    raw_dish_entries: int = 0
    dishes_emitted: int = 0
    promo_duplicates_removed: int = 0
    nfc_strings_fixed: int = 0
    whitespace_strings_fixed: int = 0


def clean_text(
    value: Any,
    stats: TransformStats | None = None,
    *,
    collapse_whitespace: bool = True,
) -> str | None:
    """Normalize text to Unicode NFC and clean stray whitespace."""
    if value is None:
        return None
    text = str(value)
    nfc = unicodedata.normalize("NFC", text)
    if stats is not None and nfc != text:
        stats.nfc_strings_fixed += 1

    if collapse_whitespace:
        cleaned = " ".join(nfc.strip().split())
    else:
        cleaned = nfc.strip()

    if stats is not None and cleaned != nfc:
        stats.whitespace_strings_fixed += 1

    return cleaned


def to_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def to_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def to_bool(value: Any) -> bool | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        low = value.strip().lower()
        if low in ("true", "1", "yes"):
            return True
        if low in ("false", "0", "no"):
            return False
    return bool(value)


def normalize_timestamp(value: str | None) -> str:
    """Return an ISO-8601 UTC timestamp string acceptable to BigQuery TIMESTAMP."""
    if not value:
        return datetime.now(timezone.utc).isoformat()
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def extract_price_int(raw_price: Any) -> int | None:
    if isinstance(raw_price, dict):
        return to_int(raw_price.get("value"))
    return to_int(raw_price)


def transform_records(
    records: list[dict[str, Any]],
    snapshot_date: str,
    city_slug: str,
    source_s3_uri: str,
    stats: TransformStats | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], TransformStats]:
    """Transform raw `all_dishes_raw.json` records into clean BigQuery rows.

    Returns:
        (store_rows, dish_rows, stats)
    """
    if stats is None:
        stats = TransformStats()

    store_rows: list[dict[str, Any]] = []
    dish_rows: list[dict[str, Any]] = []

    for rec in records:
        stats.total_records += 1
        if not isinstance(rec, dict):
            stats.bad_records_skipped += 1
            continue

        status = rec.get("status")
        response = rec.get("response")
        if status != 200 or not isinstance(response, dict) or response.get("code") != 0:
            stats.bad_records_skipped += 1
            continue

        restaurant_id = to_int(rec.get("restaurant_id"))
        if restaurant_id is None:
            stats.bad_records_skipped += 1
            continue

        fetched_at = normalize_timestamp(rec.get("fetched_at"))
        store_meta = rec.get("store") if isinstance(rec.get("store"), dict) else {}

        brand_id = to_int(store_meta.get("brand_id"))
        brand_name = clean_text(store_meta.get("brand_name"), stats)
        restaurant_name = clean_text(store_meta.get("restaurant_name"), stats)
        address = clean_text(store_meta.get("address"), stats)

        catalogs = ((response.get("data") or {}).get("catalogs")) or []
        if not isinstance(catalogs, list):
            catalogs = []

        # Pass 1: identify virtual promo catalogs (id < 0 or is_group_discount=True)
        promo_dish_ids: set[int] = set()
        regular_catalogs: list[dict[str, Any]] = []
        virtual_catalogs: list[dict[str, Any]] = []

        for cat in catalogs:
            if not isinstance(cat, dict):
                continue
            cid = to_int(cat.get("id"))
            is_virtual = (cid is not None and cid < 0) or bool(cat.get("is_group_discount"))
            if is_virtual:
                virtual_catalogs.append(cat)
                for dish in cat.get("dishes") or []:
                    if isinstance(dish, dict):
                        did = to_int(dish.get("id"))
                        if did is not None:
                            promo_dish_ids.add(did)
            else:
                regular_catalogs.append(cat)

        # Pass 2: emit deduplicated dishes from regular catalogs first,
        # then fall back to virtual catalogs only if a dish never appeared in a regular catalog.
        seen_dish_ids: set[int] = set()
        store_dish_count = 0

        for is_virtual_pass, cat_list in ((False, regular_catalogs), (True, virtual_catalogs)):
            for cat in cat_list:
                cat_id = to_int(cat.get("id"))
                cat_name = clean_text(cat.get("name"), stats)
                for dish in cat.get("dishes") or []:
                    if not isinstance(dish, dict):
                        continue
                    stats.raw_dish_entries += 1
                    dish_id = to_int(dish.get("id"))
                    if dish_id is None:
                        continue
                    if dish_id in seen_dish_ids:
                        if is_virtual_pass:
                            stats.promo_duplicates_removed += 1
                        continue
                    seen_dish_ids.add(dish_id)

                    price = extract_price_int(dish.get("price"))
                    discount_price = extract_price_int(dish.get("discount_price"))
                    if discount_price is not None and discount_price <= 0:
                        discount_price = None

                    effective_price = discount_price if discount_price is not None else price
                    is_on_promo = (dish_id in promo_dish_ids) or (
                        discount_price is not None
                        and price is not None
                        and discount_price < price
                    )

                    sale_time_info = dish.get("sale_time_info")
                    is_in_sale_time = (
                        to_bool(sale_time_info.get("is_in_sale_time"))
                        if isinstance(sale_time_info, dict)
                        else None
                    )
                    category_info = dish.get("category_info")
                    category_name_vi = (
                        clean_text(category_info.get("name_vi"), stats)
                        if isinstance(category_info, dict)
                        else None
                    )

                    effective_catalog_id = (
                        to_int(dish.get("catalog_id")) if is_virtual_pass else cat_id
                    )
                    dish_rows.append(
                        {
                            "snapshot_date": snapshot_date,
                            "city_slug": city_slug,
                            "brand_id": brand_id,
                            "brand_name": brand_name,
                            "restaurant_id": restaurant_id,
                            "restaurant_name": restaurant_name,
                            "catalog_id": effective_catalog_id,
                            "catalog_name": cat_name,
                            "dish_id": dish_id,
                            "dish_name": clean_text(dish.get("name"), stats),
                            "description": clean_text(dish.get("description"), stats),
                            "price": price,
                            "discount_price": discount_price,
                            "effective_price": effective_price,
                            "list_price": to_int(dish.get("list_price")),
                            "is_on_promo": is_on_promo,
                            "discount_remaining_quantity": to_int(
                                dish.get("discount_remaining_quantity")
                            ),
                            "listing_status": to_bool(dish.get("listing_status")),
                            "is_hidden": to_bool(dish.get("is_hidden")),
                            "is_in_sale_time": is_in_sale_time,
                            "total_order": to_int(dish.get("total_order")),
                            "sales_volume_mask": clean_text(
                                dish.get("sales_volume_mask"), stats
                            ),
                            "total_like": to_int(dish.get("total_like")),
                            "rating_good": to_int(dish.get("rating_good")),
                            "category_name_vi": category_name_vi,
                            "mms_image": clean_text(dish.get("mms_image"), stats),
                            "fetched_at": fetched_at,
                            "source_s3_uri": source_s3_uri,
                        }
                    )
                    store_dish_count += 1
                    stats.dishes_emitted += 1

        if store_dish_count == 0:
            stats.empty_menu_stores += 1

        store_rows.append(
            {
                "snapshot_date": snapshot_date,
                "city_slug": city_slug,
                "brand_id": brand_id,
                "brand_name": brand_name,
                "restaurant_id": restaurant_id,
                "delivery_id": to_int(store_meta.get("delivery_id")),
                "restaurant_name": restaurant_name,
                "address": address,
                "url": clean_text(store_meta.get("url"), stats),
                "rating_avg": to_float(store_meta.get("rating_avg")),
                "rating_total_review": to_int(store_meta.get("rating_total_review")),
                "rating_display_total": clean_text(
                    store_meta.get("rating_display_total"), stats
                ),
                "store_total_order": to_int(store_meta.get("store_total_order")),
                "is_open": to_bool(store_meta.get("is_open")),
                "is_quality_merchant": to_bool(store_meta.get("is_quality_merchant")),
                "city_id": to_int(store_meta.get("city_id")),
                "district_id": to_int(store_meta.get("district_id")),
                "lat": to_float(store_meta.get("lat")),
                "lng": to_float(store_meta.get("lng")),
                "menu_catalog_count": len(regular_catalogs),
                "menu_dish_count": store_dish_count,
                "fetched_at": fetched_at,
                "source_s3_uri": source_s3_uri,
            }
        )
        stats.stores_emitted += 1

    return store_rows, dish_rows, stats
