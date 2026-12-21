-- BigQuery DDL for ShopeeFood Hybrid Pipeline (AWS S3 Bronze -> BigQuery Silver/Gold)
-- Replace `your-gcp-project-id` and `shopeefood` if deploying manually.
-- Note: pipeline/load_bigquery.py also creates these tables and view automatically.

CREATE SCHEMA IF NOT EXISTS `your-gcp-project-id.shopeefood`
OPTIONS (
  location = 'asia-southeast1',
  description = 'ShopeeFood daily store and dish snapshots'
);

CREATE TABLE IF NOT EXISTS `your-gcp-project-id.shopeefood.stores_snapshot` (
  snapshot_date DATE NOT NULL OPTIONS (description = 'Vietnam local snapshot date (YYYY-MM-DD)'),
  city_slug STRING OPTIONS (description = 'ShopeeFood city URL slug, e.g. ha-noi'),
  brand_id INT64 OPTIONS (description = 'ShopeeFood official brand ID'),
  brand_name STRING OPTIONS (description = 'Normalized brand name (NFC)'),
  restaurant_id INT64 NOT NULL OPTIONS (description = 'ShopeeFood restaurant ID'),
  delivery_id INT64 OPTIONS (description = 'ShopeeFood delivery ID'),
  restaurant_name STRING OPTIONS (description = 'Normalized branch name (NFC)'),
  address STRING OPTIONS (description = 'Normalized branch address (NFC)'),
  url STRING OPTIONS (description = 'Public ShopeeFood store URL'),
  rating_avg FLOAT64 OPTIONS (description = 'Average store rating'),
  rating_total_review INT64 OPTIONS (description = 'Total numeric reviews'),
  rating_display_total STRING OPTIONS (description = 'Display review count string, e.g. 999+'),
  store_total_order INT64 OPTIONS (description = 'Store-level total_order reported by get_infos'),
  is_open BOOL OPTIONS (description = 'Whether store was open at crawl time'),
  is_quality_merchant BOOL OPTIONS (description = 'Quality merchant flag'),
  city_id INT64,
  district_id INT64,
  lat FLOAT64,
  lng FLOAT64,
  menu_catalog_count INT64 OPTIONS (description = 'Number of non-virtual menu catalogs'),
  menu_dish_count INT64 OPTIONS (description = 'Number of unique dishes in store snapshot'),
  fetched_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC crawl timestamp'),
  source_s3_uri STRING OPTIONS (description = 'Originating Bronze S3 URI')
)
PARTITION BY snapshot_date
CLUSTER BY brand_id, restaurant_id;

CREATE TABLE IF NOT EXISTS `your-gcp-project-id.shopeefood.dishes_snapshot` (
  snapshot_date DATE NOT NULL OPTIONS (description = 'Vietnam local snapshot date (YYYY-MM-DD)'),
  city_slug STRING OPTIONS (description = 'ShopeeFood city URL slug, e.g. ha-noi'),
  brand_id INT64,
  brand_name STRING,
  restaurant_id INT64 NOT NULL,
  restaurant_name STRING,
  catalog_id INT64,
  catalog_name STRING,
  dish_id INT64 NOT NULL,
  dish_name STRING,
  description STRING,
  price INT64 OPTIONS (description = 'Listed base price in VND'),
  discount_price INT64 OPTIONS (description = 'Discounted price in VND if active, else NULL'),
  effective_price INT64 OPTIONS (description = 'COALESCE(discount_price, price) in VND'),
  list_price INT64,
  is_on_promo BOOL OPTIONS (description = 'True if present in virtual promo catalog (-1) or has discount_price'),
  discount_remaining_quantity INT64,
  listing_status BOOL,
  is_hidden BOOL,
  is_in_sale_time BOOL,
  total_order INT64 OPTIONS (description = 'Cumulative total_order reported by ShopeeFood'),
  sales_volume_mask STRING,
  total_like INT64,
  rating_good INT64,
  category_name_vi STRING,
  mms_image STRING,
  fetched_at TIMESTAMP NOT NULL,
  source_s3_uri STRING
)
PARTITION BY snapshot_date
CLUSTER BY brand_id, restaurant_id, dish_id;

CREATE OR REPLACE VIEW `your-gcp-project-id.shopeefood.v_dishes_daily_sales` AS
WITH ordered AS (
  SELECT
    snapshot_date,
    city_slug,
    brand_id,
    brand_name,
    restaurant_id,
    restaurant_name,
    catalog_id,
    catalog_name,
    dish_id,
    dish_name,
    price,
    discount_price,
    effective_price,
    is_on_promo,
    listing_status,
    is_hidden,
    total_order,
    total_like,
    rating_good,
    LAG(snapshot_date) OVER (
      PARTITION BY restaurant_id, dish_id
      ORDER BY snapshot_date
    ) AS prev_snapshot_date,
    LAG(total_order) OVER (
      PARTITION BY restaurant_id, dish_id
      ORDER BY snapshot_date
    ) AS prev_total_order,
    LAG(effective_price) OVER (
      PARTITION BY restaurant_id, dish_id
      ORDER BY snapshot_date
    ) AS prev_effective_price
  FROM `your-gcp-project-id.shopeefood.dishes_snapshot`
)
SELECT
  *,
  DATE_DIFF(snapshot_date, prev_snapshot_date, DAY) AS days_since_prev,
  CASE
    WHEN prev_total_order IS NULL THEN NULL
    WHEN total_order >= prev_total_order THEN total_order - prev_total_order
    ELSE 0
  END AS delta_orders,
  CASE
    WHEN prev_total_order IS NULL THEN NULL
    WHEN total_order >= prev_total_order THEN (total_order - prev_total_order) * effective_price
    ELSE 0
  END AS estimated_delta_revenue,
  CASE
    WHEN prev_effective_price IS NULL THEN NULL
    ELSE effective_price - prev_effective_price
  END AS price_delta
FROM ordered;
