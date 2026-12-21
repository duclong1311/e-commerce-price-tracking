# ShopeeFood Hybrid Data Pipeline (Playwright -> AWS S3 Bronze -> BigQuery Silver/Gold)

Thu thập dữ liệu menu & cửa hàng ShopeeFood định kỳ theo ngày bằng Playwright (chạy từ IP Việt Nam / máy cá nhân / VPS VN), lưu trữ nguyên bản nén gzip lên **AWS S3 (tầng Bronze)** và làm sạch, nạp theo partition ngày vào **Google BigQuery (tầng Silver/Gold)** để phân tích chuỗi thời gian và scale dài hạn mà không cần migrate DB.

## Kiến trúc tổng thể

```text
Cronjob hàng ngày (VPS VN / Máy local)
   │
   ├─ [1. Extract] crawl_dishes.py (Playwright)
   │      Gọi search_global -> get_infos -> /api/v6/buyer/store/dishes
   │
   ├─ [2. Bronze]  pipeline/s3_bronze.py (boto3 -> AWS S3)
   │      s3://<S3_BUCKET>/<S3_PREFIX>/dt=YYYY-MM-DD/city=ha-noi/brand=phe-la/
   │        ├── all_dishes_raw.json.gz
   │        ├── stores.json.gz
   │        └── stores_raw_search.json.gz
   │
   └─ [3. Silver/Gold] pipeline/transform.py + pipeline/load_bigquery.py (BigQuery Batch Load)
          ├── stores_snapshot      (PARTITION BY snapshot_date, CLUSTER BY brand_id, restaurant_id)
          ├── dishes_snapshot      (PARTITION BY snapshot_date, CLUSTER BY brand_id, restaurant_id, dish_id)
          └── v_dishes_daily_sales (View tính delta_orders, doanh thu ước tính, biến động giá theo ngày)
```

### Các xử lý làm sạch tự động trong `pipeline/transform.py`
1. Loại bỏ dòng trùng từ catalog khuyến mãi ảo (`catalog_id = -1`, `"Món Đang Giảm"`), giữ lại trạng thái thành cờ `is_on_promo`.
2. Chuẩn hóa tiếng Việt Unicode **NFD -> NFC** (sửa lỗi 400+ tên món ở Phê La không khớp khi `GROUP BY` / `WHERE`).
3. Cắt khoảng trắng thừa đầu/cuối và gộp khoảng trắng lặp.
4. Ép kiểu đồng nhất, điền `NULL` cho các trường tùy chọn (`discount_price`, `discount_remaining_quantity`, ...), tính `effective_price`.
5. Xử lý an toàn quán có menu rỗng (`0 catalogs`, ví dụ chi nhánh mới mở/tạm ẩn món) mà vẫn lưu đủ bản ghi trong `stores_snapshot`.
6. Nạp BigQuery theo cơ chế **atomic partition overwrite (`table$YYYYMMDD` với `WRITE_TRUNCATE`)**: chạy lại job trong cùng ngày hoàn toàn **idempotent** (không trùng dòng) và **miễn phí 100%** trên BigQuery Free Tier / Sandbox.

---

## Cấu trúc thư mục

- `crawl_dishes.py`: Crawler Playwright (hỗ trợ `--keyword`, `--search-url`, `--ids`, `--ids-file`).
- `targets.json`: Danh sách thương hiệu/thành phố chạy định kỳ (`Bông Biêng`, `Phê La`, `Katinat`...).
- `pipeline/config.py`: Đọc cấu hình từ `.env`.
- `pipeline/s3_bronze.py`: Nén gzip và upload / backfill / list / download từ AWS S3.
- `pipeline/transform.py`: Hàm làm sạch thuần Python (có thể test offline).
- `pipeline/load_bigquery.py`: Tự tạo dataset/bảng/view và nạp partition ngày vào BigQuery (hỗ trợ `--dry-run`).
- `pipeline/run_daily.py`: Orchestrator chạy trọn gói 3 bước Crawl -> S3 -> BigQuery.
- `run_daily_pipeline.sh`: Wrapper cho `cron` (có `flock` chống chạy chồng và ghi log theo ngày vào `logs/`).
- `sql/bigquery_init.sql`: File DDL tham khảo đầy đủ cho BigQuery.
- `.env.example`: Mẫu biến môi trường (copy thành `.env` để điền thông số thật; `.env` và `secrets/` đã được đưa vào `.gitignore`).

---

## Hướng dẫn cấu hình Cloud lần đầu (AWS S3 + Google BigQuery)

### Bước 1: Tạo Bucket trên AWS S3
1. Vào **AWS Console -> S3 -> Create bucket**:
   - Đặt tên bucket (vd. `shopeefood-bronze-<ten-cua-ban>`), region `ap-southeast-1` (Singapore).
   - Giữ nguyên mặc định **Block all public access**.
2. Đảm bảo AWS CLI / IAM User (hoặc profile trong `~/.aws/credentials`) có quyền tối thiểu trên bucket đó:
   - `s3:PutObject`, `s3:GetObject`, `s3:ListBucket`.
3. (Khuyên dùng) Thêm **S3 Lifecycle Rule** chuyển các file cũ hơn 90 ngày sang `Glacier Instant Retrieval` để tối ưu chi phí dài hạn.

### Bước 2: Tạo Project & Service Account trên Google BigQuery
1. Vào **Google Cloud Console** -> tạo (hoặc chọn) Project -> bật **BigQuery API** (dùng được ngay với BigQuery Sandbox miễn phí 10 GB storage + 1 TB query/tháng, hoặc gắn billing để không bị giới hạn hết hạn 60 ngày của Sandbox).
2. Vào **IAM & Admin -> Service Accounts -> Create Service Account** (vd. `shopeefood-etl`):
   - Gán 2 quyền: **BigQuery Data Editor** và **BigQuery Job User**.
   - Tạo JSON Key -> tải về và lưu tại `secrets/gcp-service-account.json`.

### Bước 3: Tạo file `.env`
```bash
cd /home/longtd/Desktop/Data/crawling-data
cp .env.example .env
```
Mở `.env` và điền `S3_BUCKET`, `AWS_PROFILE` (nếu không dùng profile default), `GCP_PROJECT_ID`, và đường dẫn `GOOGLE_APPLICATION_CREDENTIALS`.

---

## Cách chạy

### 1. Kiểm thử toàn bộ bước Transform + kiểm tra Schema BigQuery (chạy offline, chưa cần credentials)
```bash
cd /home/longtd/Desktop/Data/crawling-data
.venv/bin/python -m pipeline.load_bigquery \
  --local-datasets-root output/datasets \
  --date 2026-12-18 \
  --dry-run
```

### 2. Backfill 3 bộ dữ liệu ngày `2026-12-18` (Bông Biêng, Phê La, Katinat) lên AWS S3 -> BigQuery
```bash
# Đẩy toàn bộ 3 dataset sẵn có lên S3 Bronze (tự đọc dt=2026-12-18 từ fetched_at)
.venv/bin/python -m pipeline.s3_bronze backfill \
  --datasets-root output/datasets \
  --city ha-noi \
  --date 2026-12-18

# Đọc từ S3 Bronze, làm sạch và nạp vào BigQuery partition 2026-12-18
.venv/bin/python -m pipeline.load_bigquery --date 2026-12-18
```

### 3. Chạy trọn gói hằng ngày (Crawl -> S3 Bronze -> BigQuery)
```bash
.venv/bin/python -m pipeline.run_daily
```

### 4. Đặt lịch Cronjob chạy cố định mỗi ngày (ví dụ 23:00 giờ VN)
Chạy `crontab -e` và thêm dòng sau:
```cron
CRON_TZ=Asia/Ho_Chi_Minh
0 23 * * * /home/longtd/Desktop/Data/crawling-data/run_daily_pipeline.sh
```
Log từng ngày lưu tại `logs/pipeline_YYYY-MM-DD.log`.

### 5. Chạy lẻ crawler khi cần tìm thêm thương hiệu mới
```bash
.venv/bin/python crawl_dishes.py --keyword "Phúc Long" --city ha-noi
.venv/bin/python crawl_dishes.py --search-url "https://shopeefood.vn/ha-noi/danh-sach-dia-diem-giao-tan-noi?q=Katinat"
```

---

## Truy vấn mẫu trên BigQuery sau khi nạp >= 2 ngày

```sql
-- Top 10 món tăng trưởng đơn mạnh nhất trong ngày gần nhất
SELECT
  snapshot_date,
  brand_name,
  dish_name,
  COUNT(DISTINCT restaurant_id) AS store_count,
  SUM(delta_orders) AS daily_orders,
  SUM(estimated_delta_revenue) AS est_daily_revenue_vnd
FROM `your-gcp-project-id.shopeefood.v_dishes_daily_sales`
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM `your-gcp-project-id.shopeefood.dishes_snapshot`)
  AND days_since_prev = 1
GROUP BY 1, 2, 3
ORDER BY daily_orders DESC
LIMIT 10;
```
