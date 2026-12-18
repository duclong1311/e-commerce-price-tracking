# ShopeeFood Store Dishes Crawler (Playwright)

Crawl raw JSON responses từ API:
`https://gappapi.deliverynow.vn/api/v6/buyer/store/dishes?restaurant_id=<id>&delivery_type=1&shipping_type=1&enable_uni_mart_ab=0`

Hỗ trợ tự động tìm `restaurant_id` + metadata chi nhánh qua `search_global` và `get_infos` theo `--keyword` hoặc `--search-url`, cũng như chạy theo danh sách ID có sẵn (`--ids` / `--ids-file`).

## Cơ chế hoạt động

1. Mở 1 trang ShopeeFood (trang tìm kiếm hoặc trang quán seed) bằng Playwright để web app khởi tạo session và hook ký request (`x-sap-ri`, `x-sap-sec`, `x-foody-*`).
2. Nếu dùng `--keyword` hoặc `--search-url`:
   - Gọi `POST /api/delivery/search_global` (`full_restaurant_ids: true`) để lấy toàn bộ `restaurant_id` khớp tìm kiếm trong thành phố.
   - Gọi `POST /api/delivery/get_infos` để lấy chi tiết từng quán (`brand_id`, `brand.name`, `name`, `address`, `rating`, `url`, tọa độ...).
   - Lọc sạch kết quả nhiễu bằng `--filter-mode` (mặc định `brand`: khớp `brand_id` chính thức theo từ khóa; fallback sang khớp ranh giới từ theo tên nếu quán độc lập không có `brand_id`).
3. Gọi `GET /api/v6/buyer/store/dishes` cho từng `restaurant_id` từ bên trong ngữ cảnh trang (có delay lịch sự và tự retry khi gặp HTTP 503/429 tạm thời).
4. Xuất kết quả theo từng dataset riêng biệt (không ghi đè lẫn nhau).

## Cấu trúc dữ liệu đầu ra

- Khi chạy chế độ `--keyword` / `--search-url` (không truyền `--output-dir`), dữ liệu mặc định lưu vào `output/datasets/<keyword-slug>/`:
  - `stores.csv` & `stores.json`: Danh sách chi nhánh đã lọc (kèm tên, địa chỉ, `brand_id`, rating, URL, tọa độ).
  - `stores_raw_search.json`: Toàn bộ kết quả tìm kiếm trước khi lọc (để đối chiếu/audit).
  - `restaurant_ids.json`: Danh sách `restaurant_id` đã crawl.
  - `raw/dishes_<restaurant_id>.json`: Raw JSON response nguyên bản từng quán.
  - `all_dishes_raw.json`: Gộp toàn bộ raw JSON + metadata quán.
  - `dishes_flat.csv`: Bảng CSV phẳng danh sách món ăn (kèm sẵn `brand_name`, `restaurant_name`, `restaurant_address`).
- Ba dataset hiện có đều cùng chuẩn cấu trúc dưới `output/datasets/`: `bong-bieng/`, `phe-la/`, `katinat/`.

## Cách chạy

```bash
cd /home/longtd/Desktop/Data/crawling-data

# 1. Tự tìm và crawl theo từ khóa (mặc định city=ha-noi, lưu vào output/datasets/<slug>)
.venv/bin/python crawl_dishes.py --keyword "Phê La"
.venv/bin/python crawl_dishes.py --keyword "Katinat" --city ho-chi-minh

# 2. Tự tìm và crawl trực tiếp từ link tìm kiếm ShopeeFood
.venv/bin/python crawl_dishes.py --search-url "https://shopeefood.vn/ha-noi/danh-sach-dia-diem-giao-tan-noi?q=Katinat"

# 3. Lưu vào thư mục dataset tùy chỉnh
.venv/bin/python crawl_dishes.py --keyword "Phê La" --output-dir output/datasets/phe-la-hanoi

# 4. Tuỳ chọn lọc tìm kiếm: brand (mặc định) | name | all
.venv/bin/python crawl_dishes.py --keyword "Phê La" --filter-mode name
.venv/bin/python crawl_dishes.py --keyword "Phê La" --brand-id 13785

# 5. Chạy theo danh sách ID có sẵn
.venv/bin/python crawl_dishes.py --ids 1266893,1263631
.venv/bin/python crawl_dishes.py --ids-file restaurant_ids.json

# 6. Chạy mở cửa sổ trình duyệt để quan sát/debug
.venv/bin/python crawl_dishes.py --keyword "Katinat" --headed
```

Nếu tạo lại môi trường từ đầu trên máy khác:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/playwright install chromium
```
