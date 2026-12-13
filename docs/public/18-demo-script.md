# Kịch bản demo

Phần trình diễn trực tiếp dài khoảng 7 phút, đặt trong bài thuyết trình 15–20 phút. Kịch bản chạy trên hệ thống đã có dữ liệu toàn kỳ (2025-06-01 đến 2025-09-30). Không chạy lại toàn bộ luồng xử lý trong buổi trình bày: một lượt `make demo` với 14 ngày dữ liệu mất khoảng 35 phút.

Mọi lệnh chạy trong terminal, tại thư mục gốc của repository.

## 1. Chuẩn bị (khoảng 5 phút, làm trước buổi trình bày)

**Máy chiếu.** Buổi trình bày trình chiếu qua cổng HDMI hoặc VGA. Kiểm tra trước, không để đến giờ trình bày mới cắm máy:

- xác định máy tính có cổng nào; chuẩn bị đầu chuyển (HDMI–VGA, hoặc USB-C sang HDMI/VGA) và cáp;
- cắm thử với máy chiếu, chọn chế độ nhân đôi màn hình để terminal và trình duyệt hiện giống nhau ở hai nơi;
- ở độ phân giải của máy chiếu, chỉnh cỡ chữ terminal và mức phóng to trình duyệt cho đến khi đọc được từ cuối phòng;
- mở sẵn tệp slide PDF (khổ 16:9; máy chiếu 4:3 hiển thị có viền trên và dưới) và giữ một bản sao trên USB.

Điều kiện máy: cắm sạc, tắt chế độ ngủ, đóng các ứng dụng tốn RAM (cluster dùng tới 12 GB).

```bash
bash scripts/cluster-up.sh       # 4 node Ready, khoảng 25 s
make serve                       # Trino, Superset, dashboard và kiểm tra, khoảng 4,5 phút
make history                     # Spark History Server, khoảng 25 s
```

Định nghĩa hai hàm rút gọn trong cửa sổ terminal dùng để trình diễn:

```bash
export PATH=$HOME/.local/bin:$PATH
# chạy một câu SQL trên Trino
tq() { kubectl -n serving exec deploy/trino-coordinator -- trino --output-format=ALIGNED --execute "$1" 2>&1 | grep -vi warning; }
# lấy một truy vấn theo mã từ danh mục truy vấn
sql() { awk -v id="$1" '$0 ~ "^-- name: " id " \\|" {f=1;next} f && /^-- name:/ {exit} f && !/^--/' trino/queries.sql | sed 's/;[[:space:]]*$//'; }
```

Mở sẵn trong trình duyệt:

- `http://localhost:8088/superset/dashboard/ecosystem-overview/` (đăng nhập `admin`, mật khẩu trong `data/secrets/superset.env`);
- `http://localhost:8088/superset/dashboard/repository-community/`;
- `http://localhost:18080` (Spark History Server).

Tăng cỡ chữ terminal. Không mở tệp trong `data/secrets/` khi đang chiếu màn hình.

## 2. Trình diễn

### 2.1. Hạ tầng (0:00–0:45)

```bash
kubectl get nodes -L role
kubectl get pods -A
```

Nội dung nói:

- Cluster Kubernetes (k3d) trên một máy: một node lưu trữ và ba node tính toán.
- Lưu trữ đối tượng SeaweedFS (giao thức S3), PostgreSQL làm catalog Iceberg, Spark cho xử lý theo lô, Trino và Superset cho truy vấn và hiển thị.
- Chế độ xử lý và chế độ phục vụ dùng chung bộ nhớ nên không chạy đồng thời.

### 2.2. Thu thập và lưu trữ raw (0:45–2:00)

```bash
kubectl -n storage exec statefulset/postgres -- psql -U postgres -d ops -c \
  "select status, count(*), round(sum(bytes)/1e9,2) as gb, sum(events) from ingest_manifest group by 1"

( set -a; . data/secrets/s3-admin.env
  curl -s --aws-sigv4 "aws:amz:us-east-1:s3" --user "$ACCESS_KEY:$SECRET_KEY" \
    "http://localhost:8333/gh-raw?object-lock="; echo
  curl -s --aws-sigv4 "aws:amz:us-east-1:s3" --user "$ACCESS_KEY:$SECRET_KEY" \
    "http://localhost:8333/gh-raw/year%3D2025/month%3D07/day%3D01/2025-07-01-0.json.gz?retention="; echo )

make ingest START=2025-07-01 END=2025-07-14     # chạy lại: khoảng 20 s
```

Kết quả cần chỉ ra:

- 732 tệp `stored`, 58,66 GB nén;
- bucket raw bật Object Lock, chế độ GOVERNANCE, giữ 180 ngày;
- chạy lại thu thập: `84 hours, 0 new`, không tải thêm tệp nào.

Nội dung nói: mỗi tệp được ghi vào manifest cùng SHA-256 và số sự kiện; worker nhận việc bằng khoá hàng nên chạy lại hoặc worker chết không sinh bản trùng.

### 2.3. Lakehouse (2:00–3:00)

```bash
tq "SHOW TABLES FROM lake.silver"
tq "SHOW TABLES FROM lake.gold"
tq "SELECT count(*) AS partitions, sum(record_count) AS records, sum(file_count) AS files FROM lake.silver.\"events\$partitions\""
tq "SELECT committed_at, operation, summary['total-records'] AS records FROM lake.silver.\"events\$snapshots\" ORDER BY committed_at DESC LIMIT 5"
```

Kết quả cần chỉ ra: 122 phân vùng theo ngày, 112.335.655 sự kiện, 122 tệp; lịch sử snapshot của Iceberg.

Nội dung nói: tầng silver gồm bảng sự kiện chung và các bảng theo nhóm loại sự kiện; tầng gold là các bảng tổng hợp mà dashboard đọc.

### 2.4. Truy vấn và kế hoạch thực thi (3:00–5:00)

```bash
tq "$(sql Q2)"          # silver, khoảng 20 s
tq "$(sql Q2-gold)"     # gold, khoảng 4 s
tq "EXPLAIN ANALYZE $(sql Q2)" | less     # khoảng 15 s
```

Truy vấn Q2 lấy 100 repository có nhiều người đóng góp (không phải bot) nhất trong tháng 8. Bản gold cho cùng số người đóng góp với thời gian ngắn hơn khoảng 5 lần.

Các điểm cần chỉ ra trong kế hoạch thực thi, đọc từ dưới lên:

| Vị trí | Quan sát | Ý nghĩa |
|---|---|---|
| Fragment 4, quét bảng | 31 split, đọc 24,54 triệu dòng, 365 MB | Iceberg bỏ qua các phân vùng ngoài tháng 8 |
| Fragment 4, lọc | loại 34,5 % số dòng | Lọc bot và loại sự kiện không tính là đóng góp |
| Fragment 3 | nhận 12,05 triệu dòng, 774 MB | Trao đổi dữ liệu theo khoá để đếm người đóng góp phân biệt |
| Fragment 2 và 1 | còn 6,16 triệu dòng, sau đó 100 dòng | Gộp theo repository, lấy 100 kết quả đầu |

### 2.5. Dashboard (5:00–7:00)

Trang **GitHub Ecosystem Overview**:

1. Bốn số tổng ở đầu trang.
2. Sự kiện theo ngày, tách người và tài khoản tự động.
3. Biểu đồ nhiệt theo thứ và giờ.
4. Hệ số Gini theo tuần: hoạt động tập trung ở một phần nhỏ tài khoản và repository.
5. Đổi bộ lọc **Period** về một tuần để thấy biểu đồ theo ngày cập nhật.

Trang **Repositories and Community**:

1. Danh sách repository tăng trưởng bất thường theo tuần.
2. Đổi bộ lọc **Repository** để xem sao, người đóng góp, pull request và issue theo tuần.
3. Bảng xếp hạng chỉ số phát triển cộng đồng.

Nội dung nói: dữ liệu lấy mẫu 6 giờ mỗi ngày, nên các con số là số quan sát trong giờ được lấy mẫu.

## 3. Phần dự phòng cho câu hỏi

| Câu hỏi về | Trình bày |
|---|---|
| Spark chạy phân tán thế nào | History Server: mở một ứng dụng `exp-wagg`, xem DAG, stage, lượng shuffle |
| Chịu lỗi | Xoá executor hoặc dừng một node giữa job: Spark chạy lại task đã mất, kết quả trùng khớp lượt không lỗi. Xoá một worker Trino: truy vấn đang chạy thất bại, gửi lại cho cùng kết quả. Bản ghi từng lượt trong `experiments/w11/` |
| Tái lập | `make demo` dựng cluster, tải 84 tệp, xử lý silver và gold, kiểm tra và dựng dashboard; dừng ở bước lỗi đầu tiên |
| Chạy toàn bộ truy vấn | `kubectl -n serving exec -i deploy/trino-coordinator -- trino < trino/queries.sql` (đo với 2 worker: dừng Superset và chạy `TRINO_WORKERS=2 bash scripts/trino-up.sh` trước) |

## 4. Xử lý sự cố

| Hiện tượng | Cách xử lý |
|---|---|
| `kubectl logs` hoặc `exec` báo `x509: certificate is valid for …, not …` ngay sau khi khởi động | Docker cấp lại địa chỉ cho các node. Chờ tối đa 5 phút để Kubernetes cập nhật địa chỉ rồi chạy lại |
| `cluster-up.sh` báo `stopped returning log lines` | Tệp log của container server bị hỏng sau lần tắt đột ngột. Chạy `k3d cluster stop bdsp`, rồi `sudo truncate -s 0 "$(docker inspect k3d-bdsp-server-0 --format '{{.LogPath}}')"`, rồi `bash scripts/cluster-up.sh` |
| Trino không trả lời ngay sau khi khởi động | Chờ `select count(*) from system.runtime.nodes where state='active'` trả về đủ số node |
| Superset chưa mở được | Chờ pod `superset` ở trạng thái `Running` (khởi động lần đầu trong phiên khoảng 2–3 phút) |
| Thiếu bộ nhớ, pod khởi động lại | Đóng bớt ứng dụng trên máy; không chạy job Spark khi Trino và Superset đang bật |
| Dịch vụ không chạy được trong buổi | Dùng ảnh chụp hai dashboard và kết quả truy vấn đã lưu |

## 5. Kết thúc

```bash
make serving-down
make stop          # dừng cluster, giữ toàn bộ dữ liệu
```

Luôn dừng cluster bằng `make stop` trước khi tắt máy.
