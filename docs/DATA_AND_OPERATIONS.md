# Dữ liệu, Kubernetes, benchmark và vận hành thủ công

Đối chiếu thực tế ngày 06/12/2026. Không chỉnh sửa báo cáo LaTeX/PDF trong đợt này. Số liệu lấy từ [inventory](data_inventory.json) và [benchmark executor](benchmarks/executor_benchmark_20261206.json).

## 1. Có bao nhiêu pod và partition?

Cluster `k3d-big-data-capstone` có **3 node**: một server/control-plane và hai agent. Cả ba chạy trên cùng máy Windows/WSL, không phải ba máy vật lý.

| Chế độ | Pod Spark đồng thời | Tổng pod dự án Running, cộng Nessie |
|---|---:|---:|
| Đang rảnh | 0 | 1 |
| Transform `mode=local` | 1 pod chứa driver và task | 2 |
| Transform distributed, 1 executor | 1 driver + 1 executor | 3 |
| Transform distributed, 2 executors | 1 driver + 2 executors | 4 |
| DAG đầy đủ, cluster deploy mode | 1 submitter + 1 driver + 1 executor | 4 |

Các pod hệ thống ở `kube-system` không nằm trong tổng pod ứng dụng trên. Pod `Completed/Succeeded` hoặc `Failed` được giữ lại làm lịch sử không còn chạy JVM/OCR. Vì vậy số dòng `kubectl get pods` khác số pod đang sử dụng CPU/RAM. Sau các lượt chạy, Spark đã kết thúc; dịch vụ Nessie, Airflow và MinIO tiếp tục chạy.

**Partition Spark không phải pod.** Hiện hai DAG Spark đều đặt `spark.sql.shuffle.partitions=4`, `spark.default.parallelism=2`. Chế độ local dùng `local[1]`. Chế độ benchmark có một hoặc hai executor, mỗi executor một core, tương ứng một hoặc hai task slot.

Trong benchmark, frame chọn fact và frame feature đều có 4 partition. Các stage thực sự đã hoàn thành có **1, 2, 3, 4, 8 hoặc 16 task**. Scan, aggregate và union có thể tạo số partition khác cấu hình shuffle. Benchmark tắt riêng AQE coalescing để việc so sánh có cùng điều kiện; chế độ thông thường vẫn có thể gộp partition.

Phân biệt bốn cách chia:

| Cách chia | Ý nghĩa |
|---|---|
| 4 gói dữ liệu | Mỗi gói 615 tài liệu để chia người xử lý |
| Spark partition | Phần dữ liệu giao cho một task tại một stage |
| Iceberg partition | Tổ chức lưu trữ theo transform như `years(published_at)` hoặc `years(reporting_period_end)` |
| File Parquet/metadata | File vật lý thuộc các snapshot; số file không phải số tài liệu hay số dòng |

Trong Bronze extraction, mỗi lượt `parallelize([document], 1)` chỉ đưa một PDF vào một partition và commit PDF đó trước khi chuyển sang PDF kế tiếp. Thêm executor không tự chia một PDF thành nhiều tác vụ OCR.

## 2. Benchmark với 2 executor

Đã chạy thật bốn lượt, theo thứ tự **1 → 2 → 2 → 1 executor**, image `0.4.1`, Spark 3.5.7. Cùng FPT/HPG/VNM/ACB, năm đích 2025, 4 shuffle partition, một core/executor, không OCR, không nhân bản dữ liệu, không xóa cache giữa lượt.

| Executor | Spark pod | Lượt 1 | Lượt 2 | Trung vị | RAM Spark lớn nhất được lấy mẫu |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 113,79 s | 137,26 s | **125,52 s** | 3.253 MiB ≈ 3,18 GiB |
| 2 | 3 | 151,76 s | 144,87 s | **148,31 s** | 4.409 MiB ≈ 4,31 GiB |

Hai executor chậm hơn **18,16%** theo trung vị. Đây là workload nhỏ, nhiều bước lập kế hoạch, phối hợp và commit; lợi ích của hai task slot chưa bù được chi phí phân tán. Không suy rộng thành kết luận Spark phân tán luôn chậm hoặc dùng số này ước tính OCR toàn bộ 21,68 GB.

Đầu vào trong phạm vi bốn ticker có **12.868 fact Silver**. Sau chọn nguồn/khử trùng còn **481 quan sát lịch sử**. Mỗi lượt ghi **4 feature năm 2025**, tổng bảng feature giữ **990 dòng**. Các tỷ số của cùng công ty khớp giữa cả bốn lượt. RAM là tổng pod Spark lấy mẫu qua metrics, không phải peak thực hay RAM toàn WSL.

Benchmark dùng Airflow `SequentialExecutor` ở cả hai cấu hình. Sau benchmark, runtime chuyển sang `LocalExecutor`, parallelism 2, để scheduler không bị chặn heartbeat bởi task kéo dài. Pool Spark vẫn chỉ có một slot. Khi so sánh các lần đo mới phải ghi nhận thay đổi môi trường này.

Chạy lại trên máy có Python, Docker CLI và kubectl:

```powershell
python spark/benchmark_transform.py --executors 1,2 --repeats 2 --shuffle-partitions 4 --output docs/benchmarks/executor_benchmark_new.json
```

Nếu alias `python` của Windows đang hỏng, dùng interpreter Python đã cài. Trên máy hiện tại có thể dùng:

```powershell
& 'C:/Users/Admin/.cache/codex-runtimes/codex-primary-runtime/dependencies/python/python.exe' spark/benchmark_transform.py --executors 1,2 --repeats 2 --output docs/benchmarks/executor_benchmark_new.json
```

## 3. Các bảng và quan hệ giữa bản ghi

### Bronze: quan sát theo trang

`bronze.pdf_pages`: **23.549 dòng, 619 URI tài liệu**. Một dòng là một trang PDF, chứa `raw_text`, `blocks`, `tables`, tọa độ, cách trích xuất, ticker và URI nguồn. Một file JSON kết quả của một tài liệu có thể được bung thành nhiều dòng trang khi nạp Iceberg.

Ví dụ thật: **BRR, trang 19**, `page_extract_id` bắt đầu bằng `cdb8bdc0324f8790`. Bản ghi có một bảng lồng nhau và text giải trình kết quả quý II/2026.

### Silver: cấu trúc đã làm sạch và fact đã gắn nghĩa

| Bảng | Số dòng hiện hành | Grain |
|---|---:|---|
| `silver.pdf_pages` | 23.549 | Một trang đã chuẩn hóa |
| `silver.text_blocks` | 2.076.301 | Một block chữ |
| `silver.table_rows` | 3.614 | Một hàng bảng, chứa mảng `cells` |
| `silver.financial_statement_facts` | 370.393 | Một ô số nguồn và ngữ nghĩa tài chính |

Với trang BRR trên, cùng `page_extract_id` liên kết tới **1 trang Silver, 92 block và 4 hàng bảng**. Hàng đầu của bảng có các ô `No.`, `Indicators`, `Unit`, `Q2/2026`, `Q2/2025`, `2026/2025 Comparison`, `% Change`. Một số trong bảng giải trình chưa mặc nhiên là tổng tài sản hoặc doanh thu của báo cáo chính.

Quan hệ cấu trúc:

```mermaid
flowchart TD
    B[Bronze PDF page] -->|page_extract_id, 1:1| P[Silver PDF page]
    P -->|page_extract_id, 1:N| T[Silver text blocks]
    P -->|page_extract_id, 1:N| R[Silver table rows]
    R -->|source_uri + page/table/row, 1:N| F[Silver financial value cells]
    F -->|fact_id, khi fact được giữ| M[Gold financial metrics]
    F -->|nhiều fact tương thích, input_fact_ids| H[Gold health feature]
    H --> V[Gold accounting validations]
```

`financial_statement_facts` giữ `fact_id`, URI và tọa độ trang/bảng/hàng/cột. Không giả định bảng này có foreign key `page_extract_id` được khai báo. Iceberg không tự cưỡng chế các quan hệ khóa ngoại trên; luồng transform giữ chúng qua định danh và vị trí nguồn.

### Gold: có nhiều bảng, trong đó có một bảng feature phẳng

| Bảng | Số dòng | Chức năng |
|---|---:|---|
| `gold.financial_metrics` | 357.779 | Fact dài theo khoản mục, giá trị, kỳ và nguồn |
| `gold.financial_health_features` | 990 | Bảng rộng theo công ty/scope/currency/khoảng thời gian |
| `gold.financial_validations` | 2.986 | Kết quả từng phép đối soát |
| `gold.document_quality` | 619 | Chất lượng trích xuất của tài liệu |
| `gold.extraction_profile_by_period` | 510 | Tổng hợp chất lượng theo nguồn/ticker/kỳ công bố |

**Gold không phải một bảng duy nhất.** Muốn dashboard công ty/năm thì chủ yếu đọc `financial_health_features`; muốn xem khoản mục chi tiết và vị trí gốc thì đọc `financial_metrics`; muốn biết vì sao dùng hoặc chặn một chỉ số thì đọc validations và quality.

Bảng feature có các nhóm cột: khóa nghiệp vụ, đầu vào tiền tệ, tỷ số thanh khoản/nợ/sinh lời/dòng tiền, tăng trưởng, độ phủ, chất lượng và lineage. Bảng metrics giữ nhiều dòng tài khoản cho cùng một công ty/năm. Không cộng cả khoản mục cha và các thành phần con; không SUM các tỷ số giữa công ty.

### Ví dụ tính feature FPT 2025

Từ các fact Silver đã được lựa chọn, cùng hợp nhất/VND và ngày kết thúc 31/12/2025:

| Metric | `fact_id` viết ngắn | Giá trị, tỷ VND |
|---|---|---:|
| `current_assets` | `87016d930fbc…` | 58.137,438 |
| `current_liabilities` | `0e2ccca02842…` | 41.524,929 |
| `inventory` | `eb5f379e2c71…` | 2.193,770 |
| `cash_and_cash_equivalents` | `51fd86363ee1…` | 10.522,106 |

Spark lấy giá trị Decimal chưa làm tròn để tính:

- Current ratio = CA/CL = **1,40006112**.
- Quick ratio = (CA−Inventory)/CL = **1,34723093**.
- Cash ratio = Cash/CL = **0,25339251**.

Nhiều fact này tạo một dòng feature FPT/kỳ 2025; `input_fact_ids` lưu các fact đóng góp, gồm cả đầu vào lịch sử cho ROA/ROE và YoY. Bản ghi hiện có 12 tỷ số, nhưng `accounting_status=partial`: thiếu đầu vào cho một phần đối soát, không đồng nghĩa một phép kiểm đã failed.

Ví dụ BRR và FPT là **hai tuyến truy nguồn khác nhau**, không tuyên bố trang BRR sinh feature FPT. Snapshot tài chính đang dùng các fact chuẩn hóa đã lưu ở Silver, với `source_uri` và `data_origin` được giữ nguyên. Bốn dòng công ty/năm vừa xử lý đã dùng rules mới và có `input_fact_ids`; các dòng khác chưa được backfill trong lượt chạy này.

2.986 validation gồm 2.970 kết quả của snapshot trước và 16 kết quả mới cho 4 feature/4 rule. Khi phân tích phải phân biệt phiên bản, rule và thời điểm; không xem đó là 2.986 phép độc lập cho 990 công ty/năm mới được chạy lại.

## 4. Khởi động và chạy thủ công

Mở Docker Desktop và chờ engine sẵn sàng. Trong PowerShell tại repo:

```powershell
docker start stock_market-minio-1
k3d cluster start big-data-capstone
docker compose up -d airflow
kubectl --context k3d-big-data-capstone get nodes
kubectl --context k3d-big-data-capstone -n big-data-capstone rollout status deployment/nessie
docker compose exec -T airflow airflow pools set lakehouse_spark 1 "One active Spark application"
docker compose exec -T airflow airflow dags list-import-errors -o json
```

Airflow: **http://localhost:8081**. MinIO console: **http://localhost:9101**. Hai DAG xử lý đặt `schedule=None`: bật DAG không tự nhận batch OCR theo giờ nữa. Collector vẫn pause vì không cần phụ thuộc SSC khi replay dữ liệu đã lưu.

Nếu sửa code Spark hoặc chuyển máy, build/import image trước khi trigger:

```powershell
docker build --target runtime --build-arg SPARK_BASE_IMAGE=big-data-capstone/spark-bronze:0.3.3 -f spark/Dockerfile -t big-data-capstone/spark-bronze:0.4.1 spark
k3d image import big-data-capstone/spark-bronze:0.4.1 --cluster big-data-capstone
docker compose up -d --no-deps airflow
```

Máy không có image nền phải build đầy đủ bằng Dockerfile, cấu hình `.env`, Secret `bronze-runtime`, RBAC và kubeconfig. Clone repo không tự tạo dữ liệu/volume máy cũ.

**Cách A, chạy Silver → Gold:** Airflow → `financial_transform_demo` → Trigger DAG với JSON:

```json
{"mode":"distributed","executors":2,"shuffle_partitions":4,"tickers":"FPT,HPG,VNM,ACB","year":2025}
```

Hoặc CLI:

```powershell
docker compose exec -T airflow airflow dags unpause financial_transform_demo
docker compose exec -T airflow airflow dags trigger financial_transform_demo --conf '{"mode":"distributed","executors":2,"shuffle_partitions":4,"tickers":"FPT,HPG,VNM,ACB","year":2025}'
```

Đổi `mode` thành `local` để chạy một pod. `executors` chỉ có tác dụng với distributed.

**Cách B, chạy lại Bronze đã có → Silver → Gold:** chọn `financial_lakehouse_pipeline`, Trigger bằng cấu hình đã chạy thành công:

```json
{"replay_bronze":true,"processing_run_id":"5e3efa1a-0fe0-4357-83e5-a36e0c0be963"}
```

Đây là run Bronze có 3 trang đã lưu. `replay_bronze=true` bỏ qua trích xuất rõ ràng, bước transform dùng lại run đó. Không gọi SSC và không OCR lại PDF. Muốn chạy cả gói 1, có thể chọn run Bronze `offline-ocr-worker1-20261203`, nhưng khối lượng chuẩn hóa lớn hơn và không cần cho phần trình diễn ngắn.

**Cách C, xử lý PDF mới từ manifest:** bỏ `replay_bronze`, dùng `{"bronze_limit":1}` và có thể thêm `bronze_disclosure_id` để chỉ định tài liệu. Bước này có thể chạy OCR và lâu hơn nhiều. Ngân sách tích lũy raw PDF vẫn là 10 GiB, không phải mỗi lần trigger được thêm 10 GiB.

Xem tiến độ:

```powershell
kubectl --context k3d-big-data-capstone -n big-data-capstone get pods -w
kubectl --context k3d-big-data-capstone -n big-data-capstone top pods
```

Ctrl+C chỉ dừng theo dõi. EDA/Power BI vẫn là bước độc lập; utility tải export hiện đọc object đã xuất, không tự truy vấn lại catalog mỗi khi DAG xanh.

## 5. Retry ở từng khâu

| Khâu | Cơ chế | Đơn vị chạy lại và phần được giữ |
|---|---|---|
| Collector | Airflow 2 retry, chờ 5 phút | Task collection; metadata/đối tượng đã lưu được tái sử dụng theo định danh |
| Spark task | `spark.task.maxFailures=4` | Tối đa 4 lần thử cho task thất bại; không phải 4 retry cộng thêm lần đầu |
| Bronze application | Airflow 1 retry, chờ 10 phút | Khởi chạy ứng dụng mới, cùng processing run; mỗi attempt có tên driver mới |
| Ledger tài liệu | PostgreSQL giữ status, attempt_count, run_id, size và lỗi | PDF succeeded được bỏ qua; failed/running hết lease có thể được nhận lại |
| Silver/Gold | Airflow application retry và MERGE theo khóa ổn định | Đọc lại Bronze/Silver đã commit; không cần crawl/OCR lại nếu chỉ transform lỗi |
| DAG transform giới hạn | `financial_transform_demo` đặt `retries=0` | Nếu lỗi, sửa nguyên nhân rồi Clear task hoặc Trigger lại; không nhầm với retry tự động của DAG đầy đủ |
| Iceberg commit | Snapshot theo thao tác bảng | Snapshot trước vẫn đọc được khi thao tác chưa commit; không có transaction chung cho mọi bảng và PostgreSQL |

Bronze commit từng PDF. PDF thứ ba lỗi thì hai PDF đầu đã commit vẫn còn. PDF lỗi chưa commit phải xử lý lại ở cấp tài liệu, chưa có checkpoint OCR theo từng cụm trang. Một task retry có thể phải đọc/render lại PDF.

Đã sửa ba điểm:

1. Batch Bronze có lỗi phải raise, tránh báo thành công chỉ vì đã in summary `partial`.
2. Task submit kiểm tra trạng thái driver thực sau khi `spark-submit` kết thúc. Driver failed/OOM không được coi là thành công chỉ vì submitter thoát mã 0. Nếu chỉ retry sensor thì không tạo lại Spark application.
3. Driver có hậu tố attempt `-a1`, `-a2`; sensor/cleanup lấy tên thực qua XCom. Callback giải phóng reservation dùng đúng `processing_run_id` tùy chỉnh.

Lượt replay đầu lộ OOM ở driver với limit thực **1.433 MiB**. Đã thay các thuộc tính memory không có hiệu lực bằng `spark.driver.memory=2g`, `spark.driver.memoryOverhead=1g` và executor `2g + 1g overhead`. Pod thực nhận limit **3 GiB**. Sau sửa, đã Clear nhánh transform để chạy lại, toàn bộ 6 task thành công; lượt replay thủ công tiếp theo cũng thành công. Đây là phục hồi thực sau chỉnh cấu hình, không mô tả lần Clear thủ công đó là một automatic retry.

`needs_review`, thiếu kỳ/đơn vị hoặc accounting check failed là vấn đề nội dung dữ liệu. Chạy lại cùng rules không tự làm chúng đúng. Lease hiện tại là 6 giờ; tài liệu chạy rất lâu cần cơ chế heartbeat mạnh hơn để tránh reservation bị coi là cũ.

## 6. Sửa số liệu bốn gói JSON/Bronze

| Phạm vi | Tài liệu | Dòng trang Bronze |
|---|---:|---:|
| Gói OCR 1 đã nạp | **615** | **23.543** |
| Các lượt nhỏ trước đó | **4** | **6** |
| Tổng Bronze hiện hành | **619** | **23.549** |
| Kế hoạch 4 gói | **4 × 615 = 2.460** | Chưa thể suy ra tổng số trang |

Raw MinIO có đúng **2.460 PDF**, **21.679.136.372 byte ≈ 21,68 GB ≈ 20,19 GiB**. Ngoài ra bucket nguồn có 41 object nguồn bổ sung, nên tổng object bucket là 2.501; không gọi toàn bộ 2.501 là PDF.

Kết quả JSON từng tài liệu của gói 1 đã được nạp thành bảng Iceberg. Hiện không có 615 JSON tài liệu dưới `warehouse/bronze`; dữ liệu bảng nằm trong **Parquet**, còn JSON trong `metadata` mô tả snapshot/schema. Vì vậy không đếm file `.json` ở MinIO để suy ra tài liệu xử lý xong. Ba gói còn lại chưa được nhận/nạp trong lượt này; không nhân 23.543 trang hoặc các số đếm Silver/Gold lên bốn lần.

Làm mới inventory khi cần, lúc không có Spark job khác đang chạy:

```powershell
python spark/inspect_lakehouse.py --submit --output docs/data_inventory.json
```

## 7. Slide

Slide theo bố cục ProgressSlide: khung 4:3, bìa đỏ, thanh tiêu đề đỏ, chữ nội dung đen/xám, ghi chú thuyết trình tiếng Việt. Phần chính dùng tiếng Anh, có ví dụ dữ liệu thật và benchmark 2 executor; phụ lục chứa ảnh MinIO, DAG và quan hệ bản ghi. Các ví dụ giả định để giải thích rules được ghi rõ là minh họa.

## Tài liệu kỹ thuật

- [Spark SQL partitions và AQE](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html).
- [Spark task failure configuration](https://spark.apache.org/docs/3.5.7/configuration.html).
- [Airflow LocalExecutor](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/executor/local.html).
