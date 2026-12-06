# Hướng dẫn demo luồng transform tài chính

## Kịch bản nên dùng: 5–7 phút

Trình bày kiến trúc crawl → OCR → Bronze → Silver → Gold ở mức tổng quan. Phần chạy trực tiếp bắt đầu tại Silver vì SSC hiện không ổn định và OCR toàn bộ PDF không phù hợp thời lượng demo. Nói rõ phạm vi: đây là replay transform với dữ liệu Silver đã có, không phải lượt crawl/OCR trực tiếp. Nguồn thực tế của từng fact vẫn nằm trong source_uri/data_origin.

Thứ tự màn hình: Airflow Graph → log task Spark + terminal Kubernetes → bản ghi Gold trong log → notebook/Power BI. Một lượt mặc định xử lý 4 công ty, không cần GPU. Image 0.4.1 đã chạy thành công ngày 06/12/2026. Hướng dẫn đầy đủ, replay Bronze và số liệu hiện hành nằm trong [DATA_AND_OPERATIONS.md](DATA_AND_OPERATIONS.md); phần lịch sử bên dưới giữ riêng kết quả rules cũ.

## 1. Chuẩn bị trước buổi demo

Mở Docker Desktop, đợi engine sẵn sàng. Tại repo root:

```powershell
docker start stock_market-minio-1
k3d cluster start big-data-capstone
docker compose up -d airflow
docker compose exec airflow airflow pools set lakehouse_spark 1 "One active Spark application"
kubectl --context k3d-big-data-capstone get nodes
kubectl --context k3d-big-data-capstone -n big-data-capstone get pods
docker compose exec airflow airflow dags list-import-errors
```

Các node cần Ready; Nessie cần Running/Ready; danh sách lỗi import cần rỗng. Airflow ở http://localhost:8081; MinIO console ở http://localhost:9101. Dùng tài khoản đã cấu hình trên máy.

Giữ collector `collect_financial_disclosures` pause. Hai DAG xử lý `financial_lakehouse_pipeline` và `financial_transform_demo` đều schedule=None, chỉ chạy khi Trigger; có thể bật cả hai. Airflow dùng LocalExecutor, parallelism 2; pool Spark giữ một slot. Dữ liệu/bucket/volume hiện tại phải được giữ khi chuyển hoặc khởi động máy.

Nếu cần build lại code Spark, dùng Dockerfile duy nhất:

```powershell
docker build --target runtime --build-arg SPARK_BASE_IMAGE=big-data-capstone/spark-bronze:0.3.3 -f spark/Dockerfile -t big-data-capstone/spark-bronze:0.4.1 spark
k3d image import big-data-capstone/spark-bronze:0.4.1 --cluster big-data-capstone
docker compose up -d --no-deps airflow
```

Image nền 0.3.3 phải có local. Máy mới dùng `docker build -f spark/Dockerfile -t big-data-capstone/spark-bronze:0.4.1 spark` để build cả dependencies; cần mạng và wheel Paddle tương thích. Lượt kiểm chứng này đã chạy đường build nhanh từ image nền, không build lại toàn bộ OCR dependencies từ đầu. Airflow và EDA giữ requirements riêng; Spark dùng `spark/requirements.txt` và `spark/pom.xml`.

Thiết kế một Dockerfile nhiều stage dựa trên [Docker multi-stage builds](https://docs.docker.com/build/building/multi-stage/). Stage runtime dùng lại phần copy code cho cả build đầy đủ và build nhanh.

## 2. Giới thiệu kiến trúc — khoảng 1 phút

Mở Graph của DAG gốc `financial_lakehouse_pipeline`. Giải thích:

- Collector lưu PDF gốc và manifest để pipeline không phụ thuộc việc website còn online khi chạy transform.
- Bronze giữ text, bảng và vị trí nguồn; Silver chuẩn hóa cấu trúc và số liệu; Gold lưu fact và feature phân tích.
- Đầu vào của demo live là fact Silver có ticker/kỳ/đơn vị/provenance. Không tuyên bố tất cả Gold hiện tại đều được OCR nhận dạng thành công.

Chuyển sang Graph `financial_transform_demo` với 3 task:

```text
check_runtime → spark_silver_to_gold → show_pod_summary
```

## 3. Trigger DAG — khoảng 1 phút

Trong Airflow, chọn DAG `financial_transform_demo` → Trigger DAG. Có thể để cấu hình mặc định hoặc nhập:

```json
{"tickers":"FPT,HPG,VNM,ACB","year":2025}
```

Để trình diễn hai executor riêng, nhập `{"tickers":"FPT,HPG,VNM,ACB","year":2025,"mode":"distributed","executors":2,"shuffle_partitions":4}`. Có 1 driver + 2 executor, mỗi executor một task slot. Mặc định `mode=local` dùng một pod. Pool Spark một slot ngăn hai ứng dụng đồng thời qua Airflow. Benchmark mới 1 executor có trung vị 125,52 giây; 2 executor 148,31 giây, cùng rules/cohort/image 0.4.1. Không so trực tiếp với thời gian rules cũ ở mục lịch sử.

CLI tương đương (mỗi lần cần run-id mới):

```powershell
docker compose exec airflow airflow dags trigger financial_transform_demo
```

Script dùng chung rules với luồng đầy đủ; mặc định 4 ticker và năm 2025. Đọc lịch sử Silver để tính số dư đầu kỳ và YoY; chỉ ghi năm đích và năm tiếp theo phụ thuộc. Không yêu cầu có Gold baseline. Khác biệt tài chính hợp lệ được tính lại; xung đột nguồn hoặc đối soát failed được giữ trạng thái chặn và tỷ số null. Lượt chạy mới có thể đổi kết quả khi áp rules mới, không được cam kết giữ nguyên mọi giá trị của phiên bản trước.

## 4. Quan sát Spark và Kubernetes khi task đang chạy

Mở terminal thứ nhất:

```powershell
kubectl --context k3d-big-data-capstone -n big-data-capstone get pods -l app=financial-transform-demo -w
```

Sau khi pod xuất hiện, ở terminal thứ hai lấy pod mới nhất:

```powershell
$demoPod = kubectl --context k3d-big-data-capstone -n big-data-capstone get pods -l app=financial-transform-demo --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[-1].metadata.name}'
kubectl --context k3d-big-data-capstone -n big-data-capstone logs $demoPod -f
```

Trong log, tìm các dòng `TRANSFORM_DEMO`:

| Event | Nội dung cần trình bày |
|---|---|
| `gold_values` | Tính lại current/quick/cash, nợ, margins, ROA/ROE và CFO từ đầu vào Silver |
| `completed` | MERGE theo feature_id, số dòng trước/sau, snapshot trước/sau, số dòng xử lý |

Những phép transform được chạy thật trong Spark: filter, Window row_number khử trùng, groupBy tổng hợp, join lịch sử theo đúng ngày đầu/cuối kỳ, Decimal ratio, quy tắc áp dụng theo ngành và Iceberg MERGE. Fact nguồn được giữ; feature dùng khóa nghiệp vụ ổn định và cập nhật cả nguồn, quality, tỷ số và YoY. Feature_id cũ được đối chiếu theo grain khi chuyển đổi sang khóa mới.

Để xem cấu hình và tài nguyên:

```powershell
kubectl --context k3d-big-data-capstone -n big-data-capstone get pod $demoPod -o wide
kubectl --context k3d-big-data-capstone -n big-data-capstone describe pod $demoPod
kubectl --context k3d-big-data-capstone -n big-data-capstone top pod $demoPod
```

`top` chỉ có số đo khi pod còn Running và metrics đã thu thập; sau khi Completed có thể không còn metrics. `describe` vẫn hiển thị image, node, requests/limits, thời gian và exit code. Demo giới hạn 2 CPU / 4 GiB; mức RAM quan sát ở lượt kiểm chứng khoảng 1,3 GiB, không phải cam kết peak của mọi lần chạy.

Spark demo mặc định chạy `local[1]` bên trong một pod Kubernetes để tiết kiệm tài nguyên. `mode=distributed` chạy driver của task cộng số executor đã chọn (1 hoặc 2). Cấu hình shuffle là 4; stage thực có thể có số task khác. Xem số đo mới ở `docs/benchmarks/executor_benchmark_20261206.json`; file `transform_benchmark.json` là benchmark rules cũ. Không mô tả lượt local là chạy phân tán nhiều executor.

## 5. Bằng chứng lịch sử trước lần thay đổi rules

Kết quả của lượt kiểm chứng đầu:

- 100 fact Silver phù hợp → 90 fact sau lựa chọn nguồn/khử trùng.
- 4 công ty được đối soát, tính lại và MERGE vào Gold.
- 990 dòng Gold trước và sau; `duplicate_rows_added=0`.
- Snapshot trước `7886941370615721510`, sau `2867033202807542951`.
- Current ratio: FPT 1,40006112; HPG 1,10057872; VNM 1,95791690. ACB không áp dụng current ratio, có ROA 1,653533% và ROE 17,557677%.
- Toàn DAG khoảng 50 giây ở lượt kiểm chứng; thời gian thực tế thay đổi theo tài nguyên máy.

Giải thích: đầu vào không đổi thì kết quả tài chính không nên đổi. Lượt chạy mới được chứng minh bằng log thực thi, processed_at/run-id và snapshot Iceberg mới. Không cần thêm dữ liệu giả hoặc tăng số dòng để làm kết quả trông khác đi.

Các số này thuộc phiên bản rules cũ. Sau khi áp rules mới, ghi nhận lại kết quả và snapshot; chỉ so tính idempotent giữa các lượt dùng cùng phiên bản rules và cùng đầu vào. Có thể so sánh log hai lượt từ Airflow. Iceberg giữ các file/snapshot cũ, vì vậy không dùng số file Parquet trong MinIO console làm số dòng hiện tại.

Đã kiểm chứng lượt thứ hai `verify-idempotent-demo-20261204`: thành công trong khoảng 44 giây, cập nhật cùng 4 dòng, tổng vẫn 990. Snapshot chuyển từ `2867033202807542951` sang `6872887961615527938`; các tỷ số giữ nguyên. Hai pod kiểm chứng đều kết thúc Succeeded.

## 6. Kết thúc bằng dữ liệu phân tích — khoảng 2 phút

Mở notebook `eda/02_structured_gold_financial_health.ipynb` hoặc Power BI. Chọn năm 2025, so FPT/HPG/VNM; giải thích HPG có quick ratio thấp hơn current ratio do tồn kho. Với ACB, không dùng nhóm thanh khoản của doanh nghiệp sản xuất; trình bày ROA/ROE và nợ/tài sản theo ngành.

Notebook và Power BI đọc export/snapshot, không phải live query từ Nessie. Vì số liệu tài chính giữ nguyên trong replay, chart có thể giữ nguyên; bằng chứng commit mới nằm ở log/snapshot của DAG. Không nhầm timestamp trong CSV cũ với processed_at của bảng Gold vừa cập nhật.

## 7. Pod sau khi chạy và dọn sau demo

Task `show_pod_summary` in tên pod, node, image và requests/limits. Pod giữ trạng thái Succeeded để kiểm tra; process Spark đã kết thúc, không còn chạy tính toán. Ctrl+C ở terminal `get pods -w` chỉ dừng theo dõi, không dừng DAG.

Sau khi demo xong, có thể xóa riêng các pod demo đã thành công:

```powershell
kubectl --context k3d-big-data-capstone -n big-data-capstone delete pod -l app=financial-transform-demo --field-selector=status.phase=Succeeded
```

Lệnh chỉ dọn pod demo, không xóa dữ liệu Silver/Gold hoặc Nessie. Không dùng lệnh xóa cluster/volume/bucket để dọn màn hình demo.

## Câu trình bày gợi ý

“Do thời gian trích xuất PDF dài và nguồn bên ngoài không ổn định, em trình diễn giai đoạn transform trên dữ liệu Silver đã lưu. Spark chọn fact theo nguồn/kỳ, khử trùng, kiểm tra phương trình kế toán, tính các nhóm chỉ số rồi MERGE vào Iceberg Gold. Cùng đầu vào cho cùng tỷ số; snapshot và run-id mới chứng minh lượt xử lý đã commit mà không tạo bản ghi trùng.”
