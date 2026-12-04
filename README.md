# Lakehouse phân tích sức khỏe tài chính doanh nghiệp niêm yết

Dự án xây dựng kho dữ liệu tài chính trên MinIO, Apache Iceberg và Nessie. Airflow điều phối, Spark chuẩn hóa dữ liệu và kiểm soát chất lượng; Gold cung cấp fact và chỉ số theo công ty/năm để phân tích bằng Python và Power BI. Trọng tâm là các bước transform, quy tắc nghiệp vụ và khả năng truy nguồn.

## Luồng dữ liệu

```mermaid
flowchart LR
    SSC --> Collector[Airflow collector]
    Collector --> Manifest[PostgreSQL manifest]
    Collector --> PDF[MinIO PDF gốc]
    PDF --> Extract[PyMuPDF / PaddleOCR]
    Extract --> Bronze[Iceberg Bronze: trang và block]
    Bronze --> SilverOCR[Silver: text / bảng / fact]
    SilverOCR --> Gold[Gold fact / health features / validations]
    Gold --> EDA[EDA notebook và chart]
    Gold --> BI[CSV / Power BI]
```

Một warehouse chung: `s3://big-data-capstone-lakehouse/warehouse/`. PDF gốc nằm ở bucket `big-data-capstone-disclosures`. Mọi fact có URI nguồn, vị trí ô, ticker, kỳ, đơn vị và phiên bản taxonomy. Xem [kiến trúc triển khai thực tế](docs/ACTUAL_ARCHITECTURE.md) để biết chi tiết nguồn, chế độ nạp và giới hạn vận hành.

## Các tầng và grain

| Bảng | Một dòng đại diện cho | Nội dung |
|---|---|---|
| `bronze.pdf_pages` | Trang PDF | Text/native/OCR, blocks, bảng, tọa độ, metadata |
| `silver.pdf_pages`, `text_blocks`, `table_rows` | Trang/block/hàng | Chuẩn hóa và cờ chất lượng OCR |
| `silver.financial_statement_facts` | Ô số nguồn | Tên gốc, giá trị, đơn vị, kỳ, nguồn và trạng thái mapping |
| `gold.financial_metrics` | Fact được chọn theo ticker/scope/năm/statement/metric | Giá trị tiền chuẩn hóa, vị trí nguồn, ngành và liên kết tài liệu |
| `gold.financial_health_features` | Công ty/năm/scope/tiền tệ | Đầu vào tài chính, tỷ số, tăng trưởng, độ phủ, trạng thái đối soát |
| `gold.financial_validations` | Phép kiểm tra cho kỳ báo cáo | Actual, expected, difference, tolerance, trạng thái |
| `gold.document_quality`, `extraction_profile_by_period` | Tài liệu / nhóm kỳ công bố | Chất lượng PDF, được theo dõi riêng với chất lượng tài chính |

## Transform: trọng tâm của dự án

Ba phần mã nguồn chịu trách nhiệm chính: [transform_lakehouse.py](spark/transform_lakehouse.py) làm sạch cấu trúc trang/block/hàng; [financial_semantics.py](spark/financial_semantics.py) suy luận ngữ cảnh, tạo fact và chỉ số; [financial_taxonomy.py](spark/financial_taxonomy.py) cung cấp từ điển độc lập với Spark/OCR. [silver_to_gold.py](spark/silver_to_gold.py) thực hiện replay có giới hạn cho demo và benchmark.

### 1. Bronze → Silver: làm sạch và khôi phục ngữ cảnh

| Bước | Đầu vào và phép biến đổi | Quy tắc / đầu ra |
|---|---|---|
| Làm sạch metadata | Trim/collapse whitespace, chuẩn hóa ticker và thời gian | Ticker không đúng định dạng hoặc ngày bất hợp lý thành null; giữ cờ chất lượng |
| Chuẩn hóa trang | Text native/OCR, số block, số bảng, confidence | Confidence ngoài `[0,1]` thành null; phân biệt empty/short/text_present |
| Chuẩn hóa block | Explode block, chuẩn hóa text, tách tọa độ | Bbox phải nằm trong kích thước trang; block_id dựa trên trang và sequence |
| Chuẩn hóa bảng | Explode bảng/hàng và làm sạch từng ô | row_id ổn định theo trang/bảng/hàng; giữ row_index và ô gốc |
| Khôi phục header | Window theo `source_uri`, sắp trang; truyền loại báo cáo và header giữa các trang | Chỉ kế thừa trong tài liệu/ngữ cảnh phù hợp; lấy vị trí cột từ header, không giả định mọi PDF có cùng layout |
| Tách ô số | Nhãn + mã tài khoản + cột kỳ → một fact mỗi ô | Giữ raw_value, column_header, vị trí trang/hàng/cột và lý do cần review |

Header thường chỉ xuất hiện ở trang đầu của một bảng. Pipeline giữ timeline loại báo cáo, header theo tài liệu/loại bảng và metadata kỳ/đơn vị để dùng cho các trang nối tiếp. Đây là suy luận có provenance; OCR sai cấu trúc hoặc không đủ ngữ cảnh vẫn có thể tạo fact cần review.

### 2. Chuẩn hóa số, đơn vị và kỳ

- Giữ ô trống là null, giữ số 0 thật là 0. Xử lý dấu âm/ngoặc và dấu phân cách theo parser; không tự điền số để làm phép đối soát pass.
- Số tiền dùng Decimal và multiplier: triệu VND × `10^6`, tỷ VND × `10^9`. EPS và tỷ lệ cần loại đơn vị riêng, không nhân như tổng tài sản.
- Phân biệt closing/opening balance với current period/year-to-date. Không cộng số dư đầu/cuối kỳ, không cộng kỳ lũy kế với quý riêng lẻ.
- Tách hợp nhất và riêng lẻ, VND và ngoại tệ. Ngày 31/12 của export năm là quy ước; doanh nghiệp có niên độ khác cần lịch tài chính riêng.

### 3. Taxonomy v11: nhận diện khoản mục

[financial_account_taxonomy.csv](spark/financial_account_taxonomy.csv) hiện có **191 canonical metric**, 218 dòng quy tắc và 392 alias khai báo. Cùng metric có thể có nhiều dòng alias. Mã chuẩn được mở rộng từ nhãn quan sát trong hai thư mục Excel; không tạo thêm số liệu tài chính.

Quy trình: chuẩn hóa Unicode/khoảng trắng → bỏ tiền tố `CĐKT.`, `KQKD.`, `LCTT.` và chú thích trong ngoặc ở bản nhãn cleaned → exact match alias **trong đúng statement_type** → fallback mã biểu mẫu khi có. Nhãn gốc luôn được giữ. Không bỏ tiền tố thuyết minh/kế hoạch để biến chúng thành số liệu báo cáo chính.

| Nhóm | Ví dụ nhãn nguồn | Mã chuẩn và ý nghĩa |
|---|---|---|
| Doanh nghiệp | `CĐKT. Hàng tồn kho, ròng` | `inventory`; dùng cho quick ratio |
| Nguồn vốn | `Thặng dư vốn cổ phần`, `Lợi nhuận chưa phân phối` | `share_premium`, `retained_earnings`; phân biệt thành phần vốn với tổng vốn |
| Ngân hàng | `Cho vay khách hàng`, `Tiền gửi của khách hàng` | `bank_customer_loans`, `bank_customer_deposits`; không gộp với tiền mặt |
| Thu nhập ngân hàng | `Thu nhập lãi thuần`, `Tổng thu nhập hoạt động` | `bank_net_interest_income`, `bank_total_operating_income`; không thay bằng doanh thu doanh nghiệp |
| Rủi ro tín dụng | `Dự phòng rủi ro cho vay khách hàng`, `Chi phí dự phòng rủi ro tín dụng` | Tách khoản dự phòng trên bảng cân đối với chi phí trong kỳ |
| Lãi vay và EPS | `Chi phí lãi vay`, `Lãi cơ bản trên cổ phiếu (VND)` | `interest_expense`, `basic_earnings_per_share`; không gộp lãi vay với mọi chi phí tài chính |

Không tự gán các nhãn thiếu ngữ cảnh như `Trong đó: có kỳ hạn`. Notes/plan và cam kết ngoài bảng không được cộng vào các nhóm tài sản, nợ và lợi nhuận thực tế. Các metric mới mở đường cho loan/deposit và cost/income ngân hàng, nhưng các chỉ số đó **chưa được thêm vào schema feature Gold hiện tại**.

**Audit độ phủ** trong [taxonomy_coverage.json](docs/benchmarks/taxonomy_coverage.json):

| Phạm vi áp từ điển lên nhãn gốc | Mẫu số | v10 | v11 |
|---|---:|---:|---:|
| 41 workbook, ô số trên 3 báo cáo chính | 145.115 ô | 4,645% | 59,121% |
| Export Gold, chỉ 3 statement chính | 140.318 fact | 4,573% | 57,724% |
| Export Gold, gồm cả notes/plan | 357.779 fact | 1,794% | 22,639% |

Đây là phép audit offline của **cùng cơ chế exact alias**, đối chiếu từ điển/code cleaning v10 và v11; không phải OCR accuracy hoặc tỷ lệ ô số đúng về nghiệp vụ. Dataset đã lưu có 34.584 fact mapped từ luồng chuẩn hóa trước đó, dùng thêm quy tắc khác; không so trực tiếp số này với tử số của audit exact alias. Chưa backfill toàn bộ Silver/Gold bằng v11. Thêm alias trong repo không tự đổi taxonomy_version của các fact lịch sử.

Kiểm tra và chạy lại audit (Python có openpyxl; cần file export và workbook local):

```powershell
python -m unittest discover -s spark -p test_financial_taxonomy.py -v
python spark/audit_taxonomy.py --facts eda/data/gold_facts.csv.gz
```

Audit lấy baseline CSV từ commit `ada4998`, đọc workbook bằng openpyxl và chỉ ghi kết quả kiểm tra; không nạp dữ liệu hay sửa bảng Iceberg.

### 4. Silver → Gold: chọn fact và kiểm soát trùng nguồn

Grain cần giữ: `ticker + scope + fiscal_year + currency + statement + metric + period_role`. Silver giữ các ô nguồn; Gold chọn fact theo mức ưu tiên nguồn. Trong replay, Spark dùng `row_number` theo source_priority giảm dần, sau đó vị trí hàng/cột và URI để lựa chọn xác định. Không dùng SUM để cộng các bản sao cùng một chỉ tiêu.

Chỉ fact có normalized_value và trạng thái phù hợp được làm đầu vào. Balance lấy closing balance; flow lấy annual/year-to-date của kỳ năm. Window `lag` cung cấp năm liền trước để tính ROA/ROE. `max(when(metric=...))` dùng để pivot các fact đã chọn, không có nghĩa lấy con số lớn nhất của nhiều nguồn tài chính như một chính sách nghiệp vụ.

Demo có guard tỷ số phải khớp Gold baseline trong dung sai `1e-8` trước khi MERGE. Nó phục vụ replay kiểm chứng; nếu đầu vào tài chính thay đổi thật, cần luồng tái tính và phê duyệt chất lượng riêng thay vì dùng guard baseline này như cơ chế nạp tổng quát.

### 5. Đối soát kế toán và feature engineering

Các phép đối soát có trong dataset: tài sản = nợ + vốn; tài sản = tổng nguồn vốn; tài sản ngắn hạn + dài hạn = tổng tài sản. Dung sai `max(1 VND, 0,01% expected)`; thiếu đầu vào là not_evaluable. Replay hiện chạy phép tài sản = nợ + vốn cho 4 công ty. Pass một đẳng thức không xác minh được toàn bộ báo cáo.

| Nhóm | Chỉ số / công thức | Điều kiện |
|---|---|---|
| Thanh khoản | Current = CA/CL; Quick = (CA−Inventory)/CL; Cash = CashEquivalent/CL | Không áp công thức doanh nghiệp thông thường cho ngân hàng |
| Nợ | Liabilities/Assets; Liabilities/Equity | Đây là **tổng nợ phải trả**, không chỉ nợ vay chịu lãi |
| Sinh lời | GrossProfit/Revenue; OperatingProfit/Revenue; PAT/Revenue | Cùng kỳ, cùng scope và tiền tệ |
| Hiệu quả vốn | ROA = PAT/AvgAssets; ROE = PAT/AvgEquity | Cần hai năm liên tiếp, bình quân đầu/cuối năm |
| Dòng tiền | CFO/PAT; CFO/CL | Thiếu/0 ở mẫu số → null; không biến null thành 0 |
| Tăng trưởng | `(current−previous)/abs(previous)` | Cần năm liền trước; YoY đang có trong Gold, replay không tính lại nhóm này |

CA = tài sản ngắn hạn; CL = nợ ngắn hạn; PAT = lợi nhuận sau thuế; CFO = dòng tiền kinh doanh. Ngân hàng hiện áp dụng 5 tỷ số: nợ/tài sản, nợ/vốn, ROA, ROE, CFO/PAT. `feature_coverage` đếm số chỉ số có giá trị, cần đọc cùng số chỉ số áp dụng theo ngành.

### 6. Ghi Iceberg, phục hồi và đầu ra

Spark ghi data file Parquet lên object storage trong quá trình write, rồi commit metadata/snapshot khi thao tác Iceberg thành công. File đã upload chưa đồng nghĩa đã xuất hiện trong snapshot hiện hành. `MERGE` theo khóa ổn định giúp chạy lại không nhân bản; lịch sử snapshot vẫn có thể tăng.

Bronze commit **từng PDF** trước khi chuyển sang PDF tiếp theo. Nó không commit từng trang và không chờ hết 10 GiB mới ghi. Tuy vậy một PDF lớn vẫn có thể tốn RAM vì worker đọc bytes của PDF, render trang và giữ model OCR. Iceberg và PostgreSQL ledger là hai hệ thống commit khác nhau; khóa định danh/MERGE hỗ trợ retry, không phải giao dịch nguyên tử xuyên cả hai hệ thống.

Replay cập nhật 4 feature theo feature_id, giữ source_uri/data_origin, kiểm tra tổng dòng trước/sau và snapshot mới. EDA/Power BI đọc export riêng; không nằm trong DAG và không live-refresh chỉ vì task chuyển xanh.

## Backpressure và quản lý tài nguyên

Đây là pipeline batch có admission control, không phải Kafka/Structured Streaming. Không dùng `spark.streaming.backpressure.enabled` để giải thích luồng hiện tại.

| Cấp | Cơ chế có trong code/runtime | Tác dụng và giới hạn |
|---|---|---|
| Điều phối | `max_active_runs=1` mỗi DAG; pool chung `lakehouse_spark` có 1 slot | Hạn chế một ứng dụng Spark từ các DAG gắn pool chạy cùng lúc; không khóa job submit trực tiếp ngoài Airflow |
| Manifest | Advisory transaction lock, trạng thái running/succeeded/failed, lease 6 giờ | Tránh chọn trùng và tính byte đang được giữ chỗ; job dài hơn lease cần heartbeat/cải thiện lease |
| Admission | `SPARK_BRONZE_BATCH_SIZE=4` và ngân sách tích lũy `10 × 1024³` byte | 4 là **PDF**, không phải trang; 10 GiB là raw bytes thành công/đặt chỗ, không phải RAM hoặc sản lượng OCR |
| Trích xuất | Một document/partition/lượt MERGE; dừng batch khi file lỗi | Giảm lượng công việc đang chờ commit và phạm vi phải retry; PDF lớn vẫn có rủi ro OOM |
| Spark/Kubernetes | Số core, heap, overhead và pod limit | Limit là trần bảo vệ, không tự giải phóng page cache WSL hoặc làm OCR nhanh hơn |

Pool cần được tạo trước khi Trigger, kể cả sau khi tạo Airflow mới:

```powershell
docker compose exec airflow airflow pools set lakehouse_spark 1 "One active Spark application"
```

DAG gốc đặt `spark.kubernetes.submission.waitAppCompletion=true` để task giữ slot pool đến khi ứng dụng kết thúc. Nếu tốc độ đến là λ và xử lý là μ thì backlog xấp xỉ tăng theo `λ−μ`; khi λ > μ kéo dài, cần giảm admission hoặc tăng năng lực xử lý. Giới hạn batch giữ RAM ổn định hơn nhưng không tự xử lý hết backlog. Chưa có controller tự đổi batch theo RSS hay bài stress test OCR dài hạn.

## Một pod khác hai pod như thế nào?

| Cấu hình demo | Nơi chạy task | Tài nguyên cấu hình | Phù hợp |
|---|---|---|---|
| `mode=local` | Driver và task trong cùng pod, `local[1]` | Pod ≤ 2 CPU/4 GiB; driver heap 2 GiB | Replay nhỏ, ít overhead, dễ demo |
| `mode=distributed` | 1 driver pod + **1 executor pod**, 1 task slot | Driver như trên; executor 1 core, heap 1 GiB + overhead 512 MiB, CPU limit 2 | Kiểm chứng networking/RBAC và mô hình driver/executor |

Hai pod ở đây chỉ có **một executor**, không phải hai worker. Có thêm JVM, kết nối mạng, đăng ký executor và trao đổi shuffle giữa tiến trình; dữ liệu nhỏ có thể chậm hơn. Các node k3d vẫn chia sẻ cùng máy/WSL, nên không tạo thêm CPU/RAM vật lý. Muốn so khả năng scale-out thực sự cần nhiều executor, nhiều partition đủ lớn và máy đáp ứng tổng tài nguyên. Xem [Spark Kubernetes](https://spark.apache.org/docs/3.5.7/running-on-kubernetes.html).

## Benchmark transform có đo thực tế

Sáu lượt chạy tuần tự ngày 04/12/2026, ba lượt mỗi mode, đảo thứ tự mode giữa các vòng. Cùng 4 ticker/năm 2025, cùng 100 fact Silver đầu vào → 90 fact được chọn → 4 dòng Gold cập nhật; tổng Gold giữ 990 và mọi tỷ số khớp baseline. Không nhân bản dữ liệu để làm workload lớn giả tạo.

| Mode | Lượt 1 | Lượt 2 | Lượt 3 | Trung vị toàn DAG |
|---|---:|---:|---:|---:|
| 1 pod local | 43,34 s | 40,03 s | 41,18 s | **41,18 s** |
| Driver + 1 executor | 52,89 s | 51,45 s | 49,98 s | **51,45 s** |

Ở workload nhỏ này, hai pod chậm hơn khoảng **24,9%** theo trung vị; speedup `41,18/51,45 ≈ 0,80`. Chưa phải bằng chứng về hiệu năng scale-out trên dữ liệu lớn. Thời gian DAG bao gồm điều phối, khởi động pod/JVM, đọc, transform, MERGE và kiểm tra; `process_seconds` trong log có ranh giới khác.

Máy đo: i5-12500H, RAM khoảng 15,8 GiB; cấu hình WSL được ghi nhận là 12 GB RAM, 6 CPU, swap 8 GB. Các node k3d cùng chia sẻ WSL. Image benchmark `0.3.1`; image triển khai `0.3.3` bổ sung module taxonomy và tên ứng dụng rõ hơn, không thay công thức workload benchmark. Cache không được xóa; chưa đo cold/warm một cách kiểm soát hoặc p95 đủ mẫu.

`kubectl top` được lấy mẫu khoảng 5 giây/lần, một lượt local không có mẫu; các số max quan sát không phải peak RSS/WSL. Không dùng benchmark 100 fact để ước tính thời gian OCR 20 GB. Chưa có stress benchmark OCR/backlog dài hạn. Raw run-id, snapshot, event, pod và mẫu RAM ở [transform_benchmark.json](docs/benchmarks/transform_benchmark.json).

Chạy lại **6 job nhỏ, tuần tự**, có ghi thật vào 4 dòng Gold:

```powershell
python spark/benchmark_transform.py --repeats 3
```

Phân tích cơ chế dựa trên [Spark performance tuning](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html), [Airflow pools](https://airflow.apache.org/docs/apache-airflow/2.10.5/administration-and-deployment/pools.html) và [Iceberg writes](https://iceberg.apache.org/docs/latest/spark-writes/).

## Dataset phân tích hiện có

Snapshot gần nhất: 365.847 ô số Silver, 357.779 fact Gold (34.584 fact mapped taxonomy và 323.195 fact giữ mã nhãn nguồn); 100 ticker; 990 bản ghi công ty/năm thuộc 2016–2025. Độ phủ giai đoạn 2022–2025 đạt 100 ticker mỗi năm. Có 608 bản ghi đủ 12 tỷ số doanh nghiệp; ngân hàng được đánh giá theo số chỉ số phù hợp thay vì buộc đủ 12.

Các số đếm fact và đối soát được ghi tự động ở [structured_summary.json](eda/data/structured_summary.json). Đây là số đếm nguồn và phép kiểm tra, không đồng nghĩa mọi nhãn đã map hay mọi báo cáo đã được xác minh độc lập. Xem [EDA summary](eda/data/structured_eda_summary.json), [notebook phân tích Gold](eda/02_structured_gold_financial_health.ipynb) và thư mục `eda/output/`.

## Khởi động

Yêu cầu: Docker Desktop Linux containers, kubectl/k3d, Python 3.10+; MinIO và PostgreSQL có endpoint trong `airflow/.env`. Không commit credentials. Cluster dùng `k3d-big-data-capstone`.

```powershell
docker compose up -d airflow
k3d cluster start big-data-capstone
kubectl --context k3d-big-data-capstone get nodes
kubectl --context k3d-big-data-capstone -n big-data-capstone get pods
```

Airflow: http://localhost:8081. Collector `collect_financial_disclosures` và `financial_lakehouse_pipeline` xử lý PDF qua Bronze, Silver và Gold. Hiện hai DAG này được pause để demo không phát sinh crawl/OCR dài; chạy thủ công `financial_transform_demo` để xử lý Silver → Gold. Dataset phân tích hiện có nằm trong warehouse, nguồn được xác định qua `source_uri` và `data_origin`. Công cụ nạp bổ sung đã được gỡ khỏi repo; bản clone này không tái tạo lại dataset đó từ đầu.

### Build image và cấu hình runtime

Khi đã có image nền local, dùng Docker trực tiếp:

```sh
docker build --target runtime --build-arg SPARK_BASE_IMAGE=big-data-capstone/spark-bronze:0.2.37 -f spark/Dockerfile -t big-data-capstone/spark-bronze:0.3.3 spark
k3d image import big-data-capstone/spark-bronze:0.3.3 --cluster big-data-capstone
```

Compose hiện dùng `SPARK_IMAGE=big-data-capstone/spark-bronze:0.3.3`. Dockerfile Spark thống nhất hai chế độ: bỏ build-arg để build đầy đủ từ stage dependencies, hoặc truyền image nền để cập nhật code nhanh. `spark/requirements.txt` giữ thư viện Python, `spark/pom.xml` giữ thư viện Java; Airflow và EDA có requirements riêng để tránh xung đột. Máy mới cần cấu hình Secret `bronze-runtime` và kubeconfig theo [kiến trúc runtime](docs/ACTUAL_ARCHITECTURE.md). Repo dùng lệnh Docker/kubectl, không kèm script PowerShell.

### EDA và Power BI

```powershell
docker run --rm --env-file airflow/.env -v "${PWD}:/workspace" --entrypoint python3 big-data-capstone/spark-bronze:0.3.3 /workspace/spark/download_structured_results.py
pip install -r eda/requirements.txt
jupyter notebook eda/02_structured_gold_financial_health.ipynb
```

CSV đầu ra trong `eda/data/`; [hướng dẫn Power BI](docs/POWER_BI_GUIDE.md) có Power Query, mô hình quan hệ, DAX, bố cục dashboard và cách kiểm tra số liệu. Không cộng trực tiếp các tỷ số giữa công ty/năm; không cộng tất cả khoản mục cha/con trong bảng fact.

## Cấu trúc mã nguồn

- `airflow/`: collector, DAG, schema và work ledger.
- `spark/`: extract, chuẩn hóa, nạp Iceberg, cấu hình image và lệnh vận hành.
- `k8s/`: Nessie, RBAC, cấu hình cluster và pod runtime.
- `eda/`: phân tích PDF và tài chính, export cho Power BI.
- `docs/`: kiến trúc thực tế, hướng dẫn demo và Power BI.

Workbook, PDF tải về, môi trường Python, credentials và file tạm không phải mã nguồn. Trước khi chuyển máy, sao lưu bucket/volume runtime và cung cấp các workbook ngoài Git; clone repo không tự tạo lại dữ liệu đã lưu trên máy cũ.

## Kiểm chứng dữ liệu

Lượt kiểm tra nguồn so 200 ô total_assets/profit_after_tax năm 2025 của 100 ticker với workbook gốc: 200 khớp. Có 3.763 lần tính lại liabilities/assets, liabilities/equity, net margin và CFO/PAT khớp trong sai số làm tròn. Đây là kiểm tra mẫu có phạm vi rõ ràng; số fact tổng bao gồm các nhãn nguồn chưa map. Chi tiết ở `eda/data/gold_source_audit.json`.

## Demo trực tiếp

Dùng DAG `financial_transform_demo`: kiểm tra Nessie → đọc Silver, dedup, đối soát và tính lại Gold cho 4 công ty → hiển thị pod. Không gọi SSC/OCR trong lượt demo. Hướng dẫn từng màn hình, lệnh terminal và cách giải thích snapshot/idempotency ở [DEMO_GUIDE.md](docs/DEMO_GUIDE.md).

## Báo cáo LaTeX

[project_report.tex](docs/project_report.tex) là báo cáo tiếng Anh, giữ 16 mục chính theo thứ tự của mẫu: Introduction, Requirements, Architecture, Deployment, các thành phần kỹ thuật, Experimental Setup, Financial Semantics, Feature Engineering, Pipeline/Recovery, Evaluation, Latency/Throughput, Limitations, Future Work và Conclusion. Nội dung tập trung vào thiết kế và đánh giá kỹ thuật. Logo bìa nằm tại [figure/title-page-image.png](docs/figure/title-page-image.png); giữ thư mục `figure` cạnh file LaTeX khi chuyển sang Overleaf. Các sơ đồ và biểu đồ còn lại được nhúng trong mã TikZ. Biên dịch bằng XeLaTeX hai lần hoặc `tectonic docs/project_report.tex --outdir output/pdf`.
