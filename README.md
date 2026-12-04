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

## Transform và rules

1. Đọc số typed; giữ ô trống là null và số 0 nguồn là 0. Không điền giá trị thiếu để ép đủ chỉ số.
2. Chuẩn hóa ticker, tên nhãn và khoảng trắng; nhận diện loại báo cáo, năm và scope từ header.
3. Quy đổi tỷ/triệu VND sang VND bằng Decimal; EPS và tỷ lệ giữ đúng loại đơn vị.
4. Map alias vào taxonomy. Nhãn chưa map được giữ với mã nguồn riêng và ghi nhận độ phủ; không dùng làm đầu vào chỉ số cốt lõi.
5. Silver giữ tất cả ô số. Gold ưu tiên nguồn chi tiết hơn khi cùng metric/kỳ; giữ provenance để giải thích việc chọn. Notes và plan có statement_type riêng, không được dùng để tính chỉ số thực tế.
6. Ghép ba báo cáo theo ticker, scope, năm và tiền tệ; không ghép công ty khác nhau. Liên kết PDF theo ticker là đường tra cứu, không xác nhận tính tương đương giữa hai tài liệu.
7. Kiểm tra tài sản = nợ + vốn; tài sản = tổng nguồn vốn; tài sản ngắn hạn + dài hạn = tổng tài sản. Dung sai `max(1 VND, 0,01% expected)`; giữ cả failed và not_evaluable.
8. Tính current/quick/cash ratio, nợ/tài sản, nợ/vốn, gross/operating/net margin, ROA/ROE bình quân, CFO/lợi nhuận và CFO/nợ ngắn hạn. Ngân hàng có tập chỉ số áp dụng riêng; null không đồng nghĩa bằng 0.
9. ROA/ROE cần hai năm liên tiếp. Tăng trưởng YoY dùng `(năm nay − năm trước)/abs(năm trước)`; mẫu số 0 hoặc thiếu thì null. Ngày 31/12 là quy ước của export năm, cần lịch tài chính riêng cho doanh nghiệp có niên độ khác năm dương lịch.
10. Xuất snapshot sau khi các bảng Gold commit thành công. EDA chạy độc lập với ingest.

## Kết quả hiện tại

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
docker build --target runtime --build-arg SPARK_BASE_IMAGE=big-data-capstone/spark-bronze:0.2.37 -f spark/Dockerfile -t big-data-capstone/spark-bronze:0.3.0 spark
k3d image import big-data-capstone/spark-bronze:0.3.0 --cluster big-data-capstone
```

Compose hiện dùng `SPARK_IMAGE=big-data-capstone/spark-bronze:0.3.0`. Dockerfile Spark thống nhất hai chế độ: bỏ build-arg để build đầy đủ từ stage dependencies, hoặc truyền image nền để cập nhật code nhanh. `spark/requirements.txt` giữ thư viện Python, `spark/pom.xml` giữ thư viện Java; Airflow và EDA có requirements riêng để tránh xung đột. Máy mới cần cấu hình Secret `bronze-runtime` và kubeconfig theo [kiến trúc runtime](docs/ACTUAL_ARCHITECTURE.md). Repo dùng lệnh Docker/kubectl, không kèm script PowerShell.

### EDA và Power BI

```powershell
docker run --rm --env-file airflow/.env -v "${PWD}:/workspace" --entrypoint python3 big-data-capstone/spark-bronze:0.3.0 /workspace/spark/download_structured_results.py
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
