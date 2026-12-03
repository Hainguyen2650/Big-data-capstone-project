# Kiến trúc thực tế và nguồn dữ liệu

## Hai đường nạp dùng chung warehouse

1. SSC → Airflow collector → PostgreSQL manifest + MinIO PDF gốc → Spark PyMuPDF/PaddleOCR → Bronze trang PDF → Silver text/bảng/fact OCR.
2. Workbook FiinProX ở `bctc/` và `bctc bank/` → `spark/prepare_workbooks.py` → ô số chuẩn hóa → MinIO → `spark/load_structured_financials.py` → Silver financial facts → Gold financial metrics, health features và validations.

Đường thứ hai đang cung cấp đầu vào tài chính cho sản phẩm phân tích. `data_origin=structured_workbook`, `source=fiinpro_xlsx`; không có dữ liệu Excel giả dạng kết quả OCR. Bronze PDF và collector vẫn giữ nguyên. Gold tài chính được thay bằng dataset workbook; Gold document_quality vẫn mô tả PDF/OCR và không đại diện cho chất lượng workbook.

## Lưu trữ và truy nguồn

- Một warehouse: `s3://big-data-capstone-lakehouse/warehouse/`.
- Workbook gốc lưu dưới `sources/xlsx/<sha256>/<filename>`; hash tính trên byte gốc.
- Input chuẩn hóa: `structured-input/v1/`; không phải Bronze PDF và không đưa vào schema trang PDF.
- `source_uri` luôn trỏ workbook cung cấp giá trị. `source_sheet`, `row_index`, `value_column_index`, `source_cell` lưu vị trí ô; `page_number` ở nguồn Excel là thứ tự sheet, không phải trang PDF.
- `raw_document_uris` nối tới các PDF trong Bronze cùng ticker. Đây là liên kết cấp công ty, không chứng minh cùng kỳ/scope hoặc số liệu giống nhau. Ticker không có PDF sẽ có mảng rỗng.
- Nessie quản lý Iceberg catalog; Spark ghi Parquet và metadata vào MinIO. Excel được nạp trực tiếp Silver theo yêu cầu vận hành, không chạy OCR lại.

## Transform

Workbook DE: hàng 9 chứa tên chỉ tiêu/kỳ/đơn vị; hàng 10 trở đi chứa ticker. Workbook riêng: ticker tại B8, đơn vị ở F9, năm ở hàng 11, nhãn ở cột A. Parser đọc số typed, giữ null là thiếu dữ liệu, không chuyển ô trống thành 0. Các sheet phụ được giữ dưới loại `notes`, dự báo ở `plan`, không dùng để tính tỷ số thực tế.

Đơn vị tỷ VND nhân 10^9; triệu VND nhân 10^6; EPS giữ VND/cổ phiếu; tỷ lệ giữ nguyên. Decimal(38,4) dùng cho tiền, Decimal(24,8) dùng tỷ số. Header năm là fiscal_year; hiện ngày kết thúc năm được quy ước 31/12. Doanh nghiệp có niên độ khác năm dương lịch cần lịch tài chính riêng trước khi phân tích theo ngày.

Silver giữ mọi ô số cùng provenance. Gold ưu tiên workbook chi tiết trước DE cho cùng ticker/scope/năm/loại báo cáo/canonical_metric. Với nhãn chi tiết lặp, chọn dòng xuất hiện trước; đây là quy tắc tạm thời cần đối chiếu cây tài khoản. Nhãn chưa map được giữ mã `source_<hash>`; không được xem là taxonomy đã chuẩn hóa, không dùng làm đầu vào tỷ số cốt lõi. `mapping.csv` là sổ theo dõi độ phủ.

Phạm vi cả hai nguồn hiện là hợp nhất; parser cần mở rộng trước khi nhận nguồn riêng. Không trộn số kế hoạch, thuyết minh hoặc tài sản khách hàng CTCK vào chỉ số cốt lõi. Các tỷ số current/quick/cash và biên theo doanh thu bán hàng không áp dụng cho ngân hàng; giữ null. ROA/ROE cần tài sản/vốn đầu năm từ năm trước, nếu thiếu giữ null. Các tỷ số được tính riêng theo công ty/năm, không cộng tỷ số qua nhiều công ty.

## Vận hành

`pip install -r spark/requirements-structured.txt`, sau đó `powershell -File spark/run-structured.ps1 -Python <python.exe>`. Máy cần Docker, MinIO, Nessie và cluster `k3d-big-data-capstone`; image Spark .37 đã có trên node. Loader MERGE Silver theo fact_id, thay toàn bộ ba bảng Gold tài chính bằng dataset workbook. Iceberg giữ snapshot trước đó nhưng bốn bảng không commit atomically cùng nhau: chỉ công bố kết quả sau log `STRUCTURED_LOAD_RESULT` và phase Succeeded.

DAG OCR cần image được build từ mã hiện tại để tương thích các cột provenance thêm mới. EDA nguồn PDF và EDA tài chính có snapshot khác nhau; không suy diễn coverage tài chính từ số trang OCR.

## Khởi tạo trên máy mới

1. Cài Docker Desktop, kubectl, k3d, Python 3.10+. Cấu hình PostgreSQL/MinIO theo `airflow/.env.example`; giữ `.env` ngoài Git. Sao chép workbook vào hai thư mục nguồn.
2. Tạo cluster nếu chưa có, sau đó cấp quyền và catalog:

```powershell
k3d cluster create --config spark/k3d-cluster.yaml
kubectl --context k3d-big-data-capstone apply -f k8s/bronze/spark-driver-rbac.yaml
kubectl --context k3d-big-data-capstone apply -f k8s/bronze/airflow-kpo-rbac.yaml
kubectl --context k3d-big-data-capstone apply -f k8s/bronze/nessie.yaml
powershell -ExecutionPolicy Bypass -File k8s/bronze/sync-secrets.ps1
powershell -ExecutionPolicy Bypass -File k8s/bronze/configure-airflow-kubeconfig.ps1
powershell -ExecutionPolicy Bypass -File spark/build-bronze.ps1
docker compose up -d --build airflow
```

3. Bộ nạp tự tạo các bảng tài chính nếu catalog chưa có; Bronze chưa tồn tại thì raw_document_uris là mảng rỗng. Nguồn PDF cần được khôi phục/nạp riêng nếu muốn có liên kết.
4. `spark/run-structured.ps1` chuẩn bị/upload input, triển khai script runtime từ ConfigMap rồi khởi chạy pod. DAG `structured_financial_pipeline` chạy script đóng gói trong image; cần build/import image sau khi sửa loader. DAG không tự đọc workbook từ ổ Windows: input chuẩn hóa phải được upload trước.
5. Chạy lại cùng input không nhân bản Silver theo fact_id; nếu bỏ hẳn workbook khỏi tập input, các ô Silver lịch sử vẫn được giữ, Gold rebuild chỉ chứa tập input mới.

## Kết quả và phạm vi kiểm tra

Kết quả ghi tại `eda/data/structured_summary.json`, CSV và `structured_eda_summary.json`. Mẫu kiểm tra tại `gold_source_audit.json`: 200 ô tài sản/LNST năm 2025 của 100 ticker khớp Excel, 3.763 lần tính lại bốn tỷ số khớp trong sai số làm tròn. Mẫu này không xác minh toàn bộ nhãn của thuyết minh/rủi ro. Số lượng fact source-label-only được công bố riêng với số mapped taxonomy; không đánh đồng hai nhóm.

Độ phủ PDF theo ticker hiện đạt 55/100 ticker của tập tài chính; 45 ticker còn lại vẫn có fact Excel và không có raw URI liên kết. Có các giá trị khác nhau khi hai nguồn cùng map về một khóa; hiện chọn theo ưu tiên và vị trí hàng, không chỉnh số để cân đối. Cột `source_value_conflicts` là số lần gặp xung đột trong lựa chọn, không phải số công ty hoặc lỗi đã được xác nhận.
