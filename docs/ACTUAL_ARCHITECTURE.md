# Kiến trúc runtime hiện tại

## Phạm vi mã nguồn

Repo giữ collector SSC, Spark PDF/OCR, transform tài chính và EDA. Các công cụ nạp dataset bổ sung, pod chạy một lần và script PowerShell đã được gỡ. Dataset đã commit vẫn nằm ở MinIO/Iceberg; metadata và lịch sử được giữ. Repo hiện tại không tái tạo đầy đủ dataset bổ sung từ đầu.

## Thành phần

- Airflow collector ghi metadata vào PostgreSQL và PDF vào bucket `big-data-capstone-disclosures`.
- DAG `financial_lakehouse_pipeline` chạy Spark trên cluster `k3d-big-data-capstone` để xử lý PDF qua Bronze, Silver và Gold.
- Nessie quản lý catalog và snapshot; Parquet và metadata Iceberg nằm tại `big-data-capstone-lakehouse/warehouse/`.
- EDA và Power BI đọc các export của bảng Gold hiện có. Các bảng chất lượng OCR vẫn tồn tại riêng với dữ liệu tài chính; bộ chart hiện tại tập trung vào Gold tài chính.

## Grain và truy nguồn

`bronze.pdf_pages` giữ trang PDF. `silver.financial_statement_facts` giữ ô số và trạng thái chuẩn hóa. `gold.financial_metrics` giữ các fact được chọn; `gold.financial_health_features` giữ công ty/năm/scope/tiền tệ; `gold.financial_validations` giữ từng phép đối soát.

`source_uri`, `data_origin`, `source_sheet`, `source_cell` và vị trí hàng/cột xác định nguồn thực tế của mỗi fact. Không suy diễn nguồn Gold từ sơ đồ DAG. Các trường provenance, URI nguồn, export và snapshot đã tồn tại được giữ nguyên. `raw_document_uris` là liên kết PDF theo ticker, không xác nhận cùng kỳ hoặc số liệu giống nhau.

Header năm dùng fiscal_year; ngày 31/12 trong export là quy ước, cần lịch tài chính riêng cho doanh nghiệp có niên độ khác năm dương lịch. Các mã `source_<hash>` giữ nhãn nguồn chưa map taxonomy. Notes và plan không dùng để tính tỷ số actual.

## Vận hành bằng CLI

```sh
k3d cluster start big-data-capstone
kubectl --context k3d-big-data-capstone apply -f k8s/bronze/spark-driver-rbac.yaml
kubectl --context k3d-big-data-capstone apply -f k8s/bronze/airflow-kpo-rbac.yaml
kubectl --context k3d-big-data-capstone apply -f k8s/bronze/nessie.yaml
docker compose up -d airflow
```

Máy mới có thể tạo cluster bằng `k3d cluster create --config spark/k3d-cluster.yaml`. Trước khi chạy DAG, quản trị viên tạo Secret `bronze-runtime` trong namespace `big-data-capstone` gồm PG_HOST, PG_PORT, PG_DATABASE, PG_USER, PG_PASSWORD, MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY và NESSIE_URI. Endpoint phải truy cập được từ pod. Không commit Secret chứa giá trị thật.

Airflow dùng kubeconfig tại `.local/airflow-kube/config`, được mount read-only vào `/opt/airflow/.kube/config`. Tạo kubeconfig cho service account `airflow-kubernetes-operator` bằng cơ chế quản trị Kubernetes; token và CA được giữ ngoài Git. Dockerfile là định nghĩa build; image đã có trên máy không được xóa trong thao tác dọn repo.

## Kết quả và phạm vi xác minh

Số đếm tại `eda/data/structured_summary.json`; EDA tại `structured_eda_summary.json`. Mẫu kiểm tra lịch sử trong `gold_source_audit.json` so 200 ô tài sản/LNST năm 2025 của 100 ticker, và tính lại 3.763 tỷ số. Đây là mẫu kiểm tra, không xác minh toàn bộ nhãn thuyết minh/rủi ro.

Metadata hiện ghi nhận 55/100 ticker có liên kết PDF trong Bronze; các ticker khác vẫn có fact tài chính và mảng raw URI rỗng. Xung đột giá trị giữa các nguồn được ghi trong metadata lịch sử; phép đối soát passed không chứng minh mọi khoản mục đều đúng.

## Demo transform độc lập

DAG `financial_transform_demo` đọc các fact Silver 2024–2025 của FPT/HPG/VNM/ACB, chọn nguồn theo priority và vị trí, đối soát tài sản = nợ + vốn, tính lại 12 tỷ số (ngân hàng chỉ 5 chỉ số áp dụng) và MERGE vào `gold.financial_health_features` theo feature_id hiện có. Giữ source_uri và data_origin, cập nhật processing_run_id và processed_at của 4 bản ghi. Trước khi ghi, tỷ số phải khớp baseline trong dung sai 1e-8. Sau commit, số dòng Gold phải giữ nguyên và snapshot_id phải thay đổi. Lượt chạy không thu thập hoặc OCR lại tài liệu.

Spark demo mặc định chạy local[1] trong một pod Kubernetes để hạn chế RAM; cấu hình `mode=distributed` chạy driver và một executor. Hai DAG Spark dùng pool `lakehouse_spark` một slot; task submit DAG gốc chờ ứng dụng kết thúc để giữ slot. Pod demo được giữ ở trạng thái Succeeded để kiểm tra. Xem [hướng dẫn demo](DEMO_GUIDE.md), [số đo benchmark](benchmarks/transform_benchmark.json) và [báo cáo LaTeX](project_report.tex).
