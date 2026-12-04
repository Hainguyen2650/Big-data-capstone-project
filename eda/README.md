# EDA tài chính

`02_structured_gold_financial_health.ipynb` phân tích Gold theo công ty/năm, độ phủ chỉ số, phân phối, ngành và đối soát kế toán. Các bảng thống kê được tính trong bộ nhớ, không xuất thành nhiều file feature phụ.

Mở `02_structured_gold_financial_health.ipynb` và chọn **Run All** để phân tích dữ liệu, tạo lại 11 chart tài chính trong `output/`. Toàn bộ mã xử lý nằm trong notebook. Cài thư viện bằng `pip install -r eda/requirements.txt`. Đầu vào chính là `data/gold_health_features.csv`, `gold_validations.csv` và metadata `structured_summary.json`. Power BI dùng thêm `dim_company.csv`; file fact đầy đủ là `gold_facts.csv.gz` tải từ MinIO.

Các chart PDF/OCR, synthetic và notebook chất lượng cũ đã được bỏ. JSON nguồn trùng với CSV và các CSV thống kê phụ không còn được sinh ra. Metadata kiểm chứng và lịch sử vẫn được giữ.

Clip p1/p99 chỉ áp dụng khi vẽ biểu đồ; không sửa số gốc. Null khác 0; ngân hàng có tập chỉ số áp dụng riêng. Xem `docs/POWER_BI_GUIDE.md` và `docs/ACTUAL_ARCHITECTURE.md` khi diễn giải kết quả.
