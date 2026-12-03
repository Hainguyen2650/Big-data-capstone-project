# EDA của dự án

`01_lakehouse_quality_eda.ipynb` theo dõi snapshot PDF/OCR, có thời gian xuất riêng. `02_structured_gold_financial_health.ipynb` phân tích dataset Gold tài chính hiện tại: độ phủ công ty/năm, phân phối tỷ số, benchmark ngành, dữ liệu thiếu và đối soát kế toán.

Sau khi lượt ETL thành công, tải export theo README rồi chạy:

```powershell
pip install -r eda/requirements.txt
python eda/structured_gold_eda.py
```

Các CSV Health, Validations và Company đủ dựng dashboard. Gzip fact tải từ MinIO và được giữ ngoài Git. Notebook chạy được từ CSV khi JSON runtime chưa có. Biểu đồ phân phối clip p1/p99 chỉ để hiển thị; CSV giữ nguyên giá trị nguồn.

`source_<hash>` giữ nhãn nguồn, không biểu thị đã map taxonomy. Tỷ số không áp dụng ngân hàng khác tỷ số thiếu dữ liệu. ROA/ROE cần hai năm liên tiếp. Các kết quả đối soát chỉ xác nhận phương trình được kiểm tra, không xác minh mọi fact của tài liệu.

Chi tiết nguồn và cách vận hành: `docs/ACTUAL_ARCHITECTURE.md`. Hướng dẫn dashboard: `docs/POWER_BI_GUIDE.md`.
