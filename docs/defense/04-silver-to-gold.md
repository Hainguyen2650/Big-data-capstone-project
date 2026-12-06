# Thành viên 4 — Silver → Gold

## Trình bày trong 90 giây

Silver bàn giao các fact theo ô nguồn. Spark chọn tài liệu cho từng loại báo cáo và kỳ, xử lý trùng và xung đột, rồi ghép các khoản mục có cùng công ty, phạm vi, tiền tệ và kỳ tương thích. Sau khi đối soát, Spark tính tỷ số có điều kiện và ghi feature theo khóa nghiệp vụ ổn định.

## Lý thuyết và cách làm trong dự án

1. **Chọn phiên bản.** Ưu tiên nguồn rồi ngày công bố. Chọn tài liệu theo loại báo cáo và khoảng kỳ. Giữ nguyên ý nghĩa của báo cáo hợp nhất, riêng lẻ, actual, notes và kế hoạch. Nhiều quan sát trùng chỉ đóng góp một giá trị. Giá trị xung đột cùng mức ưu tiên được gắn cờ.
2. **Ghép đúng grain.** Dòng feature theo `ticker`, scope, tiền tệ và biên kỳ. Income và CFO có cùng ngày đầu/cuối kỳ; balance sheet ghép tại ngày kết thúc. `run_id` phục vụ truy vết, vì ba loại báo cáo có thể được nạp trong nhiều lượt.
3. **Đối soát.** So sánh tài sản với nợ cộng vốn chủ, tài sản ngắn hạn cộng dài hạn, tổng nguồn vốn và quan hệ doanh thu–giá vốn–lãi gộp khi đủ đầu vào và phù hợp ngành. Dung sai là `max(1 đơn vị tiền cơ sở, 0,01% × |expected|)`. Phân biệt `passed`, `failed`, `not_evaluable`, `not_applicable`.
4. **Tính tỷ số.** Current ratio cần nợ ngắn hạn dương, ROA/ROE dùng số dư bình quân đầu và cuối đúng kỳ, CFO/LNST chỉ diễn giải khi lợi nhuận dương. Ngân hàng dùng nhóm tỷ số phù hợp ngành; current/quick/cash ratio theo mẫu doanh nghiệp để trống.
5. **Ghi và tái xử lý.** MERGE theo khóa nghiệp vụ. Khi điều chỉnh số dư năm trước, tính lại kỳ phụ thuộc. Lưu phiên bản rules, lý do chất lượng và các `input_fact_ids` với những dòng được tái tính bằng rules mới.

Gold có 5 bảng. `financial_metrics` là fact chi tiết, `financial_health_features` là bảng rộng theo công ty/kỳ, `financial_validations` ghi từng phép đối soát. `document_quality` và `extraction_profile_by_period` theo dõi chất lượng trích xuất, có phạm vi khác với chỉ số tài chính.

## Ví dụ thật — FPT hợp nhất năm 2025

| Đầu vào đã chọn từ Silver | Tỷ VND |
|---|---:|
| Tài sản ngắn hạn | 58.137,438 |
| Nợ ngắn hạn | 41.524,929 |
| Tồn kho | 2.193,770 |
| Tiền và tương đương tiền | 10.522,106 |

Ba phép tính từ các fact này cho current ratio **1,40006112**, quick ratio **1,34723093** và cash ratio **0,25339251**. Đầu vào tiền tệ trong bảng ví dụ đã làm tròn để dễ đọc; phép tính dùng Decimal trước khi làm tròn. Feature FPT có 12 tỷ số và trạng thái kế toán `partial`, vì còn phép kiểm thiếu đầu vào. [Bản ghi và fact IDs](../DATA_AND_OPERATIONS.md#ví-dụ-tính-feature-fpt-2025).

## Câu hỏi có thể gặp

| Câu hỏi | Ý trả lời |
|---|---|
| Vì sao không join theo ticker và năm? | Cùng năm có thể có nhiều khoảng kỳ, phạm vi và phiên bản. Ghép sai tạo tỷ số giữa hai bộ số liệu khác nhau. |
| Vì sao pivot sau chọn và khử trùng? | Một concept có nhiều quan sát. Cần giải quyết phiên bản, trùng và xung đột trước khi chuyển thành một cột đầu vào. |
| Thiếu giá vốn hoặc vốn chủ âm thì sao? | Thiếu giá vốn làm phép đối soát lãi gộp không đánh giá được; vốn chủ không dương chặn tỷ số dùng vốn chủ làm mẫu số theo rule. |
| Passed và partial khác gì? | Passed của một check cho biết đối chiếu cụ thể khớp. Partial ở feature cho biết tập kiểm tra chưa đánh giá được đầy đủ. |
| ROA của năm đầu trống thì sao? | Có thể thiếu tổng tài sản đầu kỳ. Dùng null và giải thích độ phủ, không thay bằng 0 hay tự lấy dòng gần nhất. |
| Chạy lại có tạo hai dòng Gold? | Khóa business grain ổn định giúp MERGE cập nhật bản ghi. Snapshot mới phản ánh lượt ghi, ngay cả khi số dòng giữ nguyên. |
| 990 dòng đều qua rules mới? | Lượt kiểm chứng giới hạn tái tính bốn feature năm 2025. Tập 990 dòng còn giữ kết quả lịch sử của các lượt trước. |

Tham chiếu triển khai. [Gold rules](../../spark/financial_gold.py), [Số liệu kiểm kê](../data_inventory.json).
