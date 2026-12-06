# Thành viên 5 — Phân tích sức khỏe tài chính

## Trình bày trong 90 giây

Phân tích dùng `gold.financial_health_features` để đọc chỉ số theo công ty và kỳ, rồi đối chiếu `financial_validations` và các fact nguồn khi cần. Trước khi đọc biểu đồ, cố định kỳ, phạm vi và tiền tệ; kiểm tra độ phủ theo năm và ngành. Một tỷ số được đặt cạnh lịch sử công ty, các công ty cùng ngành và trạng thái chất lượng dữ liệu.

## Lý thuyết và cách đọc bộ dữ liệu

| Nhóm chỉ số | Cách đọc | Câu hỏi phân tích |
|---|---|---|
| Thanh khoản | Current ratio dùng toàn bộ tài sản ngắn hạn; quick ratio loại tồn kho | Công ty dựa vào tồn kho ở mức nào? |
| Cơ cấu vốn | Nợ phải trả/tài sản đo phần tài sản tài trợ bởi nghĩa vụ | Mức này thay đổi thế nào theo năm và so với ngành? |
| Sinh lời | Net margin theo doanh thu, ROA/ROE theo số dư bình quân | Tỷ lệ cao đến từ hiệu quả, cơ cấu tài sản hay vốn chủ nhỏ? |
| Dòng tiền | CFO/LNST đo quan hệ giữa dòng tiền hoạt động và lợi nhuận dương | Lợi nhuận đi cùng bao nhiêu dòng tiền hoạt động? |
| Tăng trưởng | YoY dùng cùng khoảng kỳ của năm trước | Xu hướng có ổn định và hai kỳ có thật sự tương đương? |

Khi phân tích nhóm, tính trung vị của các tỷ số hợp lệ và hiện số công ty trong mẫu. Các ratio khác null chỉ nên so trong phạm vi áp dụng. Xem cả tử và mẫu khi có outlier. Phân biệt coverage của feature với chất lượng OCR và với độ đầy đủ của thị trường. Tập feature kiểm kê có **100 ticker, 990 dòng công ty/kỳ, giai đoạn 2016–2025**.

## Ví dụ để giải thích trên biểu đồ

- **HPG 2025:** current ratio **1,10×**, quick ratio **0,54×**. Khi loại tồn kho, tài sản ngắn hạn dùng trong phép tính còn tương đương khoảng 54% nợ ngắn hạn. Đây là điểm cần xem thêm vòng quay tồn kho, khoản phải thu và kỳ hạn nợ.
- **VNM 2025:** quick ratio **1,59×**, ROA **17,37%**, trong khi LNST giảm khoảng **0,42% YoY**. Hiệu suất sinh lời và tốc độ tăng trưởng trả lời hai câu hỏi riêng.
- **ACB 2025:** ROA **1,65%**, ROE **17,56%**, nợ phải trả/tài sản **90,79%**. So sánh cùng nhóm ngân hàng vì tiền gửi và cấu trúc tài trợ ảnh hưởng tỷ lệ này. Các cột current và quick để trống theo phạm vi áp dụng.
- **Dòng tiền năm 2025:** 31/100 công ty trong tập hiện có CFO âm, trong đó 22 công ty thuộc nhóm Tài chính. Cần đọc dòng tiền theo ngành, kỳ và hoạt động thực tế rồi mới diễn giải. [Ví dụ Gold](../data_inventory.json), [Kết quả phân tích cohort](../../powerbi/README.md).

## Câu hỏi có thể gặp

| Câu hỏi | Ý trả lời |
|---|---|
| Vì sao không cộng ROA các công ty? | Tổng các tỷ số thiếu mẫu số kinh tế chung. Trung vị mô tả công ty điển hình. Tỷ lệ tổng hợp có trọng số cần định nghĩa rõ và dùng tổng tử/mẫu phù hợp. |
| Null có bỏ để lấy trung vị không? | Có, chỉ dùng tỷ số hợp lệ. Báo số quan sát hợp lệ và giải thích trường hợp thiếu hoặc không áp dụng. |
| CFO âm có kết luận công ty yếu? | Cần xem theo ngành, nguồn gốc biến động và lịch sử. CFO có thể âm do biến động vốn lưu động trong một kỳ. |
| Vì sao không so current ratio ACB với HPG? | Bảng cân đối và cấu trúc nợ của ngân hàng có đặc thù; bộ chỉ số thanh khoản doanh nghiệp không áp dụng cho dòng ACB. |
| Có thể gọi 100 công ty là đại diện toàn thị trường? | Đây là tập hiện có của dự án. Cần thiết kế mẫu và kiểm tra độ bao phủ thị trường mới suy rộng được. |
| Biểu đồ đẹp nhưng một fact sai làm gì? | Truy feature về fact và nguồn, kiểm tra phạm vi/kỳ/đơn vị, xem đối soát, sửa quy tắc hoặc đầu vào rồi chạy lại và so snapshot. |

Có thể mở phần phân tích từ [notebook EDA](../../eda/02_structured_gold_financial_health.ipynb) và đọc [hướng dẫn dữ liệu](../DATA_AND_OPERATIONS.md) trước buổi bảo vệ.
