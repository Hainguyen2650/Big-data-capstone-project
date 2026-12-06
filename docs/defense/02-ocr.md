# Thành viên 2 — OCR và trích xuất Bronze

## Trình bày trong 60–90 giây

Spark mở PDF từ MinIO và quyết định cách đọc cho từng trang. Trang có lớp text đủ dài dùng PyMuPDF. Trang thiếu text được render ảnh, đưa vào PaddleOCR để nhận chữ và PP-Structure để phát hiện bảng. Bronze lưu quan sát theo trang để Silver có thể diễn giải lại khi quy tắc thay đổi.

## Lý thuyết và cách làm trong dự án

| Bước | Cách triển khai | Kết quả bàn giao |
|---|---|---|
| Chọn tài liệu | Đọc manifest và áp giới hạn số file, byte; ledger giữ trạng thái theo tài liệu | URI PDF, ticker và định danh nguồn |
| Kiểm tra lớp chữ | PyMuPDF đọc text đã trim. Ngưỡng 50 ký tự là heuristic theo trang | Text gốc, tọa độ các span, bảng nếu tìm thấy |
| Xử lý trang scan | Render ảnh mặc định 100 dpi; PaddleOCR tiếng Việt nhận chữ, PP-Structure tìm bảng và trả HTML | Text, box, confidence, hàng và ô được tách từ HTML |
| Chuẩn hóa vị trí | Chuyển box từ pixel sang PDF points, giữ thứ tự block và chỉ số bảng | Cùng hệ tọa độ để truy lại trang gốc |
| Lưu Bronze | Spark xử lý một PDF trong một job, MERGE các trang rồi cập nhật ledger | Một dòng Iceberg cho mỗi trang; có method và trạng thái bảng |

Model OCR được khởi tạo khi worker gặp trang đầu tiên cần OCR. Container dùng CPU. Một tài liệu vẫn phải được đọc và xử lý trong giới hạn bộ nhớ của worker. Commit theo PDF giới hạn phạm vi phải chạy lại khi lỗi.

## Ví dụ để giải thích

- **Dữ liệu thật:** BRR trang 19 có `extraction_method=pymupdf_text_layer`, một bảng lồng nhau, và block chữ có confidence `null` vì đến từ lớp chữ PDF. Sau khi bung cấu trúc, Silver ghi nhận 92 block và 4 hàng bảng trên trang này. [Inventory](../data_inventory.json).
- **Minh họa OCR:** Trang scan có 12 ký tự lớp chữ. Worker render ở 100 dpi. Nếu góc trái của box OCR là `(200, 100)` pixel, khi chia cho `100/72` nó thành `(144, 72)` PDF points. Silver dùng vị trí cùng nội dung và header để diễn giải ô.
- **Khi mất một cột:** OCR có thể nhận đúng `500` nhưng đặt sai cột năm. Bronze giữ dữ liệu quan sát và vị trí. Silver kiểm tra hình dạng bảng và có thể loại dòng khỏi tập fact dùng tính chỉ số.

## Câu hỏi có thể gặp

| Câu hỏi | Ý trả lời |
|---|---|
| PDF có cả text và scan xử lý sao? | Quyết định theo từng trang. Trang nhiều chữ nhưng bảng là ảnh có thể bị bỏ sót bảng với ngưỡng hiện tại. |
| PaddleOCR và PP-Structure khác nhau ở đâu? | PaddleOCR nhận chữ và vị trí. PP-Structure xử lý vùng bố cục/bảng, trả cấu trúc để tách hàng ô. |
| Confidence cao có tin số được ngay? | Confidence thuộc nhận dạng text. Kỳ, đơn vị, vị trí ô và ý nghĩa tài chính cần được xác định riêng. |
| Tăng DPI có luôn tốt hơn? | Tăng DPI có thể giúp chữ nhỏ và làm tăng số pixel, RAM và thời gian. Phải đánh giá trên nhóm trang cụ thể. |
| Lỗi PDF thứ ba thì sao? | Hai PDF đã commit vẫn đọc được. Tài liệu lỗi chạy lại ở cấp PDF; chưa checkpoint theo cụm trang. |
| Vì sao 615 tài liệu thành 23.543 bản ghi? | JSON kết quả có thể gom theo tài liệu. Grain của bảng Bronze là trang. Tổng Bronze là 619 URI, 23.549 trang tính cả bốn tài liệu nhỏ khác. |

Tham chiếu triển khai. [Spark extractor](../../spark/bronze_extract.py), [Vận hành và retry](../DATA_AND_OPERATIONS.md).
