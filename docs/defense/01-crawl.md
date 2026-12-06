# Thành viên 1 — Crawl công bố từ SSC

## Trình bày trong 60–90 giây

Collector Airflow đọc trang công bố của SSC, lọc các dòng báo cáo tài chính, tải PDF và đưa vào MinIO. PostgreSQL giữ manifest để Spark biết tài liệu thuộc công bố nào, của công ty nào và nằm ở đâu. Khi SSC gián đoạn, Spark vẫn xử lý được những PDF đã lưu.

## Lý thuyết và cách làm trong dự án

1. **Discovery** tìm công bố. SSC dùng Oracle ADF, bảng và thao tác tải được dựng trong phiên trình duyệt. Playwright mở Chromium, đợi nút tải và đi qua các trang kết quả. Collector lọc từ khóa BCTC và giữ vị trí dòng gốc để khớp đúng nút tải sau khi lọc.
2. **Acquisition** lấy file. Luồng tôn trọng giới hạn ngày và số lượt tải. File mới được lưu tạm, kiểm tra chữ ký `%PDF-`, giới hạn 50 MiB và tính SHA-256. Chữ ký giúp phát hiện phản hồi HTML hoặc file sai định dạng. Spark vẫn phải mở được PDF để trích xuất.
3. **Registration** lưu file và metadata. MinIO giữ byte PDF; PostgreSQL giữ ticker nếu nhận ra, tiêu đề, ngày công bố, `disclosure_id`, object URI, kích thước và checksum. Sau mỗi trang listing, collector lưu các bản ghi đã thu được. Nếu lần sau manifest có URI đã lưu, collector tái sử dụng tham chiếu đó.
4. **Recovery** giữ tiến độ qua lần chạy. Airflow cho collector hai lần retry, cách nhau năm phút. Mất kết nối hoặc cấu trúc trang đổi vẫn có thể làm lượt mới thất bại. Manifest và object đã lưu cho phép xử lý độc lập với website.

## Ví dụ để giải thích

Trang 19 của một PDF BRR đã xuất hiện trong inventory. Chuỗi truy nguồn bắt đầu từ công bố BRR, tiếp theo là URI có tiền tố `s3://big-data-capstone-disclosures/ssc/BRR/`, rồi tới trang 19 trong Bronze. Ngày công bố thuộc metadata của tài liệu. Kỳ `Q2/2026` được hiểu từ nội dung báo cáo ở Silver. [Inventory, mục `bronze_page_example`](../data_inventory.json).

Một công bố có thể tham chiếu nhiều object. `disclosure_id` nhận diện công bố, SHA-256 nhận diện byte nội dung. Hai bản sao có thể giống checksum dù xuất hiện ở hai công bố khác nhau.

## Câu hỏi có thể gặp

| Câu hỏi | Ý trả lời |
|---|---|
| Vì sao dùng Playwright? | SSC dùng bảng render và thao tác tải theo dòng Oracle ADF. Trình duyệt thực thi luồng đó và bắt sự kiện tải. |
| Vì sao giữ PostgreSQL khi MinIO đã có file? | Manifest cung cấp metadata, URI và trạng thái để chọn việc và truy nguồn. Object store giữ nội dung nhị phân. |
| Crawl lại có tải tất cả từ đầu? | Collector upsert theo `disclosure_id` và tái sử dụng URI đã đăng ký. Phần còn thiếu có thể tải lại. |
| Tải xong nhưng DB chưa commit thì sao? | Hai hệ thống commit riêng. Có thể còn object chưa đăng ký, lần sau kiểm tra manifest và lưu lại theo định danh ổn định. |
| PDF hợp lệ đồng nghĩa số liệu dùng được? | Kiểm tra crawl chỉ xác nhận đầu vào file. OCR, diễn giải bảng và đối soát thuộc các bước sau. |
| Có bao nhiêu dữ liệu nguồn? | Inventory ngày 06/12/2026 có 2.460 PDF, khoảng 21,68 GB. Số tài liệu đã thành dòng Bronze được báo cáo riêng. |

Mã để tra khi chuẩn bị. [Collector DAG](../../airflow/dags/collect_financial_disclosures.py), [SSC crawler](../../airflow/dags/disclosure_sources.py), [MinIO upload](../../airflow/dags/minio_storage.py).
