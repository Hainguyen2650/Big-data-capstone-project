# Thành viên 3 — Bronze → Silver

## Trình bày trong 90 giây

Bronze giữ một trang PDF cùng chữ, bảng, tọa độ và metadata. Spark làm sạch trang, bung nội dung thành các block và hàng bảng. Sau đó Spark xác định loại báo cáo, ghép lại header cho các trang tiếp theo, nhận diện cột số và chuyển mỗi ô giá trị thành một fact có kỳ, đơn vị, khoản mục và vị trí nguồn. Fact thiếu ngữ cảnh được gắn trạng thái để Gold lọc theo quy tắc.

## Bốn bảng đầu ra và cách nối

| Bảng | Một dòng là gì? | Cách truy nguồn |
|---|---|---|
| `silver.pdf_pages` | Trang đã chuẩn hóa text và thông tin chất lượng | `page_extract_id` chung với Bronze |
| `silver.text_blocks` | Một block/span chữ đã chuẩn hóa | `page_extract_id`, `block_id`, thứ tự và tọa độ |
| `silver.table_rows` | Một hàng có mảng `cells` | `page_extract_id`, `row_id`, chỉ số bảng và hàng |
| `silver.financial_statement_facts` | Một ô giá trị được diễn giải | `fact_id`, URI, trang, bảng, hàng và cột giá trị |

Một trang tạo nhiều block và nhiều hàng bảng. Một hàng có thể tạo nhiều fact vì có nhiều kỳ. Các khóa trên phục vụ lineage trong Spark. Iceberg lưu chúng dưới dạng cột dữ liệu, với các bảng lưu trên Parquet và đọc theo snapshot.

## Ví dụ JSON thật — BRR, trang 19

- [Bronze JSON, trích từ bản ghi kiểm kê](examples/brr_bronze_page.json)
- [Silver JSON, gồm các bản ghi trang, block và hàng](examples/brr_silver_records.json)

Mở hai file cạnh nhau và tìm `page_extract_id` bắt đầu `cdb8bdc0324f8790`. Bronze ghi một bảng lồng nhau. Các bản ghi Silver cùng trang có 92 block, 4 hàng bảng. Hai JSON là trích đoạn từ inventory để trình bày tại buổi bảo vệ. File Bronze chỉ chứa các trường đã được lưu trong ví dụ kiểm kê; file Silver cho thấy các hàng thực tế, gồm header và dòng `Sales quantity`.

Đi theo hàng `Sales quantity`: `1873` và `1625` đi với `tons` và hai kỳ quý II. `248` là chênh lệch và `15.3%` là tỷ lệ thay đổi. Hai ô sau không phải cột kỳ. Đây là bảng giải trình. Ví dụ minh chứng cách tách cấu trúc và nhận biết vai trò cột, không dùng để suy ra fact doanh thu từ số lượng bán. [Inventory gốc](../data_inventory.json).

## Ví dụ JSON minh họa — một bảng thiếu header ở trang tiếp theo

Trang 8 ghi `Đơn vị: triệu VND`, thuộc bảng cân đối kế toán hợp nhất và có header `Chỉ tiêu | 31/12/2025 | 31/12/2024`. Trang 9 tiếp tục cùng phần, có ba cột và mở đầu bằng hàng sau:

```json
{
  "page_number": 9,
  "tables": [{"table_index": 0, "rows": [["Tài sản ngắn hạn", "500", "400"]]}]
}
```

Ở Silver, phép bung bảng tạo một hàng với mảng `cells` như trên. Khi header phù hợp được kế thừa, phép unpivot tạo hai fact, minh họa bằng các trường rút gọn:

```json
[
  {"page_number": 9, "table_index": 0, "row_index": 0, "value_column_index": 1,
   "canonical_metric": "current_assets", "raw_value": "500", "parsed_value": 500,
   "normalized_value": 500000000, "currency": "VND", "reporting_scope": "consolidated",
   "reporting_period_end": "2025-12-31"},
  {"page_number": 9, "table_index": 0, "row_index": 0, "value_column_index": 2,
   "canonical_metric": "current_assets", "raw_value": "400", "parsed_value": 400,
   "normalized_value": 400000000, "currency": "VND", "reporting_scope": "consolidated",
   "reporting_period_end": "2024-12-31"}
]
```

Số tiền là số dư **tại ngày** trên header. Nếu trang 9 chuyển sang báo cáo kết quả kinh doanh hoặc mất một cột, dừng kế thừa. Nếu có header mới thì lấy header tại bảng mới. Các số của ví dụ minh họa chỉ để diễn giải quy tắc, không thuộc dữ liệu dự án.

## Lý thuyết của các phép transform

1. **Chuẩn hóa cấu trúc:** làm sạch text, chuẩn hóa metadata và làm phẳng array qua `explode`. Tọa độ, chỉ số trang và nhãn gốc được giữ để so lại nguồn.
2. **Khôi phục ngữ cảnh:** nhận loại báo cáo, phạm vi hợp nhất/riêng, đơn vị và vai trò header. Spark dùng cửa sổ chỉ nhìn về trước trong cùng URI tài liệu, đoạn báo cáo, loại báo cáo và số cột.
3. **Chuyển hàng thành fact:** chỉ unpivot các cột giá trị phù hợp. Giữ `raw_value`, parse số, sau đó nhân hệ số đơn vị bằng Decimal. `500` triệu → `500000000` VND. Dấu ngoặc có thể biểu thị âm. Ô trống giữ null. Rule diễn giải dấu gạch thành 0 có cờ `inferred_zero_dash`.
4. **Ánh xạ taxonomy:** chuẩn hóa nhãn rồi tra alias theo loại báo cáo. Giữ nhãn gốc để review. Tài sản và nợ là số dư tại ngày. Lợi nhuận và CFO phải giữ khoảng kỳ, phân biệt quý riêng và lũy kế.
5. **Xét chất lượng và ghi:** fact đủ ngữ cảnh là ứng viên chuẩn hóa. Fact mơ hồ giữ lý do `needs_review`. Dòng thiếu header có thể bị loại khỏi ứng viên bảng tài chính. Cùng khóa nguồn thì MERGE cập nhật bản ghi khi chạy lại.

## Câu hỏi có thể gặp

| Câu hỏi | Ý trả lời |
|---|---|
| Vì sao cần bảng `table_rows` và `financial_statement_facts`? | Một bảng lưu cấu trúc hàng theo nguồn, một bảng định nghĩa từng ô tiền/số theo kỳ. Có thể áp lại rules mà vẫn truy về hàng gốc. |
| Nếu báo cáo chỉ ghi header một lần? | Dùng header gần nhất ở phía trước trong cùng đoạn báo cáo, cùng loại và số cột. Đổi đoạn hoặc lệch layout thì không suy vị trí số. |
| Hai cột năm xuất hiện trong cùng hàng xử lý sao? | Unpivot thành hai fact có chỉ số cột và kỳ riêng. Dòng cùng nhãn chưa đủ để cộng hai số. |
| Ngày công bố có dùng làm năm tài chính được không? | Đó là hai loại thời gian. Kỳ tài chính lấy từ header và ngữ cảnh báo cáo. |
| Vì sao dùng Decimal? | Biểu diễn số tiền và hệ số chuẩn hóa với độ chính xác thập phân. Giữ text gốc để so khi parse sai hoặc thiếu đơn vị. |
| Nhãn đúng nhưng cột kỳ không xác định? | Vẫn có thể giữ ô nguồn và lý do cần review. Gold loại khỏi tập đầu vào dùng tính chỉ số cho kỳ cụ thể. |
| Giải thích vì sao BRR và FPT là hai ví dụ khác nhau? | BRR minh chứng lineage trích xuất PDF. FPT 2025 minh chứng tính feature từ các fact Silver đã có. Không có khóa nào nối trang BRR với feature FPT. |
| Nếu transform lỗi sau khi ghi một bảng? | Iceberg commit từng bảng. Rerun đọc lại Bronze đã commit và MERGE theo khóa ổn định; theo dõi trạng thái toàn lượt trước khi phân tích. |

Nguồn kỹ thuật. [Transform cấu trúc](../../spark/transform_lakehouse.py), [Rules ngữ nghĩa](../../spark/financial_semantics.py), [Taxonomy](../../spark/financial_account_taxonomy.csv).
