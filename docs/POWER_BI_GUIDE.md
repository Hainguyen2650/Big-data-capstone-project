# Hướng dẫn dựng báo cáo Power BI

## 1. Dữ liệu và cập nhật

Chạy lượt ETL thành công, tải snapshot và chạy `python eda/structured_gold_eda.py` như README. Các file nằm trong `eda/data/`:

| File | Tên query gợi ý | Grain |
|---|---|---|
| `gold_health_features.csv` | Health | ticker / năm / scope / tiền tệ |
| `gold_validations.csv` | Validations | phép kiểm tra / kỳ / nguồn |
| `dim_company.csv` | Company | ticker, tên, ngành |
| `gold_facts.csv.gz` | Facts | fact khoản mục / năm / statement |
| `gold_coverage_by_year.csv` | Coverage | năm |

CSV health và validations có thể mở trực tiếp. Fact export lớn được tải từ MinIO bằng `spark/download_structured_results.py`; không có sẵn trong clone Git. Không mở file Parquet lẻ trong warehouse để ghép thủ công: Iceberg có snapshot và delete files cần được Spark/catalog giải nghĩa.

## 2. Import và định dạng

Power BI Desktop → Get data → Text/CSV → chọn file → Transform Data. Encoding UTF-8, delimiter dấu phẩy; với số thập phân dấu chấm dùng Change Type → Using Locale → Decimal Number → English (United States). Không thay null bằng 0.

Tạo parameter Text `DataDir` (ví dụ `D:\Big-data-capstone-project\eda\data\`). Với Facts, tạo Blank Query → Advanced Editor:

```powerquery
let
    Raw = File.Contents(DataDir & "gold_facts.csv.gz"),
    Unpacked = Binary.Decompress(Raw, Compression.GZip),
    CSV = Csv.Document(Unpacked, [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
    Headers = Table.PromoteHeaders(CSV, [PromoteAllScalars=true]),
    Types = Table.TransformColumnTypes(Headers, {
        {"ticker", type text}, {"fiscal_year", Int64.Type},
        {"reporting_period_end", type date}, {"normalized_value", type number},
        {"parsed_value", type number}, {"page_number", Int64.Type},
        {"row_index", Int64.Type}, {"value_column_index", Int64.Type}
    }, "en-US")
in
    Types
```

Health: `year`, `fiscal_year`, `feature_coverage`, `applicable_feature_count` là Whole Number; `reporting_period_end` là Date; monetary inputs và ratios là Decimal Number. Tên, ticker, scope, source_uri là Text. Không dùng Fixed decimal cho tỷ số vì có thể mất chữ số. Power BI dùng độ chính xác hữu hạn; fact tiền lớn cần so với số Decimal trong Iceberg nếu cần đối soát đến từng đồng.

Validations: actual/expected/difference/tolerance là Decimal Number, ngày là Date. Thêm cột Year = Date.Year([reporting_period_end]).

Validations có ticker riêng trong export hiện tại. Dùng cột này để liên kết Company; không merge theo source_uri vì một workbook có thể chứa nhiều công ty.

## 3. Mô hình sao

Tạo Year table chứa union năm của Health và Facts (một số notes có năm cũ hơn 2016); tạo Date table chỉ nếu cần phân tích theo ngày. Ví dụ DAX: `Year = DISTINCT(UNION(SELECTCOLUMNS(Health, "year", Health[year]), SELECTCOLUMNS(Facts, "year", Facts[fiscal_year])))`. Với dataset annual, Year đủ dùng và tránh người xem tưởng có dữ liệu theo tháng.

Các relationship đều một chiều từ dimension sang fact:

- Company[ticker] 1:* Health[ticker]
- Company[ticker] 1:* Facts[ticker]
- Company[ticker] 1:* Validations[ticker]
- Year[year] 1:* Health[year]
- Year[year] 1:* Facts[fiscal_year]
- Year[year] 1:* Validations[Year]

Không tạo relationship giữa Health và Facts theo ticker đơn lẻ; nó là many-to-many và dễ nhân bản kết quả. Company không chứa ticker trùng. Nếu Facts có nhiều source/statement, slicer metric phải chọn riêng đúng chỉ tiêu. `notes` và `plan` cần lọc riêng khỏi báo cáo actual.

## 4. Measures DAX

Đặt các cột ratio trong Health thành **Don't summarize**. Measures cho trang chi tiết chỉ trả giá trị khi đang lọc đúng một bản ghi:

```dax
Companies = DISTINCTCOUNT(Health[ticker])
Issuer Years = COUNTROWS(Health)
Current Ratio = IF(COUNTROWS(Health) = 1, SELECTEDVALUE(Health[current_ratio]))
ROA = IF(COUNTROWS(Health) = 1, SELECTEDVALUE(Health[roa_average_assets]))
ROE = IF(COUNTROWS(Health) = 1, SELECTEDVALUE(Health[roe_average_equity]))
Net Margin = IF(COUNTROWS(Health) = 1, SELECTEDVALUE(Health[net_margin]))
Debt Assets = IF(COUNTROWS(Health) = 1, SELECTEDVALUE(Health[liabilities_to_assets]))
CFO PAT = IF(COUNTROWS(Health) = 1, SELECTEDVALUE(Health[operating_cashflow_to_net_income]))
Assets Billion = DIVIDE(SUM(Health[total_assets]), 1000000000)
Profit Billion = DIVIDE(SUM(Health[profit_after_tax]), 1000000000)
Applicable Coverage = DIVIDE(SUM(Health[feature_coverage]), SUM(Health[applicable_feature_count]))
Median ROA = MEDIAN(Health[roa_average_assets])
Median Debt Assets = MEDIAN(Health[liabilities_to_assets])
Checks Passed = CALCULATE(COUNTROWS(Validations), Validations[validation_status] = "passed")
Checks Failed = CALCULATE(COUNTROWS(Validations), Validations[validation_status] = "failed")
Checks Missing = CALCULATE(COUNTROWS(Validations), Validations[validation_status] = "not_evaluable")
```

Assets Billion/Profit Billion có thể cộng giữa công ty trong cùng năm; không đọc tổng across years là tài sản hiện tại hoặc lợi nhuận một năm. Gắn Year slicer single select ở trang tổng quan. Không tính median ngân hàng và sản xuất chung nếu muốn benchmark ngành. Tỷ số YoY lợi nhuận trong export có mẫu số trị tuyệt đối để xử lý lỗ năm trước; trường hợp đổi dấu cần đọc số tiền gốc trước khi kết luận tăng trưởng tốt/xấu.

Tạo Fact Amount để hiển thị **một metric** khi đã chọn ticker, năm, scope, statement:

```dax
Fact Amount = IF(
    HASONEVALUE(Facts[canonical_metric]) &&
    HASONEVALUE(Facts[ticker]) && HASONEVALUE(Facts[fiscal_year]) &&
    HASONEVALUE(Facts[statement_type]) && HASONEVALUE(Facts[reporting_scope]),
    SELECTEDVALUE(Facts[normalized_value])
)
```

Không SUM toàn bộ normalized_value: trong đó có tài sản, nợ, tổng và các khoản con, thuyết minh và đơn vị phi tiền tệ. Các mã `source_...` giữ nhãn nguồn, chưa phải taxonomy cốt lõi tương đương giữa công ty.

## 5. Các trang báo cáo

**Overview:** slicer Year (single select), Sector, Scope; cards số công ty, độ phủ áp dụng, số check lệch/thiếu; bar số công ty theo ngành; line median ROA/ROE theo năm; scatter nợ/tài sản vs ROA, details ticker, size total_assets. Tooltip có tên công ty, coverage và accounting_status.

**Company detail:** ticker single select + year single select; cards tài sản, vốn, LNST, CFO; current/quick/cash, debt ratios và profitability; line 10 năm về tài sản/LNST và ROA/ROE. Với ngân hàng, ẩn card current/quick/cash hoặc để blank kèm giải thích áp dụng; dùng debt/assets và ROA/ROE. Dùng visual interactions để biểu đồ chuỗi năm không bị year slicer cắt còn một điểm nếu muốn xem toàn lịch sử.

**Fact explorer:** matrix row statement → canonical_label/account_label; columns year; values Fact Amount. Thêm bảng provenance: ticker, year, source_sheet, source_cell, unit, raw_value, normalized_value, source_uri. Lọc notes/plan riêng. Bật drill-through theo ticker.

**Quality:** matrix ticker × year với conditional formatting coverage; bảng validation_rule/status/difference/tolerance; bảng metric thiếu; tách missing khỏi failed. Kèm số fact mapped taxonomy và source-label-only từ EDA. Một check passed không chứng minh mọi fact khác trong tài liệu đều đúng.

## 6. Kiểm tra trước khi trình bày

- Đối chiếu số ticker, issuer-year, fact với `structured_summary.json` của cùng lượt.
- Company ticker unique; Health unique theo ticker/năm/scope/currency; ticker của validation không bị thiếu.
- Chọn một ticker/năm, so total_assets, LNST và tỷ số với CSV; không format phần trăm bằng cách nhân 100 thêm lần nữa.
- Đổi ticker/năm và chắc slicer truyền vào tất cả visual; tránh automatic relationship gây hai đường filter.
- Year không có đầu vào năm trước thì ROA/ROE có thể blank; số ngân hàng blank current ratio là đúng thiết kế.
- Giữ outlier trong model; có thể dùng slicer/giới hạn trục để xem, không xóa số nguồn.
- Refresh sau mỗi lượt export; lưu `.pbix` tại máy cá nhân. Publishing online và gateway không cần cho bài trình bày local.

## Tham khảo chính thức

[Text/CSV connector](https://learn.microsoft.com/en-us/power-query/connectors/text-csv), [Csv.Document](https://learn.microsoft.com/en-us/powerquery-m/csv-document) và [Binary.Decompress](https://learn.microsoft.com/en-us/powerquery-m/binary-decompress) mô tả cách nhập dữ liệu và giải nén gzip. [Relationships trong Power BI Desktop](https://learn.microsoft.com/en-us/power-bi/transform-model/desktop-create-and-manage-relationships) giải thích cardinality và hướng lọc. Các measures ở trên sử dụng đúng tên cột CSV dự án; cấu hình dashboard là đề xuất cho bộ dữ liệu này.
