# Lakehouse phân tích sức khỏe tài chính doanh nghiệp niêm yết

Dự án xây dựng kho dữ liệu tài chính trên MinIO, Apache Iceberg và Nessie. Airflow điều phối, Spark chuẩn hóa dữ liệu và kiểm soát chất lượng; Gold cung cấp fact và chỉ số theo công ty/năm để phân tích bằng Python và Power BI. Trọng tâm là các bước transform, quy tắc nghiệp vụ và khả năng truy nguồn.

## Luồng dữ liệu

```mermaid
flowchart LR
    SSC --> Collector[Airflow collector]
    Collector --> Manifest[PostgreSQL manifest]
    Collector --> PDF[MinIO PDF gốc]
    PDF --> Extract[PyMuPDF / PaddleOCR]
    Extract --> Bronze[Iceberg Bronze: trang và block]
    Bronze --> SilverOCR[Silver: text / bảng / fact]
    SilverOCR --> Gold[Gold fact / health features / validations]
    Gold --> EDA[EDA notebook và chart]
    Gold --> BI[CSV / Power BI]
```

Một warehouse chung: `s3://big-data-capstone-lakehouse/warehouse/`. PDF gốc nằm ở bucket `big-data-capstone-disclosures`. Mọi fact có URI nguồn, vị trí ô, ticker, kỳ, đơn vị và phiên bản taxonomy. Các bước biến đổi, điều kiện sử dụng số liệu và giới hạn vận hành được trình bày dưới đây.

## Các tầng và grain

| Bảng | Một dòng đại diện cho | Nội dung |
|---|---|---|
| `bronze.pdf_pages` | Trang PDF | Text/native/OCR, blocks, bảng, tọa độ, metadata |
| `silver.pdf_pages`, `text_blocks`, `table_rows` | Trang/block/hàng | Chuẩn hóa và cờ chất lượng OCR |
| `silver.financial_statement_facts` | Ô số nguồn | Tên gốc, giá trị, đơn vị, kỳ, nguồn và trạng thái mapping |
| `gold.financial_metrics` | Ô số có ý nghĩa tài chính và trạng thái đối soát | Giá trị tiền chuẩn hóa, vị trí nguồn, ngành và liên kết tài liệu |
| `gold.financial_health_features` | Công ty/scope/tiền tệ/khoảng thời gian chính xác | Đầu vào tài chính, tỷ số, tăng trưởng, độ phủ, trạng thái đối soát |
| `gold.financial_validations` | Phép kiểm tra cho kỳ báo cáo | Actual, expected, difference, tolerance, trạng thái |
| `gold.document_quality`, `extraction_profile_by_period` | Tài liệu / nhóm kỳ công bố | Chất lượng PDF, được theo dõi riêng với chất lượng tài chính |

## Transform: trọng tâm của dự án

### 1. Bronze → Silver: từ kết quả trích xuất thành các fact có ngữ cảnh

**Bronze nhận gì?** Mỗi dòng là một trang PDF: text native hoặc OCR, danh sách block, các hàng bảng, tọa độ và metadata tài liệu. Bronze giữ quan sát ban đầu; số `500` tại đây chưa đủ nghĩa để dùng tính tỷ số.

| Thứ tự | Phép biến đổi | Rules và kết quả |
|---|---|---|
| 1 | Làm sạch text và metadata | Loại ký tự điều khiển, trim khoảng trắng; ticker viết hoa; ngày công bố và confidence bất hợp lệ có cờ chất lượng. Không sửa số tiền bằng thao tác làm sạch text. |
| 2 | Tách cấu trúc lồng nhau | Explode trang → block/bảng/hàng. Giữ thứ tự hàng/cột, vị trí nguồn và tọa độ; không mất liên kết với PDF. |
| 3 | Xác định loại báo cáo | Phân biệt bảng cân đối, kết quả kinh doanh, lưu chuyển tiền, thuyết minh và kế hoạch. Một nhãn giống “doanh thu” trong kế hoạch không trở thành doanh thu thực tế. |
| 4 | Khôi phục ngữ cảnh bảng nhiều trang | Sắp trang và hàng theo thứ tự; kế thừa header từ phía trước trong **cùng PDF, cùng đoạn báo cáo, cùng số cột**. Đổi loại báo cáo thì ngừng kế thừa. Thiếu cột/không khớp layout thì review, không tự dịch vị trí số. Header 3 cột cũng được nhận diện. |
| 5 | Tách từng ô số | Unpivot các cột kỳ thành một dòng cho mỗi ô. Cột thuyết minh/mã số không được coi là giá trị tiền. Giữ nhãn, raw value và header nguồn. |
| 6 | Gắn khái niệm tài chính | Chuẩn hóa nhãn để đối chiếu taxonomy trong đúng loại báo cáo. Nhãn nguồn vẫn được giữ. Không dùng mã biểu mẫu làm phỏng đoán khi chưa biết đúng mẫu doanh nghiệp/ngân hàng. |
| 7 | Chuẩn hóa giá trị và đơn vị | Chuyển số sang Decimal; ngoặc là số âm; phân biệt dấu phân cách. `Triệu VND` nhân `10^6`, `Tỷ VND` nhân `10^9`, kể cả ngoại tệ có scale. EPS giữ đơn vị tiền/cổ phiếu. Ưu tiên khai báo đơn vị, không lấy một chữ USD trong đoạn thuyết minh làm tiền tệ báo cáo. |
| 8 | Chuẩn hóa kỳ và phạm vi | Số dư là tại một ngày; doanh thu/lợi nhuận/CFO là trong một khoảng. Phân biệt năm, quý, lũy kế, kỳ so sánh; năm tài chính không tự biến thành quý IV. Đầu năm là cuối năm trước khi có căn cứ. Hợp nhất và riêng lẻ được tách riêng. |
| 9 | Phân loại mức sẵn sàng | Đủ concept, số, đơn vị, kỳ, scope và layout → candidate. Thiếu hoặc mâu thuẫn → `needs_review` kèm lý do. Hàng tiêu đề/phi tài khoản được loại khỏi tính toán nhưng quan sát nguồn vẫn còn. |

**Silver trả gì?** Các bảng cấu trúc `pdf_pages`, `text_blocks`, `table_rows` và bảng `financial_statement_facts`. Một fact là **một ô nguồn**, chưa phải một dòng công ty/năm. Hai ô “năm nay/năm trước” của cùng hàng thành hai fact riêng.

### 2. Các ranh giới cần giữ khi chuẩn hóa

- Ô trống hoặc không đọc được → null; số 0 được báo cáo → 0. Dấu gạch được hiểu là 0 theo rule có cờ suy luận. Ô chứa nhiều dòng số, phần trăm hay ký hiệu chưa hỗ trợ không bị cắt/chắp thành số tiền.
- Đơn vị được kế thừa theo đoạn báo cáo; fallback toàn tài liệu chỉ dùng khi có một khai báo đơn vị nhất quán. Xung đột đơn vị/scope không được giải quyết bằng cách chọn giá trị thuận tiện.
- Không cộng đầu kỳ và cuối kỳ; không cộng quý với lũy kế; không gộp hai tiền tệ; không cộng tài khoản tổng với các tài khoản con để tính lại tổng lần nữa.
- Không bịa số để làm đối soát pass. Bổ sung alias hoặc feature là bổ sung **quy tắc diễn giải/tính toán**, không phải tạo thêm sự kiện tài chính.

### 3. Taxonomy v11: nhận diện khoản mục

[financial_account_taxonomy.csv](spark/financial_account_taxonomy.csv) hiện có **191 canonical metric**, 218 dòng quy tắc và 392 alias khai báo. Cùng metric có thể có nhiều dòng alias. Mã chuẩn được mở rộng từ các nhãn tài chính quan sát được; không tạo thêm số liệu tài chính.

Quy trình: chuẩn hóa Unicode/khoảng trắng → bỏ tiền tố `CĐKT.`, `KQKD.`, `LCTT.` và chú thích trong ngoặc ở bản nhãn cleaned → exact match alias **trong đúng statement_type** → lưu mapping hoặc lý do chưa map. Luồng fact không bật fallback mã số cho các biểu mẫu chưa xác định. Nhãn gốc luôn được giữ. Không bỏ tiền tố thuyết minh/kế hoạch để biến chúng thành số liệu báo cáo chính.

| Nhóm | Ví dụ nhãn nguồn | Mã chuẩn và ý nghĩa |
|---|---|---|
| Doanh nghiệp | `CĐKT. Hàng tồn kho, ròng` | `inventory`; dùng cho quick ratio |
| Nguồn vốn | `Thặng dư vốn cổ phần`, `Lợi nhuận chưa phân phối` | `share_premium`, `retained_earnings`; phân biệt thành phần vốn với tổng vốn |
| Ngân hàng | `Cho vay khách hàng`, `Tiền gửi của khách hàng` | `bank_customer_loans`, `bank_customer_deposits`; không gộp với tiền mặt |
| Thu nhập ngân hàng | `Thu nhập lãi thuần`, `Tổng thu nhập hoạt động` | `bank_net_interest_income`, `bank_total_operating_income`; không thay bằng doanh thu doanh nghiệp |
| Rủi ro tín dụng | `Dự phòng rủi ro cho vay khách hàng`, `Chi phí dự phòng rủi ro tín dụng` | Tách khoản dự phòng trên bảng cân đối với chi phí trong kỳ |
| Lãi vay và EPS | `Chi phí lãi vay`, `Lãi cơ bản trên cổ phiếu (VND)` | `interest_expense`, `basic_earnings_per_share`; không gộp lãi vay với mọi chi phí tài chính |

Không tự gán các nhãn thiếu ngữ cảnh như `Trong đó: có kỳ hạn`. Notes/plan và cam kết ngoài bảng không được cộng vào các nhóm tài sản, nợ và lợi nhuận thực tế. Các metric mới mở đường cho loan/deposit và cost/income ngân hàng, nhưng các chỉ số đó **chưa được thêm vào schema feature Gold hiện tại**.

**Audit độ phủ** trong [taxonomy_coverage.json](docs/benchmarks/taxonomy_coverage.json):

| Phạm vi áp từ điển lên nhãn gốc | Mẫu số | v10 | v11 |
|---|---:|---:|---:|
| 41 workbook, ô số trên 3 báo cáo chính | 145.115 ô | 4,645% | 59,121% |
| Export Gold, chỉ 3 statement chính | 140.318 fact | 4,573% | 57,724% |
| Export Gold, gồm cả notes/plan | 357.779 fact | 1,794% | 22,639% |

Đây là phép audit offline của **cùng cơ chế exact alias**, đối chiếu từ điển/code cleaning v10 và v11; không phải OCR accuracy hoặc tỷ lệ ô số đúng về nghiệp vụ. Dataset đã lưu có 34.584 fact mapped từ luồng chuẩn hóa trước đó, dùng thêm quy tắc khác; không so trực tiếp số này với tử số của audit exact alias. Chưa backfill toàn bộ Silver/Gold bằng v11. Thêm alias trong repo không tự đổi taxonomy_version của các fact lịch sử.

Kiểm tra và chạy lại audit (Python có openpyxl; cần file export và workbook local):

```powershell
python -m unittest discover -s spark -p test_financial_taxonomy.py -v
python spark/audit_taxonomy.py --facts eda/data/gold_facts.csv.gz
```

Audit lấy baseline CSV từ commit `ada4998`, đọc workbook bằng openpyxl và chỉ ghi kết quả kiểm tra; không nạp dữ liệu hay sửa bảng Iceberg.

### 4. Silver → Gold: từ ô nguồn thành bộ số liệu so sánh được

Hai cách khởi chạy (sau Bronze và chạy lại từ Silver) dùng **chung một bộ rules**. Gold không cần tồn tại sẵn làm baseline để được phép tính, và một thay đổi số liệu hợp lệ được tính lại thay vì bị từ chối vì khác Gold cũ.

| Thứ tự | Phép biến đổi | Điều kiện nghiệp vụ |
|---|---|---|
| 1 | Filter đầu vào | Có ticker, scope, tiền tệ, khoảng thời gian và normalized value; trạng thái phù hợp; không nhận ô nhiều dòng đang mơ hồ. Notes, plan và kỳ so sánh không được đưa vào như báo cáo chính hiện tại. |
| 2 | Chọn phiên bản báo cáo | Chọn **một tài liệu cho mỗi loại báo cáo và khoảng thời gian** theo source priority, sau đó ngày công bố. Không lấy từng ô tốt nhất từ những phiên bản khác nhau để ghép thành một báo cáo chưa từng tồn tại. |
| 3 | Khử trùng và phát hiện xung đột | Các lần xuất hiện giống nhau của cùng khoản mục chỉ đóng góp một giá trị. Các nguồn cùng mức ưu tiên nhưng khác giá trị bị gắn xung đột; không dùng MAX/SUM để che mâu thuẫn. Thứ tự vị trí/URI chỉ giúp lựa chọn lặp lại được. |
| 4 | Ghép ba báo cáo | Bảng cân đối ghép với income/CFO theo cùng công ty, scope, tiền tệ và ngày kết thúc. Income và CFO phải có **cùng ngày bắt đầu lẫn kết thúc**. Ba PDF ở ba lượt chạy khác nhau vẫn ghép được vì run-id không phải khóa nghiệp vụ. |
| 5 | Pivot đầu vào | Đổi các dòng metric đã chọn thành cột assets, liabilities, equity, revenue, PAT, CFO… MAX có điều kiện chỉ dùng để pivot sau bước chọn nguồn, không phải chọn số lớn nhất. |
| 6 | Đối soát và cổng chất lượng | So A=L+E; A=CA+NCA; A=tổng nguồn vốn; gross profit=revenue−abs(COGS), khi đủ đầu vào và áp dụng được. Số dư tổng tài sản/nợ/tồn kho âm bất hợp lý, đối soát thất bại hoặc xung đột → giữ bản ghi với trạng thái chặn, không công bố các tỷ số như hợp lệ. |
| 7 | Ghép lịch sử đúng kỳ | Số dư đầu khoảng lấy tại ngày ngay trước ngày bắt đầu; YoY flow so với cùng khoảng dịch 12 tháng; tăng trưởng tài sản so số dư tại cùng ngày năm trước, không phụ thuộc có đủ flow năm trước hay không. Không lấy dòng trước bất kỳ chỉ vì đứng liền trong thứ tự năm. Thiếu lịch sử → null. |
| 8 | Tính feature theo ngành | Tỷ số Decimal có điều kiện mẫu số; ngân hàng dùng bộ áp dụng riêng. CFO/PAT chỉ diễn giải khi PAT>0. Lợi nhuận âm, CFO âm, vốn không dương có cờ cảnh báo riêng. Tỷ số quý/lũy kế không tự nhân để thành tỷ số năm. |
| 9 | Ghi và tính lại phụ thuộc | MERGE theo khóa công ty/scope/tiền tệ/ngày đầu/ngày cuối, không chứa run-id. Cập nhật cả tỷ số, YoY, quality và nguồn đầu vào. Sửa số dư năm trước kéo theo tính lại năm sau; dữ liệu không còn đủ căn cứ sẽ bị đánh dấu không còn đầu vào hiện hành. |

**Gold trả gì?** `financial_metrics` cung cấp fact và trạng thái đối soát; `financial_validations` giải thích từng phép kiểm; `financial_health_features` cung cấp bộ đầu vào và các chỉ số ở grain công ty/khoảng thời gian. Đây là ba góc nhìn khác nhau, không cộng số dòng của chúng thành số báo cáo.

### 5. Rules đối soát, null và feature

Dung sai đối soát là `max(1 đơn vị tiền cơ sở, 0,01% |expected|)`. `passed` là đủ đầu vào và khớp trong dung sai; `failed` là đủ đầu vào nhưng lệch; `not_evaluable` là thiếu đầu vào; `not_applicable` là phép kiểm không phù hợp ngành. Một phép pass không chứng minh toàn bộ báo cáo đúng.

| Nhóm | Công thức | Điều kiện |
|---|---|---|
| Thanh khoản | CA/CL; (CA−Inventory)/CL; Cash/CL | CL>0; không áp bộ doanh nghiệp thông thường cho ngân hàng |
| Nợ | Liabilities/Assets; Liabilities/Equity | Mẫu số dương; tổng liabilities khác nợ vay chịu lãi |
| Sinh lời | GrossProfit/Revenue; OperatingProfit/Revenue; PAT/Revenue | Revenue>0; cùng khoảng thời gian |
| Hiệu quả vốn | PAT/AvgAssets; PAT/AvgEquity | Có số dư tại đầu và cuối đúng khoảng; đầu vào lịch sử đối soát được |
| Dòng tiền | CFO/PAT; CFO/CL | PAT hoặc CL phải dương; CFO âm được giữ nguyên và có cảnh báo |
| Tăng trưởng | `(current−previous)/abs(previous)` | Cùng khoảng dịch 12 tháng; previous khác 0; tính lại khi nguồn thay đổi |

`Cash` lấy trực tiếp tổng tiền và tương đương tiền; chỉ cộng hai thành phần khi **cả hai đều có giá trị rõ ràng**. Không có một thành phần không đồng nghĩa thành phần đó bằng 0. `feature_coverage` đếm **tỷ số thực sự khác null**, không đếm số bộ đầu vào. `applicable_feature_count` là 12 với doanh nghiệp thông thường, 5 với ngân hàng; ngành chưa rõ chỉ mở bộ hạn chế và giữ lý do.

### 6. Ví dụ xuyên suốt từ Bronze đến Gold

**Ví dụ minh họa rules, không phải số liệu thật của công ty trong Gold.** Báo cáo hợp nhất năm 2025 của công ty X ghi đơn vị triệu VND. Một trang có header, trang sau chỉ còn các hàng số.

| Khoản mục | Ô số ban đầu | Silver sau chuẩn hóa |
|---|---:|---|
| Tổng tài sản | 1.000 | `total_assets = 1.000.000.000 VND`, tại 31/12/2025 |
| Nợ phải trả / vốn chủ | 600 / 400 | Hai fact riêng, cùng ngày/scope/tiền tệ |
| CA / NCA / CL | 500 / 500 / 250 | Ba fact; header kế thừa có kiểm tra đoạn và số cột |
| Tồn kho / tiền và tương đương | 150 / 100 | Hai khoản mục riêng, không cộng vào tổng tài sản lần nữa |
| Doanh thu / COGS / lãi gộp | 1.200 / 900 / 300 | Các flow cùng 01/01–31/12/2025 |
| Lãi hoạt động / PAT / CFO | 180 / 120 / 90 | Ba flow, CFO từ báo cáo lưu chuyển tiền |

Giả sử tổng nguồn vốn là 1.000, tài sản và vốn tại 31/12/2024 lần lượt 800 và 300, nợ 500; các đầu vào đều nhất quán. Spark chọn nguồn, loại bản sao, kiểm tra `1.000=600+400`, `1.000=500+500`, `1.000=tổng nguồn vốn`, `300=1.200−900` rồi tính:

- Current = `500/250 = 2`; Quick = `(500−150)/250 = 1,4`; Cash = `100/250 = 0,4`.
- Liabilities/Assets = `60%`; Liabilities/Equity = `1,5`; Gross/Operating/Net margin = `25% / 15% / 10%`.
- ROA = `120 / ((1.000+800)/2) ≈ 13,33%`; ROE = `120 / ((400+300)/2) ≈ 34,29%`.
- CFO/PAT = `0,75`; CFO/CL = `0,36`. Nếu thiếu tồn kho, quick ratio thành null và coverage giảm, không tự điền 0.

Kết quả là một dòng feature của X cho đúng kỳ năm 2025, đi kèm đầu vào, nguồn fact và trạng thái chất lượng. Nếu PAT và CFO đều âm, không dùng thương dương của hai số âm để kết luận chuyển đổi lợi nhuận thành tiền tốt.

### 7. Ghi Iceberg, phục hồi và EDA

Spark upload data file Parquet rồi commit metadata/snapshot khi thao tác Iceberg thành công. File đã upload chưa đồng nghĩa đã xuất hiện trong snapshot hiện hành. Bronze commit **từng PDF**; Silver và Gold commit theo thao tác bảng. Các bảng và PostgreSQL ledger không phải một giao dịch nguyên tử chung. Retry dùng khóa ổn định, và EDA chỉ nên công bố sau khi toàn lượt transform thành công.

EDA/Power BI là bước độc lập, **không nằm trong DAG hoặc phép tính Spark**. Chúng đọc export của Gold; chart không tự cập nhật khi task chuyển xanh. Công cụ download hiện lấy bản export đã lưu trong `warehouse/eda`, không truy vấn mới catalog; phải làm mới export và ghi nhận snapshot trước khi gọi đó là kết quả của lượt chạy mới.

### 8. Những câu hỏi trọng tâm khi bảo vệ

| Câu hỏi | Ý chính cần trả lời |
|---|---|
| Từ Bronze sang Silver đã làm gì ngoài OCR? | Tách cấu trúc lồng nhau; làm sạch; nối header; gắn concept, đơn vị, kỳ, scope; unpivot thành fact và phân loại chất lượng. OCR chỉ tạo quan sát ban đầu. |
| Vì sao không tính chỉ số ngay từ Bronze? | Số thiếu đơn vị/kỳ/scope chưa so sánh được; bảng nhiều trang và bản sao có thể làm sai phép ghép hoặc cộng. |
| Một header chỉ có ở trang đầu thì sao? | Dùng header trước đó trong cùng đoạn báo cáo và layout; chuyển statement hoặc số cột khác thì dừng suy luận. |
| Vì sao Silver và Gold có số dòng khác nhau? | Silver là ô nguồn; Gold feature là công ty/khoảng thời gian sau chọn nguồn, pivot, đối soát và tính chỉ số. |
| Ghép ba báo cáo bằng khóa nào? | Cùng ticker/scope/currency; balance tại cuối kỳ, income/CFO có cả ngày bắt đầu và kết thúc khớp nhau. |
| Thiếu số hoặc đối soát sai thì sao? | Giữ null và lý do; check thiếu đầu vào khác failed; tỷ số không được xem hợp lệ khi qua cổng chất lượng thất bại. |
| Vì sao chạy lại không tăng dòng? | Khóa nghiệp vụ ổn định, MERGE cập nhật. Run-id chỉ để truy vết; snapshot mới vẫn ghi nhận lượt xử lý. |
| Gold phục vụ sức khỏe tài chính thế nào? | Kết hợp thanh khoản, nợ, sinh lời, hiệu quả vốn, dòng tiền và xu hướng; đọc cùng ngành, kỳ và quality, chưa biến thành xếp hạng tín dụng đã kiểm định. |

**Trạng thái cập nhật 06/12/2026:** đã build/import image `0.4.1`, chạy thành công Silver → Gold cho FPT/HPG/VNM/ACB năm 2025 và replay DAG đầy đủ từ 3 trang Bronze đã lưu. Cả 6 task của run `manual-bronze-replay-20261206` thành công. Benchmark 1/2 executor đã hoàn tất 4 lượt. Đây là các lượt xử lý có giới hạn, chưa backfill toàn bộ dataset bằng rules mới. Báo cáo LaTeX/PDF không thay đổi trong đợt này.

Xem [dữ liệu và vận hành](docs/DATA_AND_OPERATIONS.md) để biết số pod/partition, quan hệ bản ghi thật, retry và các bước khởi động thủ công. [Inventory hiện hành](docs/data_inventory.json) phân biệt **4 × 615 = 2.460 tài liệu nguồn** với **615 tài liệu OCR gói 1 → 23.543 dòng trang**. Tổng Bronze hiện có 619 URI tài liệu/23.549 trang, gồm thêm bốn tài liệu nhỏ; ba gói OCR còn lại chưa được nạp.

Benchmark mới cùng image/rules: trung vị **125,52 s với 1 executor**, **148,31 s với 2 executor**; mỗi executor một core, shuffle 4. Workload nhỏ nên hai executor chậm hơn 18,16%. Các lượt đều chọn 481 quan sát lịch sử từ 12.868 fact Silver của bốn ticker, ghi 4 feature, tổng Gold giữ 990. Số liệu thô và giới hạn phép đo ở [executor benchmark](docs/benchmarks/executor_benchmark_20261206.json); không so trực tiếp với benchmark rules cũ dưới đây.

## Backpressure và quản lý tài nguyên

Đây là pipeline batch có admission control, không phải Kafka/Structured Streaming. Không dùng `spark.streaming.backpressure.enabled` để giải thích luồng hiện tại.

| Cấp | Cơ chế có trong code/runtime | Tác dụng và giới hạn |
|---|---|---|
| Điều phối | `max_active_runs=1` mỗi DAG; pool chung `lakehouse_spark` có 1 slot | Hạn chế một ứng dụng Spark từ các DAG gắn pool chạy cùng lúc; không khóa job submit trực tiếp ngoài Airflow |
| Manifest | Advisory transaction lock, trạng thái running/succeeded/failed, lease 6 giờ | Tránh chọn trùng và tính byte đang được giữ chỗ; job dài hơn lease cần heartbeat/cải thiện lease |
| Admission | `SPARK_BRONZE_BATCH_SIZE=4` và ngân sách tích lũy `10 × 1024³` byte | 4 là **PDF**, không phải trang; 10 GiB là raw bytes thành công/đặt chỗ, không phải RAM hoặc sản lượng OCR |
| Trích xuất | Một document/partition/lượt MERGE; dừng batch khi file lỗi | Giảm lượng công việc đang chờ commit và phạm vi phải retry; PDF lớn vẫn có rủi ro OOM |
| Spark/Kubernetes | Số core, heap, overhead và pod limit | Limit là trần bảo vệ, không tự giải phóng page cache WSL hoặc làm OCR nhanh hơn |

Pool cần được tạo trước khi Trigger, kể cả sau khi tạo Airflow mới:

```powershell
docker compose exec airflow airflow pools set lakehouse_spark 1 "One active Spark application"
```

DAG gốc đặt `spark.kubernetes.submission.waitAppCompletion=true` để task giữ slot pool đến khi ứng dụng kết thúc. Nếu tốc độ đến là λ và xử lý là μ thì backlog xấp xỉ tăng theo `λ−μ`; khi λ > μ kéo dài, cần giảm admission hoặc tăng năng lực xử lý. Giới hạn batch giữ RAM ổn định hơn nhưng không tự xử lý hết backlog. Chưa có controller tự đổi batch theo RSS hay bài stress test OCR dài hạn.

## Một pod khác hai pod như thế nào?

| Cấu hình demo | Nơi chạy task | Tài nguyên cấu hình | Phù hợp |
|---|---|---|---|
| `mode=local` | Driver và task trong cùng pod, `local[1]` | Pod ≤ 2 CPU/4 GiB; driver heap 2 GiB | Replay nhỏ, ít overhead, dễ demo |
| `mode=distributed` | 1 driver pod + **1 executor pod**, 1 task slot | Driver như trên; executor 1 core, heap 1 GiB + overhead 512 MiB, CPU limit 2 | Kiểm chứng networking/RBAC và mô hình driver/executor |

Hai pod ở đây chỉ có **một executor**, không phải hai worker. Có thêm JVM, kết nối mạng, đăng ký executor và trao đổi shuffle giữa tiến trình; dữ liệu nhỏ có thể chậm hơn. Các node k3d vẫn chia sẻ cùng máy/WSL, nên không tạo thêm CPU/RAM vật lý. Muốn so khả năng scale-out thực sự cần nhiều executor, nhiều partition đủ lớn và máy đáp ứng tổng tài nguyên. Xem [Spark Kubernetes](https://spark.apache.org/docs/3.5.7/running-on-kubernetes.html).

## Benchmark lịch sử: local so với 1 executor (rules cũ)

Sáu lượt chạy tuần tự ngày 04/12/2026, ba lượt mỗi mode, đảo thứ tự mode giữa các vòng. Cùng 4 ticker/năm 2025, cùng 100 fact Silver đầu vào → 90 fact được chọn → 4 dòng Gold cập nhật; tổng Gold giữ 990 và mọi tỷ số khớp baseline. Không nhân bản dữ liệu để làm workload lớn giả tạo.

| Mode | Lượt 1 | Lượt 2 | Lượt 3 | Trung vị toàn DAG |
|---|---:|---:|---:|---:|
| 1 pod local | 43,34 s | 40,03 s | 41,18 s | **41,18 s** |
| Driver + 1 executor | 52,89 s | 51,45 s | 49,98 s | **51,45 s** |

Ở workload nhỏ này, hai pod chậm hơn khoảng **24,9%** theo trung vị; speedup `41,18/51,45 ≈ 0,80`. Chưa phải bằng chứng về hiệu năng scale-out trên dữ liệu lớn. Thời gian DAG bao gồm điều phối, khởi động pod/JVM, đọc, transform, MERGE và kiểm tra; `process_seconds` trong log có ranh giới khác.

Máy đo: i5-12500H, RAM khoảng 15,8 GiB; cấu hình WSL được ghi nhận là 12 GB RAM, 6 CPU, swap 8 GB. Các node k3d cùng chia sẻ WSL. Image benchmark `0.3.1`; image triển khai `0.3.3` bổ sung module taxonomy và tên ứng dụng rõ hơn, không thay công thức workload benchmark. Cache không được xóa; chưa đo cold/warm một cách kiểm soát hoặc p95 đủ mẫu.

`kubectl top` được lấy mẫu khoảng 5 giây/lần, một lượt local không có mẫu; các số max quan sát không phải peak RSS/WSL. Không dùng benchmark 100 fact để ước tính thời gian OCR 20 GB. Chưa có stress benchmark OCR/backlog dài hạn. Raw run-id, snapshot, event, pod và mẫu RAM ở [transform_benchmark.json](docs/benchmarks/transform_benchmark.json).

Script hiện tại so sánh **1 với 2 executor**, chạy tuần tự và ghi thật vào bốn dòng Gold; không tái tạo workload rules cũ trên đây:

```powershell
python spark/benchmark_transform.py --executors 1,2 --repeats 2 --shuffle-partitions 4 --output docs/benchmarks/executor_benchmark_new.json
```

Phân tích cơ chế dựa trên [Spark performance tuning](https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html), [Airflow pools](https://airflow.apache.org/docs/apache-airflow/2.10.5/administration-and-deployment/pools.html) và [Iceberg writes](https://iceberg.apache.org/docs/latest/spark-writes/).

## Dataset phân tích hiện có

Inventory Iceberg hiện hành: **370.393 ô số Silver**, **357.779 fact Gold**, **990 feature công ty/kỳ**, 100 ticker thuộc 2016–2025. Gold còn có 2.986 dòng validation, 619 dòng document quality và 510 dòng extraction profile. Xem [số đếm trực tiếp](docs/data_inventory.json). Export EDA trước đó ghi nhận 34.584 fact mapped taxonomy, 323.195 fact giữ mã nhãn nguồn và 608 feature đủ 12 tỷ số; đó là số liệu export cũ, không phải kết quả backfill toàn bộ bằng rules hiện tại. Ngân hàng dùng bộ chỉ số áp dụng riêng.

Các số đếm của export cũ ở [structured_summary.json](eda/data/structured_summary.json), còn inventory trực tiếp hiện hành ở [data_inventory.json](docs/data_inventory.json). Đây là số đếm nguồn và phép kiểm tra, không đồng nghĩa mọi nhãn đã map hay mọi báo cáo đã được xác minh độc lập. Xem [EDA summary](eda/data/structured_eda_summary.json), [notebook phân tích Gold](eda/02_structured_gold_financial_health.ipynb) và thư mục `eda/output/`.

## Khởi động

Yêu cầu: Docker Desktop Linux containers, kubectl/k3d, Python 3.10+; MinIO và PostgreSQL có endpoint trong `airflow/.env`. Không commit credentials. Cluster dùng `k3d-big-data-capstone`.

```powershell
docker start stock_market-minio-1
docker compose up -d airflow
k3d cluster start big-data-capstone
kubectl --context k3d-big-data-capstone get nodes
kubectl --context k3d-big-data-capstone -n big-data-capstone get pods
```

Airflow: http://localhost:8081; MinIO console: http://localhost:9101. Collector `collect_financial_disclosures` vẫn pause. Hai DAG xử lý `financial_lakehouse_pipeline` và `financial_transform_demo` đặt `schedule=None`, chỉ chạy khi Trigger. Airflow dùng LocalExecutor, parallelism 2; pool `lakehouse_spark` một slot ngăn hai Spark application chạy đồng thời qua các DAG. Tạo pool bằng `docker compose exec airflow airflow pools set lakehouse_spark 1 "One active Spark application"`. Dataset phân tích nằm trong warehouse, giữ `source_uri` và `data_origin`; clone repo không tự tái tạo dataset/volume máy cũ. Cách replay Bronze không OCR lại và JSON Trigger hai executor nằm trong [hướng dẫn vận hành](docs/DATA_AND_OPERATIONS.md#4-khởi-động-và-chạy-thủ-công).

### Build image và cấu hình runtime

Khi đã có image nền local, dùng Docker trực tiếp:

```sh
docker build --target runtime --build-arg SPARK_BASE_IMAGE=big-data-capstone/spark-bronze:0.3.3 -f spark/Dockerfile -t big-data-capstone/spark-bronze:0.4.1 spark
k3d image import big-data-capstone/spark-bronze:0.4.1 --cluster big-data-capstone
```

Compose đặt image đích `SPARK_IMAGE=big-data-capstone/spark-bronze:0.4.1`; cần build/import trước khi trigger. Dockerfile Spark thống nhất hai chế độ: bỏ build-arg để build đầy đủ từ stage dependencies, hoặc truyền image nền để cập nhật code nhanh. `spark/requirements.txt` giữ thư viện Python, `spark/pom.xml` giữ thư viện Java; Airflow và EDA có requirements riêng để tránh xung đột. Máy mới cần cấu hình Secret `bronze-runtime` và kubeconfig phù hợp namespace và endpoint đang chạy. Repo dùng lệnh Docker/kubectl, không kèm script PowerShell.

### EDA và Power BI

```powershell
docker run --rm --env-file airflow/.env -v "${PWD}:/workspace" --entrypoint python3 big-data-capstone/spark-bronze:0.4.1 /workspace/spark/download_structured_results.py
pip install -r eda/requirements.txt
jupyter notebook eda/02_structured_gold_financial_health.ipynb
```

CSV đầu ra trong `eda/data/`; [hướng dẫn Power BI](docs/POWER_BI_GUIDE.md) có Power Query, mô hình quan hệ, DAX, bố cục dashboard và cách kiểm tra số liệu. Không cộng trực tiếp các tỷ số giữa công ty/năm; không cộng tất cả khoản mục cha/con trong bảng fact.

## Cấu trúc mã nguồn

- `airflow/`: collector, DAG, schema và work ledger.
- `spark/`: extract, chuẩn hóa, nạp Iceberg, cấu hình image và lệnh vận hành.
- `k8s/`: Nessie, RBAC, cấu hình cluster và pod runtime.
- `eda/`: phân tích PDF và tài chính, export cho Power BI.
- `docs/`: báo cáo kỹ thuật, hướng dẫn demo và Power BI.

Workbook, PDF tải về, môi trường Python, credentials và file tạm không phải mã nguồn. Trước khi chuyển máy, sao lưu bucket/volume runtime và cung cấp các workbook ngoài Git; clone repo không tự tạo lại dữ liệu đã lưu trên máy cũ.

## Kiểm chứng dữ liệu

Lượt kiểm tra nguồn so 200 ô total_assets/profit_after_tax năm 2025 của 100 ticker với workbook gốc: 200 khớp. Có 3.763 lần tính lại liabilities/assets, liabilities/equity, net margin và CFO/PAT khớp trong sai số làm tròn. Đây là kiểm tra mẫu có phạm vi rõ ràng; số fact tổng bao gồm các nhãn nguồn chưa map. Chi tiết ở `eda/data/gold_source_audit.json`.

## Demo trực tiếp

Dùng DAG `financial_transform_demo`: kiểm tra Nessie → đọc Silver, dedup, đối soát và tính lại Gold cho 4 công ty → hiển thị pod. Không gọi SSC/OCR trong lượt demo. Hướng dẫn từng màn hình, lệnh terminal và cách giải thích snapshot/idempotency ở [DEMO_GUIDE.md](docs/DEMO_GUIDE.md).

## Báo cáo LaTeX

[project_report.tex](docs/project_report.tex) là báo cáo tiếng Anh, giữ 14 mục chính sau khi bỏ Evaluation và Latency theo yêu cầu, theo thứ tự của mẫu: Introduction, Requirements, Architecture, Deployment, các thành phần kỹ thuật, Experimental Setup, Financial Semantics, Feature Engineering, Pipeline/Recovery, Limitations, Future Work và Conclusion. Nội dung tập trung vào luồng dữ liệu, transform và rules nghiệp vụ. Logo bìa nằm tại [figure/title-page-image.png](docs/figure/title-page-image.png); giữ thư mục `figure` cạnh file LaTeX khi chuyển sang Overleaf. Các sơ đồ và biểu đồ còn lại được nhúng trong mã TikZ. Biên dịch bằng XeLaTeX hai lần hoặc `tectonic docs/project_report.tex --outdir output/pdf`.
