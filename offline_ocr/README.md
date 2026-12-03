# OCR offline theo gói cộng tác

Luồng này dành cho trường hợp chỉ máy điều phối truy cập MinIO. Thành viên nhận PDF và chạy Python trên máy cá nhân; họ không cần MinIO, PostgreSQL, Spark hay Docker. OCR dùng cùng quy tắc và khóa trang `bronze-pdf-v2` của pipeline hiện có. Đầu ra là JSONL UTF-8, mỗi dòng một trang, giữ nguyên các trường của `nessie.bronze.pdf_pages`; JSONL giúp gửi/tiếp tục từng file đơn giản, Spark đọc và chuyển timestamp trước khi `MERGE` vào Iceberg.

## A. Trên máy điều phối: tải PDF và tạo 4 gói

Tải PDF từ MinIO về một thư mục local. Tạo `manifest.jsonl`, mỗi dòng là JSON metadata của một PDF, ví dụ:

```json
{"disclosure_id":"<id>","source":"ssc","ticker":"ABC","title":"BCTC quý","published_at":"2025-04-20T00:00:00+00:00","source_uri":"s3://big-data-capstone-disclosures/path/file.pdf","file_sha256":"<sha256 hoặc để trống>","local_path":"path/file.pdf"}
```

`local_path` phải trỏ tới PDF nằm bên trong thư mục `--pdf-dir`. `disclosure_id`, `source_uri` và metadata phải khớp với manifest gốc của project; không tự tạo ID mới. Nếu chưa có manifest local, xuất các metadata từ bảng PostgreSQL `financial_disclosures.local_files` cùng lúc tải PDF. Không đưa thông tin đăng nhập vào gói.

```powershell
python offline_ocr/pack.py --manifest D:\data\manifest.jsonl --pdf-dir D:\data\pdf --out D:\data\packages --parts 4
```

Script kiểm tra file tồn tại, tính SHA-256 và đối chiếu hash có sẵn, rồi chia cân bằng theo tổng byte thành 4 ZIP (`ocr_worker_01_of_04.zip` ...). Mỗi ZIP chứa PDF của phần đó và `manifest.jsonl`. Gửi mỗi thành viên một ZIP cùng thư mục code `offline_ocr` (hoặc chép `worker.py` và requirements vào ZIP).

## B. Trên từng máy thành viên: OCR

Yêu cầu Windows/Linux x64, Python 3.10 khuyến nghị, RAM tùy số trang scan. Cài PaddlePaddle CPU tương thích trước theo hướng dẫn cài chính thức của Paddle; rồi cài PaddleOCR/PyMuPDF. PaddleOCR 2.7.3 yêu cầu pin runtime riêng, nên dùng venv sạch và kiểm tra `import paddle, fitz` trước khi chạy. Máy chỉ xử lý tuần tự từng PDF; không chạy nhiều worker đồng thời.

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
# Cài PaddlePaddle CPU theo OS/Python từ https://www.paddlepaddle.org.cn/
# Trên Windows x64, Python 3.10, ví dụ: python -m pip install paddlepaddle==2.6.2 --index-url https://www.paddlepaddle.org.cn/packages/stable/cpu/
python -m pip install -r offline_ocr/requirements.txt
```

Giải nén ZIP, từ thư mục project chạy. Worker mặc định xử lý 48 trang mỗi tiến trình OCR rồi khởi động lại. Nếu máy ít RAM, có thể giảm bằng `--pages-per-process 16`, `8` hoặc `4`.

```powershell
python offline_ocr/worker.py --input .\input --manifest .\manifest.jsonl --out .\result
```

Trên Windows có CUDA 11.8/cuDNN 8 và zlib x64 tương thích, có thể thêm các thư mục DLL runtime vào `PATH` rồi đặt `$env:OFFLINE_OCR_USE_GPU="1"` trước khi chạy. Mặc định worker dùng CPU (`OFFLINE_OCR_USE_GPU=0`). GPU cần đúng phiên bản CUDA/cuDNN cho PaddlePaddle đã cài.

Model OCR sẽ được tải ở lần chạy đầu nếu máy có internet; nếu cần chạy offline hoàn toàn, tải/cache model PaddleOCR trước rồi chuyển cache cùng gói. `--dpi 100` là mặc định để giảm RAM; có thể giảm xuống 80 cho máy yếu hoặc tăng nếu chữ scan nhỏ. Mỗi PDF được ghi thành file riêng `result/<disclosure_id>.jsonl`; lỗi một file được ghi vào `result/errors.json`, các file đã xong vẫn còn. Chạy lại cùng lệnh để OCR lại file lỗi sau khi xử lý nguyên nhân.

Nén cả thư mục `result` gửi về máy điều phối. Không sửa nội dung JSONL thủ công.

## C. Trên máy điều phối: kiểm tra và nạp Bronze

Giữ bản ZIP/manifest để kiểm tra lại. Đặt từng thư mục kết quả cạnh manifest tương ứng, giữ tên file `<disclosure_id>.jsonl`, `errors.json` và không sửa các dòng JSON. Trên máy điều phối đang chạy Docker Desktop, MinIO, k3d và Nessie, nạp một gói bằng script:

```powershell
powershell -ExecutionPolicy Bypass -File spark/run-offline-lakehouse.ps1 `
  -ResultsDir data/offline_ocr/results/worker1 `
  -ManifestPath data/offline_ocr/worker1_manifest.jsonl `
  -WorkerName worker1 `
  -RunId offline-ocr-worker1 `
  -MinioPrefix staging/offline-ocr/worker1
```

Đây là đường nạp dự phòng cho trường hợp Spark OCR không khả thi trên máy điều phối; luồng chuẩn vẫn OCR trực tiếp trong Spark executor theo DAG. Script kiểm tra file theo manifest, JSONL hợp lệ, số trang liên tục và `page_extract_id` duy nhất trước upload. JSONL được chuyển tạm qua MinIO để Spark đọc, rồi `MERGE` vào cùng bảng `nessie.bronze.pdf_pages` mà DAG sử dụng. Spark chỉ xóa prefix handoff sau khi xác minh Bronze đã commit đủ dữ liệu; Silver/Gold tiếp tục chạy trên cùng warehouse. Dữ liệu OCR cuối cùng không nằm trong prefix staging. Giảm lô bằng `-FilesPerCommit` nếu cần. Chạy lại cùng `RunId` an toàn vì các tầng dùng khóa ổn định và `MERGE`. EDA không nằm trong script ingest; làm mới riêng bằng `spark/run-eda.ps1` khi cần. PDF không bị OCR lại.

Với các gói tiếp theo, đổi `ResultsDir`, `ManifestPath`, `WorkerName` và `RunId`. Prefix MinIO chỉ là truyền tải tạm; mỗi gói có `processing_run_id` riêng, Gold được tổng hợp lại trên toàn bộ Silver hiện có.

## Ghi chú tính tương thích

- OCR/text extraction cùng logic hiện tại: native text khi trang có ít nhất 50 ký tự; nếu không thì PaddleOCR tiếng Việt + PP-Structure; bảng và bounding box được giữ ở Bronze.
- Mỗi dòng là một trang. `page_extract_id` được tính giống pipeline Spark từ `disclosure_id | source_uri | page_number | bronze-pdf-v2`.
- Máy điều phối chịu trách nhiệm tải dữ liệu, bảo vệ manifest gốc, ingest và transform. Thành viên chỉ nhận các PDF được phân công.
- Phiên bản `paddleocr==2.7.3` dùng API PaddleOCR 2.x; các máy cần đồng nhất phiên bản PaddlePaddle và Python để đầu ra nhất quán.
