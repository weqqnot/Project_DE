// Chương 4. Thiết kế và xây dựng Data Pipeline (khoảng 18 trang).
// Mọi chi tiết kỹ thuật đối chiếu với src/ (nhánh trang/ingestion, HEAD ecd4193).
const HINH = process.env.HINH_DIR;

module.exports = [
["h1", "Chương 4. Thiết kế và xây dựng Data Pipeline", { pageBreak: true }],
["p", "Chương này trình bày thiết kế kỹ thuật và logic triển khai của pipeline, từ hệ nguồn đến bảng phục vụ truy vấn. Kiến trúc tổng thể và vai trò của các thành phần đã nêu ở Chương 2; điều phối bằng Airflow, danh mục luật chất lượng dữ liệu, giám sát và khôi phục được trình bày ở Chương 5. Mọi nội dung dưới đây được đối chiếu với mã nguồn trong thư mục src/ của dự án; phần chưa triển khai được ghi rõ là đề xuất."],

// ═════════════════════════════════════════════ 4.1
["h2", "4.1. Thiết kế chung của pipeline"],
["h3", "4.1.1. Các chặng xử lý"],
["p", "Pipeline gồm bốn chặng (Bảng 4.1). Ba chặng đầu là các chương trình PySpark độc lập, nhận tham số từ Airflow và báo kết quả bằng mã thoát; chặng cuối chỉ đọc. Mỗi chương trình tách phần chung (đọc mốc, ghi, kiểm tra, ghi nhật ký) khỏi phần riêng của từng bảng. Nội dung “lấy gì, ghi vào đâu” được khai báo trong tệp cấu hình YAML, còn cấu trúc bảng được khai báo trong tệp DDL, nên thêm một bảng cùng loại không cần sửa phần chung."],
["table", { caption: "Bảng 4.1. Các chặng xử lý của pipeline", widths: [15, 27, 19, 21, 18], rows: [
  ["Chặng", "Chương trình và cấu hình", "Đầu vào", "Đầu ra", "Cách ghi"],
  ["Nguồn → Bronze", "ingestion/bronze_ingestor.py; bronze_tables.yaml", "Bảng Oracle (JDBC); tệp CSV theo ngày", "bronze.customers, stores, products, sales", "Ghi thêm; lần đầu của mỗi nguồn ghi đè phần của nguồn đó"],
  ["Bronze → Silver", "transform/silver_runner.py và tables/*.py; silver_tables.yaml", "Bảng Bronze", "silver.customers, stores, products, sales; quarantine.silver_rejects", "MERGE theo khóa (SCD1, SCD2); vùng cách ly ghi thêm"],
  ["Silver → Gold", "serving/gold_runner.py và tables/*.py; gold_tables.yaml", "Bảng Silver; gold.fact_sales", "4 bảng chiều, fact_sales, agg_customer_segment", "MERGE theo khóa"],
  ["Truy vấn", "Trino; Superset SQL Lab", "Bảng Iceberg", "Kết quả truy vấn, tệp CSV", "Chỉ đọc"],
]}],
["p", "Mỗi chương trình báo kết quả cho Airflow bằng mã thoát: **0** là thành công; **99** là Bronze không có dữ liệu mới, task được đánh dấu Skipped thay vì Success; **3** là kiểm tra chất lượng mức bảng không đạt, task thất bại ngay và không thử lại vì chạy lại vẫn cho kết quả y hệt; **mã khác** là lỗi kỹ thuật như mất kết nối hay thiếu bộ nhớ, Airflow thử lại một lần. Trong một lần chạy, bảng lỗi không dừng các bảng khác, trừ bảng phụ thuộc vào nó; mỗi bảng được xử lý để lại một dòng trong audit.etl_run_log."],

["h3", "4.1.2. Nạp lần đầu, nạp tăng dần và xử lý lại"],
["p", "Pipeline không có chế độ “nạp toàn bộ” riêng: cùng một chương trình tự chọn cách nạp theo mốc đã có trong bảng đích (Bảng 4.2). Tham số load_mode trong cấu hình chỉ được ghi vào nhật ký."],
["table", { caption: "Bảng 4.2. Cách nạp theo tình huống", widths: [18, 30, 26, 26], rows: [
  ["Tình huống", "Bronze", "Silver", "Gold"],
  ["Lần đầu (chưa có mốc)", "Đọc toàn bộ nguồn; ghi đè có điều kiện, chỉ thay dữ liệu của chính nguồn đó", "Đọc toàn bộ Bronze của nguồn đó", "Bảng rỗng: ghi thẳng (append), không cần MERGE"],
  ["Hằng ngày", "Đọc phần mới hơn mốc, ghi thêm", "Đọc dòng Bronze nạp sau mốc của từng nguồn, MERGE", "Bảng chiều, bảng tổng hợp: tính lại toàn bộ, chỉ MERGE dòng mới hoặc khác. fact_sales: chỉ đọc phần mới"],
  ["Xử lý lại khoảng ngày", "Đọc lại khoảng ngày đã nạp, ghi thêm; mốc không đổi", "Tự nhận các dòng vừa nạp lại vì chúng có thời điểm nạp mới", "Như hằng ngày"],
]}],
["p", "Xử lý lại (tham số --from-date, --to-date) chỉ áp dụng cho khoảng ngày đã nạp: chương trình từ chối khi ngày kết thúc lớn hơn mốc hiện tại, vì nếu nạp một khoảng nằm sau mốc, mốc sẽ nhảy qua các ngày ở giữa và dữ liệu của những ngày đó bị bỏ sót vĩnh viễn. Silver và Gold ghi bằng MERGE theo khóa và không để bản cũ ghi đè bản mới, nên nạp lại cùng một dữ liệu nhiều lần vẫn cho cùng kết quả. Cách kích hoạt xử lý lại trên Airflow được trình bày ở mục 5.2.6."],

["h3", "4.1.3. Thiết kế mốc nạp"],
["p", "Mốc nạp (watermark) không lưu trong Airflow hay trong một bảng trạng thái riêng mà được tính lại ở mỗi lần chạy bằng giá trị lớn nhất của cột mốc trong chính bảng đích, riêng cho từng nguồn (Bảng 4.3). Nhờ vậy mốc và dữ liệu luôn thay đổi trong cùng một commit: khi bảng được đưa về snapshot trước do lỗi, mốc tự lùi theo mà không cần sửa tay; lỡ vài ngày không chạy thì lần chạy sau tự đọc hết phần còn thiếu."],
["table", { caption: "Bảng 4.3. Mốc nạp của từng chặng", widths: [17, 19, 36, 28], rows: [
  ["Chặng", "Cột mốc", "Cách tính mốc", "Điều kiện đọc phần mới"],
  ["Oracle → Bronze", "updated_at", "MAX(updated_at) trong bảng Bronze, trên các dòng có _source_system = 'oracle'", "updated_at > mốc, đặt trong câu SELECT gửi tới Oracle"],
  ["CSV → Bronze", "_file_date (ngày trong tên tệp)", "MAX(_file_date) trên các dòng có _source_system = 'csv'", "Tệp có ngày trong tên lớn hơn mốc"],
  ["Bronze → Silver", "_ingested_at (thời điểm nạp Bronze)", "MAX(_ingested_at) theo từng nguồn, tính trên bảng Silver và các dòng của bảng đó trong vùng cách ly", "_ingested_at > mốc của nguồn tương ứng"],
  ["Silver → fact_sales", "_silver_updated_at", "MAX(_silver_updated_at) trong gold.fact_sales", "_silver_updated_at > mốc"],
]}],
["p", "Silver dùng thời điểm nạp Bronze thay vì updated_at của nguồn để nhận được cả dòng xử lý lại: dòng nạp lại có updated_at cũ nhưng thời điểm nạp mới. Dòng lỗi trong vùng cách ly cũng được tính vào mốc để lần sau không đọc lại chúng. Bảng chiều và bảng tổng hợp ở Gold không dùng mốc vì được tính lại toàn bộ. Hành vi của mốc khi một lần chạy thất bại được trình bày ở mục 5.5.6."],

["h3", "4.1.4. Quy ước bảng Iceberg"],
["p", "Mọi bảng nằm trong catalog lakehouse (Trino gọi là iceberg), chia theo năm namespace bronze, silver, gold, quarantine và audit. Bảng được tạo từ tệp DDL viết tay src/sql/ddl/<tầng>/<bảng>.sql thay vì để Spark suy ra schema từ dữ liệu, nên kiểu dữ liệu, ràng buộc NOT NULL và chú thích cột được kiểm soát tường minh. Mỗi lần chạy, chương trình tạo bảng nếu chưa có, đồng bộ thuộc tính bảng (TBLPROPERTIES) theo tệp DDL và kiểm tra các cột được nhắc trong tệp YAML có thật trong bảng; khai báo sai tên cột làm chương trình dừng ngay thay vì lỗi giữa chừng khi ghi. Thay đổi cột của bảng đã tồn tại vẫn phải thực hiện bằng ALTER TABLE thủ công. Bảng 4.4 tóm tắt các quy ước."],
["table", { caption: "Bảng 4.4. Quy ước bảng Iceberg", widths: [20, 80], rows: [
  ["Thành phần", "Quy ước"],
  ["Tên bảng", "lakehouse.<namespace>.<bảng>. Bronze và Silver dùng tên thực thể (customers, stores, products, sales); Gold dùng tiền tố dim_, fact_, agg_"],
  ["Định dạng", "Iceberg format v2 cho mọi bảng, tệp dữ liệu Parquet"],
  ["Cột kỹ thuật", "Bắt đầu bằng dấu gạch dưới. Bronze thêm 6 cột nguồn gốc (mục 4.2.4); Silver giữ năm cột trong số đó (trừ _file_date) và thêm _silver_updated_at; Gold có _source_system và _gold_loaded_at"],
  ["Phân vùng", "Bronze: days(_ingested_at). silver.sales và gold.fact_sales: months(order_date). quarantine.silver_rejects: days(_quarantined_at). Bảng danh mục, bảng chiều, bảng tổng hợp: không phân vùng"],
  ["Chế độ ghi", "Bronze và vùng cách ly: ghi thêm. Silver, Gold: MERGE INTO theo khóa. Bảng Gold khai báo copy-on-write cho merge, update, delete"],
  ["Snapshot", "Mỗi lần ghi tạo một snapshot; Silver, Gold lưu snapshot hiện hành trước khi ghi để quay về khi lỗi"],
]}],
["p", "Bronze phân vùng theo ngày nạp vì Silver luôn đọc Bronze theo thời điểm nạp, nên chỉ phải quét các phân vùng mới. silver.sales và fact_sales phân vùng theo tháng đặt hàng vì truy vấn phân tích chủ yếu lọc theo thời gian. Các bảng danh mục và bảng chiều nhỏ nên không phân vùng. Gold chọn copy-on-write: mỗi lần MERGE viết lại tệp chứa dòng thay đổi, đổi lại khi đọc không phải ghép thêm tệp xóa; cách này phù hợp với Gold vì bảng được đọc nhiều qua Trino nhưng chỉ ghi một lần mỗi ngày."],
["p", "Silver và Gold ghi theo trình tự “lưu snapshot, ghi, kiểm tra”: lấy snapshot_id hiện hành của bảng, ghi bằng MERGE, rồi chạy kiểm tra mức bảng. Nếu ghi lỗi hoặc kiểm tra không đạt, bảng được đưa về snapshot đã lưu bằng thủ tục rollback_to_snapshot của Iceberg; nếu trước đó bảng còn rỗng thì dữ liệu vừa ghi bị xóa. Snapshot của lần ghi thành công được lưu vào nhật ký chạy để tra cứu hoặc truy vấn lại trạng thái cũ. Việc dọn snapshot cũ và gộp tệp nhỏ thuộc phần bảo trì ở mục 5.6."],

// ═════════════════════════════════════════════ 4.2
["h2", "4.2. Tiếp nhận dữ liệu từ Oracle và CSV vào Bronze"],
["p", "Chặng Bronze đưa dữ liệu nguồn về lakehouse ở dạng gần nguồn nhất, chưa áp luật nghiệp vụ. Mỗi thực thể có một bảng Bronze dùng chung cho hai nguồn, phân biệt bằng cột _source_system. Chương trình bronze_ingestor.py chạy theo từng nguồn (--source oracle hoặc csv) và từng bảng (--tables). Trên Airflow, mỗi cặp (bảng, nguồn) là một task; task Oracle chạy trước task CSV của cùng bảng để hai nguồn không ghi đồng thời vào một bảng Iceberg. Hình 4.1 thể hiện sáu bước nạp một bảng."],
["img", `${HINH}/hinh-4-1-bronze.png`, "Hình 4.1. Các bước nạp một bảng nguồn vào Bronze", 15.5],

["h3", "4.2.1. Nạp theo cấu hình"],
["p", "Chương trình không viết cứng tên bảng hay tên cột nguồn. Tệp bronze_tables.yaml khai báo cho từng thực thể các nguồn của nó: với Oracle là tên bảng, cột mốc, số dòng mỗi lượt đọc và số luồng đọc; với CSV là thư mục tệp, ký tự phân cách và bảng mã. Mục columns ánh xạ cột đích Bronze với cột nguồn; mục constants gán giá trị cố định cho cột mà nguồn không có. Phần cấu hình chung (defaults) áp dụng cho mọi nguồn cùng loại và bị khai báo riêng của từng nguồn ghi đè. Bảng 4.5 minh họa cấu hình của thực thể customers."],
["table", { caption: "Bảng 4.5. Cấu hình nạp thực thể customers", widths: [20, 40, 40], rows: [
  ["Thuộc tính", "Nguồn Oracle", "Nguồn CSV"],
  ["Vị trí", "Bảng LAKEHOUSE.CUSTOMERS, kết nối JDBC tới XEPDB1", "Thư mục data/customers, tệp YYYY-MM-DD.csv"],
  ["Cột dữ liệu", "customer_key, gender, name, city, state_code, state, zip_code, country, continent, birthday, is_deleted, updated_at", "Như Oracle, trừ is_deleted"],
  ["Giá trị cố định", "Không có", "is_deleted = false"],
  ["Cột mốc", "updated_at", "Ngày trong tên tệp (_file_date)"],
  ["Đọc song song", "4 luồng, chia theo updated_at", "Theo tệp, do Spark tự chia"],
  ["Bảng đích", "lakehouse.bronze.customers, _source_system = 'oracle'", "lakehouse.bronze.customers, _source_system = 'csv'"],
]}],

["h3", "4.2.2. Đọc dữ liệu từ Oracle"],
["p", "Spark đọc Oracle qua JDBC với driver ojdbc11. Câu SELECT chỉ gồm các cột được ánh xạ cùng cột mốc, và điều kiện lọc theo mốc được ghép thẳng vào câu lệnh gửi tới Oracle, ví dụ:"],
["code", [
  "SELECT \"customer_key\", ..., \"updated_at\" FROM CUSTOMERS",
  "WHERE \"updated_at\" > TO_TIMESTAMP('2026-12-09 08:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF6')",
]],
["p", "Nhờ vậy Oracle chỉ trả các dòng mới hơn mốc thay vì chuyển cả bảng qua mạng rồi lọc ở Spark. Lần nạp đầu không có mốc nên câu lệnh không có điều kiện WHERE và đọc toàn bộ bảng. Mỗi lượt JDBC kéo 10.000 dòng (fetchsize). Tài khoản đọc Oracle lấy từ biến môi trường của container, không ghi trong mã nguồn."],
["p", "Với bảng lớn, chương trình đọc song song: chạy một truy vấn phụ lấy MIN và MAX của cột chia luồng trên đúng tập dữ liệu cần đọc, rồi để Spark chia khoảng [MIN, MAX] thành num_partitions đoạn, mỗi đoạn dùng một kết nối JDBC. Cấu hình hiện tại dùng 8 luồng cho SALES, 4 luồng cho CUSTOMERS và 1 luồng cho STORES, PRODUCTS; khi không có dòng mới thì chỉ đọc một luồng. Spark gửi biên của các đoạn xuống Oracle dưới dạng chuỗi, nên mỗi phiên JDBC được khởi tạo bằng lệnh ALTER SESSION đặt định dạng timestamp để Oracle hiểu đúng các biên này, tránh lỗi ORA-01843."],
["p", "Dòng bị xóa ở nguồn được Oracle đánh dấu bằng cờ is_deleted và cập nhật updated_at, nên được đọc như một thay đổi thông thường và đi tiếp xuống các tầng sau."],

["h3", "4.2.3. Đọc tệp CSV"],
["p", "Mỗi thư mục nguồn chứa các tệp đặt tên theo ngày dữ liệu YYYY-MM-DD.csv. Chương trình liệt kê thư mục, bỏ qua kèm cảnh báo các tệp sai mẫu tên, và chỉ đọc tệp có ngày trong tên lớn hơn mốc của nguồn CSV; khi xử lý lại thì đọc các tệp có ngày nằm trong khoảng yêu cầu. Không có tệp cần đọc thì bảng được đánh dấu bỏ qua mà không mở phiên đọc dữ liệu. Spark đọc mọi cột ở dạng chuỗi để giữ nguyên giá trị gốc, ví dụ số 0 đầu của mã bưu chính, và lấy tên tệp từ cột ẩn _metadata.file_name ghi vào _source_file; mười ký tự đầu của tên tệp trở thành _file_date, cũng là cột mốc của nguồn CSV."],

["h3", "4.2.4. Chuẩn hóa cấu trúc và cột metadata"],
["p", "Dữ liệu đọc được chuyển về đúng cấu trúc bảng Bronze: mỗi cột Bronze lấy giá trị từ cột nguồn được ánh xạ, từ hằng số, hoặc để NULL kèm cảnh báo nếu không có cả hai; cột nguồn không được ánh xạ bị bỏ qua, còn thiếu một cột nguồn được ánh xạ thì task thất bại. Giá trị được ép sang kiểu khai báo trong DDL. Trong cùng một lần quét dữ liệu, chương trình vừa đếm số dòng, vừa tính mốc mới, vừa đếm cho từng cột số giá trị có dữ liệu nhưng ép kiểu thành NULL (ví dụ quantity = “abc”). Bronze không loại dòng vì sai kiểu: giá trị đó thành NULL, được ghi cảnh báo, rồi bị luật bắt buộc có giá trị ở Silver đưa vào vùng cách ly. Cuối cùng, sáu cột metadata trong Bảng 4.6 được thêm vào cuối mỗi dòng."],
["table", { caption: "Bảng 4.6. Cột metadata của Bronze", widths: [20, 54, 13, 13], rows: [
  ["Cột", "Ý nghĩa", "Oracle", "CSV"],
  ["_ingested_at", "Thời điểm ghi vào Bronze; cột mốc của Silver", "Có", "Có"],
  ["_batch_code", "Mã lần chạy DAG (run_id của Airflow), dùng để truy vết", "Có", "Có"],
  ["_batch_id", "UUID của lần chạy chương trình", "Có", "Có"],
  ["_source_system", "Hệ nguồn: oracle hoặc csv", "Có", "Có"],
  ["_source_file", "Tên tệp nguồn", "NULL", "Có"],
  ["_file_date", "Ngày trong tên tệp; cột mốc của nguồn CSV", "NULL", "Có"],
]}],

["h3", "4.2.5. Ghi vào Bronze"],
["p", "Bronze chỉ ghi thêm: một dòng nguồn thay đổi ba lần sẽ có ba dòng ở Bronze, đủ để Silver dựng lịch sử. Ngoại lệ là lần nạp đầu của một nguồn: chương trình ghi đè có điều kiện theo _source_system, nên bảng chỉ chứa đúng một bản dữ liệu đầy đủ của nguồn đó và dữ liệu của nguồn kia không bị ảnh hưởng. Xử lý lại luôn ghi thêm. Sau khi ghi, snapshot_id mới, số dòng đọc và ghi, mốc trước và sau được ghi vào audit.etl_run_log; lần xử lý lại có load_mode = reload để phân biệt. Hình 4.2 minh họa nhật ký của các lần nạp Bronze."],
["fig", "[CẦN BỔ SUNG MINH CHỨNG] Ảnh kết quả truy vấn: SELECT target_table, source_system, load_mode, watermark_from, watermark_to, rows_read, rows_written, snapshot_id, status FROM iceberg.audit.etl_run_log WHERE job_name LIKE '%ingestor' ORDER BY started_at DESC LIMIT 8", "Hình 4.2. Nhật ký các lần nạp Bronze trong audit.etl_run_log", 800],
["p", "Nếu ở lần thử đầu tiên không bảng nào có dữ liệu mới, chương trình trả mã 99 để task được đánh dấu Skipped. Điều kiện “lần thử đầu tiên” là có chủ đích: nếu lần thử trước đã ghi được một phần rồi mới lỗi, lần thử lại phải báo thành công để bước Silver phía sau xử lý phần đã ghi. Chặng Bronze còn các giới hạn sau:"],
["ul", [
  "Không phát hiện được dòng bị xóa cứng (DELETE) ở Oracle, vì chương trình chỉ đọc dòng có updated_at mới hơn mốc.",
  "Dòng được ghi vào nguồn với updated_at cũ hơn mốc, hoặc tệp CSV của một ngày đã nạp được sửa lại, không được đọc trong lần nạp thường; cần chạy xử lý lại khoảng ngày đó.",
  "Chưa đối soát số dòng giữa Bronze và hệ nguồn; số dòng đọc được chỉ được ghi vào nhật ký.",
]],

// ═════════════════════════════════════════════ 4.3
["h2", "4.3. Xử lý từ Bronze sang Silver"],
["p", "Silver biến dữ liệu thô của hai nguồn thành một tập dữ liệu sạch và thống nhất cho từng thực thể: ba bảng danh mục customers, stores, products giữ lịch sử thay đổi theo SCD Type 2, bảng giao dịch sales giữ bản mới nhất theo SCD Type 1. Mỗi bảng là một lớp con của BaseSilver và chỉ viết hai phần: hàm transform() làm sạch và tạo cột Silver, thuộc tính rules khai báo luật kiểm tra từng dòng. Các bước chung nằm ở lớp cha nên mọi bảng đi qua cùng một quy trình tám bước (Hình 4.3):"],
["ul", [
  "**Bước 1–2:** tạo bảng Silver và vùng cách ly từ DDL nếu chưa có; đọc phần mới của Bronze theo mốc từng nguồn.",
  "**Bước 3–5:** làm sạch và sinh khóa; tách dòng đúng và dòng lỗi theo luật; loại dòng trùng.",
  "**Bước 6–8:** MERGE dòng đúng vào Silver; kiểm tra mức bảng; ghi dòng lỗi vào vùng cách ly. Bước 6–8 có lỗi thì bảng Silver được đưa về snapshot trước khi chạy.",
]],
["img", `${HINH}/hinh-4-3-silver.png`, "Hình 4.3. Quy trình xử lý một bảng từ Bronze sang Silver", 15.5],

["h3", "4.3.1. Đọc tăng dần từ Bronze"],
["p", "Silver đọc bảng Bronze của thực thể (chứa cả hai nguồn) với điều kiện: dòng của nguồn đã có mốc phải có _ingested_at lớn hơn mốc của nguồn đó; nguồn chưa có mốc thì lấy hết. Trước khi biến đổi, mỗi dòng được gắn thêm _natural_key (mã nghiệp vụ dạng JSON), _raw_payload (toàn bộ dòng Bronze dạng JSON, giữ cả giá trị NULL) và _source_table, vì bước làm sạch sau đó sẽ đổi tên và đổi giá trị cột trong khi vùng cách ly cần lưu dòng gốc để điều tra. Số dòng mới và mốc mới của từng nguồn được ghi vào nhật ký; không có dòng mới thì bảng được đánh dấu SKIPPED."],

["h3", "4.3.2. Làm sạch và chuẩn hóa"],
["p", "Quy tắc làm sạch được cài riêng cho từng bảng theo tài liệu thiết kế bảng của dự án (Bảng 4.7). Ở cả bốn bảng, cờ is_deleted bị thiếu được gán false. Cột luật kiểm tra chỉ nêu luật nào gắn vào bảng nào; ý nghĩa các mã DQ và cách đánh giá chất lượng được trình bày ở mục 5.3."],
["table", { caption: "Bảng 4.7. Quy tắc làm sạch và luật kiểm tra từng dòng ở Silver", widths: [11, 37, 26, 26], rows: [
  ["Bảng", "Làm sạch, chuẩn hóa", "Cột dẫn xuất", "Luật kiểm tra từng dòng"],
  ["customers", "Cắt khoảng trắng, chuỗi rỗng thành NULL; giới tính chỉ nhận Male, Female, còn lại là Unknown; tên thành phố viết hoa chữ đầu; mã bưu chính toàn số được bù số 0 đầu theo độ dài chuẩn (5 với Mỹ, Đức, Pháp, Ý; 4 với Úc); bang Napoli thiếu state_code được gán NA", "customer_id, customer_code", "customer_code, name không rỗng (DQ-01)"],
  ["stores", "Cắt khoảng trắng; cửa hàng mã 0 hoặc có country = Online là cửa hàng trực tuyến, diện tích gán 0", "store_id, store_type, store_name, store_size_tier (SMALL dưới 500 m², MEDIUM dưới 1.500 m², còn lại LARGE)", "Mã, quốc gia, bang không rỗng (DQ-01); cửa hàng vật lý có diện tích lớn hơn 0 (DQ-02)"],
  ["products", "Cắt khoảng trắng; giá bán, giá vốn ép DECIMAL(18,2)", "product_id, unit_margin_usd, margin_pct, price_tier (BUDGET dưới 50, MID_RANGE dưới 500, còn lại PREMIUM)", "8 cột bắt buộc (DQ-01); giá bán lớn hơn 0, giá vốn không âm (DQ-02); giá vốn không lớn hơn giá bán (DQ-03)"],
  ["sales", "Cắt khoảng trắng số đơn; ép kiểu mã và số lượng", "sales_line_id, order_id, sales_channel, effective_delivery_date, delivery_days, delivery_status, customer_id, store_id, product_id", "7 cột bắt buộc (DQ-01); số lượng lớn hơn 0 (DQ-02); mã khách, cửa hàng, sản phẩm phải có trong Silver (DQ-05)"],
]}],
["p", "Với bảng sales, kênh bán được suy ra từ mã cửa hàng: mã 0 là ONLINE, còn lại là IN_STORE. Ngày giao hiệu lực bằng ngày đặt với đơn tại cửa hàng (khách nhận hàng ngay) và bằng ngày giao của nguồn với đơn trực tuyến; delivery_days là số ngày giữa ngày đặt và ngày giao hiệu lực; trạng thái giao là IN_STORE_PICKUP, DELIVERED khi đã có ngày giao, hoặc PENDING. Một dòng có thể vi phạm nhiều luật cùng lúc; mọi luật vi phạm được ghi lại cùng dòng lỗi. Luật DQ-04 (ngày không ở tương lai) đã có trong danh mục luật nhưng chưa được gắn vào bảng nào."],

["h3", "4.3.3. Khóa thay thế và tra khóa ngoại"],
["p", "Hai nguồn dùng dải mã nghiệp vụ chồng nhau (cùng một customer_key có thể là hai khách khác nhau ở Oracle và CSV) và không có khóa định danh chung, nên Silver không hợp nhất bản ghi giữa hai nguồn mà sinh khóa thay thế riêng. customer_id, product_id, store_id là SHA-256 của chuỗi “hệ nguồn | mã nghiệp vụ”; sales_line_id là SHA-256 của “hệ nguồn | số đơn | số dòng”; order_id là SHA-256 của “hệ nguồn | số đơn”. Riêng cửa hàng trực tuyến (mã 0) dùng chung một khóa cho cả hai nguồn. Khóa băm có tính tất định: cùng một dòng nguồn luôn cho cùng một khóa, nên chạy lại không sinh khóa mới và MERGE luôn khớp đúng dòng. Mã nghiệp vụ gốc vẫn được giữ trong các cột *_code để đối chiếu với nguồn."],
["p", "Bảng sales tính khóa ứng viên của khách, cửa hàng và sản phẩm theo đúng công thức của bảng danh mục, rồi nối trái với phiên bản hiện tại (is_current) của ba bảng danh mục Silver; stores và products nhỏ nên được broadcast tới mọi executor. Khóa chỉ được gán khi tìm thấy trong danh mục; không tìm thấy thì khóa là NULL và luật DQ-05 đưa dòng vào vùng cách ly. Vì vậy danh mục phải được xử lý trước: Silver không chạy sales khi một trong ba bảng danh mục lỗi, tránh đưa nhầm đơn hàng hợp lệ vào vùng cách ly."],

["h3", "4.3.4. Loại trùng và ghi SCD Type 1"],
["p", "Trong một lô có thể có nhiều dòng cùng khóa, khi một dòng nguồn được sửa nhiều lần hoặc khi một khoảng ngày được nạp lại. Chương trình đánh số các dòng cùng khóa theo updated_at rồi _ingested_at giảm dần và giữ dòng đầu; khi hai dòng bằng nhau, thứ tự hệ nguồn quyết định để kết quả không đổi giữa các lần chạy. Với bảng SCD2, khóa loại trùng là cặp (khóa, valid_from) để mỗi lần thay đổi vẫn là một phiên bản riêng."],
["p", "Bảng sales ghi theo SCD Type 1 bằng MERGE INTO theo sales_line_id: dòng chưa có thì thêm; dòng đã có chỉ được cập nhật khi updated_at của bản mới lớn hơn hoặc bằng bản đang có. Điều kiện này ngăn một bản cũ hơn, chẳng hạn từ lần xử lý lại một ngày trước đó, ghi đè bản mới hơn. Mỗi dòng được ghi kèm thời điểm _silver_updated_at, là cột mốc của fact_sales."],

["h3", "4.3.5. Lưu lịch sử bằng SCD Type 2"],
["p", "Ba bảng danh mục lưu mỗi lần thay đổi thành một phiên bản với ba cột valid_from, valid_to và is_current. Lịch sử cần thiết vì nguồn chỉ giữ giá trị hiện hành, trong khi doanh thu phải tính theo giá tại ngày đặt hàng (mục 4.4.4). valid_from là updated_at của nguồn, hoặc thời điểm nạp nếu nguồn thiếu updated_at. Tệp silver_tables.yaml khai báo cho mỗi bảng danh sách cột theo dõi (tracked_columns); chỉ khi một trong các cột này đổi giá trị thì mới sinh phiên bản mới. Thuật toán chỉ xử lý các khóa có trong lô mới, gồm bốn bước:"],
["ul", [
  "**Gộp phiên bản:** lấy các phiên bản đang có trong Silver của những khóa vừa đến và gộp với phiên bản mới; nếu trùng (khóa, valid_from) thì lấy bản mới nhận.",
  "**Bỏ phiên bản không đổi:** sắp theo valid_from và so nội dung các cột theo dõi với phiên bản liền trước. Phiên bản mới giống hệt bản liền trước bị bỏ, nhưng bản được giữ nhận updated_at và thông tin nạp của dòng bị bỏ để lần sau không đọc lại dòng đó.",
  "**Tính lại hiệu lực:** valid_to bằng valid_from của phiên bản kế tiếp; phiên bản cuối có valid_to = NULL và is_current = true.",
  "**Chỉ ghi phần khác:** so với dữ liệu đang có, chỉ các dòng mới hoặc thay đổi được MERGE vào Silver theo cặp (khóa, valid_from).",
]],
["p", "Vì dòng thời gian của mỗi khóa được dựng lại mỗi khi có thay đổi, một phiên bản đến trễ (qua nguồn CSV hoặc xử lý lại) vẫn được chèn đúng vị trí và các khoảng hiệu lực xung quanh được tính lại (Bảng 4.8). Các trường hợp phiên bản đến trễ, xóa mềm rồi khôi phục, nội dung không đổi và chạy lại không ghi thêm dòng đều có kiểm thử tự động trong tests/silver/test_scd2.py."],
["table", { caption: "Bảng 4.8. Ví dụ phiên bản đến trễ của một khách hàng", widths: [30, 16, 20, 20, 14], rows: [
  ["Trạng thái", "city", "valid_from", "valid_to", "is_current"],
  ["Đang có trong Silver", "Boston", "01/01/2026", "01/03/2026", "false"],
  ["", "Chicago", "01/03/2026", "NULL", "true"],
  ["Lô mới (đến trễ)", "Denver", "01/02/2026", "", ""],
  ["Sau MERGE", "Boston", "01/01/2026", "**01/02/2026**", "false"],
  ["", "**Denver**", "**01/02/2026**", "**01/03/2026**", "**false**"],
  ["", "Chicago", "01/03/2026", "NULL", "true"],
], note: "Chữ đậm: hai dòng được ghi (Boston đổi valid_to, Denver là phiên bản mới); dòng Chicago không đổi nên không bị ghi lại." }],
["p", "Hình 4.4 cho thấy lịch sử phiên bản của một khách hàng trong silver.customers sau các lần nạp thực tế."],
["fig", "[CẦN BỔ SUNG MINH CHỨNG] Ảnh kết quả truy vấn: SELECT customer_code, _source_system, city, valid_from, valid_to, is_current FROM iceberg.silver.customers WHERE customer_code = <mã khách có nhiều phiên bản> ORDER BY valid_from", "Hình 4.4. Lịch sử phiên bản của một khách hàng trong silver.customers", 800],

["h3", "4.3.6. Kiểm tra sau ghi, vùng cách ly và quay lui"],
["p", "Dòng vi phạm luật từng dòng không làm task thất bại mà được ghi vào bảng chung quarantine.silver_rejects; cột table_rejects cho biết dòng thuộc bảng nào. Mỗi dòng lỗi lưu danh sách mã luật vi phạm (ví dụ DQ-02,DQ-05), lý do chi tiết, mã nghiệp vụ, toàn bộ dòng Bronze gốc dạng JSON và thông tin nạp; định danh _quarantine_id là SHA-256 của bảng nguồn và dòng gốc."],
["p", "Sau khi MERGE, chương trình kiểm tra lại trên các khóa vừa ghi: mỗi khóa phải có trong Silver (DQ-08); không trùng khóa (DQ-06), với SCD2 là không trùng cặp khóa và valid_from; với SCD2, mỗi khóa có đúng một phiên bản hiện tại (DQ-07). Kết quả mọi kiểm tra, kể cả khi đạt, được ghi vào audit.dq_check_results."],
["p", "Thứ tự ghi được chọn có chủ đích: Silver trước, kiểm tra, rồi mới đến vùng cách ly. Dòng lỗi cũng đẩy mốc đọc của Silver (mục 4.1.3), nên nếu ghi vùng cách ly trước mà Silver sau đó lỗi và bị quay lui, lần chạy sau sẽ bỏ qua luôn các dòng đúng của lô. Với thứ tự hiện tại, khi ghi hoặc kiểm tra lỗi, Silver được đưa về snapshot trước khi chạy và vùng cách ly chưa bị ghi, nên mốc lùi về như cũ và lần chạy lại xử lý đúng lô đó từ đầu."],
["p", "Khi nguồn sửa một dòng lỗi, dòng đã sửa có updated_at mới nên được nạp lại như một thay đổi thông thường. Bản ghi cũ trong vùng cách ly vẫn giữ trạng thái PENDING: hệ thống chưa có cơ chế đánh dấu hoặc xử lý lại tự động các dòng này **[ĐỀ XUẤT]**. Cách theo dõi và xử lý dữ liệu lỗi được trình bày ở mục 5.3.7."],

// ═════════════════════════════════════════════ 4.4
["h2", "4.4. Xây dựng tầng Gold"],
["p", "Gold tổ chức dữ liệu theo mô hình star schema để phục vụ truy vấn phân tích. Mỗi bảng là một lớp con của BaseGold và chỉ viết hàm build() đọc Silver, tính ra các cột của bảng; các bước chung gồm tạo bảng, lọc dòng thay đổi, MERGE, kiểm tra và quay lui nằm ở lớp cha. Thứ tự chạy là bốn bảng chiều, rồi fact_sales, cuối cùng là agg_customer_segment."],

["h3", "4.4.1. Mô hình dữ liệu"],
["p", "Mô hình gồm bảng sự kiện fact_sales, bốn bảng chiều dim_date, dim_customers, dim_stores, dim_products và bảng tổng hợp agg_customer_segment nối 1-1 với dim_customers (Hình 4.5). Bảng chiều chỉ giữ phiên bản hiện tại (SCD Type 1) vì lịch sử đã nằm ở Silver, còn thuộc tính duy nhất cần lấy theo thời điểm là giá, đã được chụp vào dòng sự kiện. Phân khúc khách hàng phụ thuộc doanh thu nên không đặt trong dim_customers mà tách ra bảng tổng hợp; nhờ đó mọi bảng chiều chạy được trước fact_sales."],
["img", `${HINH}/hinh-4-5-gold-erd.png`, "Hình 4.5. Mô hình dữ liệu tầng Gold", 15.5],

["h3", "4.4.2. Grain và khóa"],
["table", { caption: "Bảng 4.9. Grain và khóa của các bảng Gold", widths: [18, 24, 15, 18, 25], rows: [
  ["Bảng", "Grain", "Khóa chính", "Khóa nghiệp vụ", "Khóa ngoại, phân vùng"],
  ["fact_sales", "Một dòng hàng của một đơn, theo từng nguồn", "sales_line_id", "order_number, line_item, _source_system", "order_date_key, delivery_date_key, customer_id, store_id, product_id; months(order_date)"],
  ["dim_date", "Một ngày", "date_key (INT yyyyMMdd)", "full_date", "Không phân vùng"],
  ["dim_customers", "Một khách hàng, bản hiện tại", "customer_id", "customer_code, _source_system", "Không phân vùng"],
  ["dim_stores", "Một cửa hàng, bản hiện tại", "store_id", "store_code, _source_system", "Không phân vùng"],
  ["dim_products", "Một SKU, bản hiện tại", "product_id", "product_code, _source_system", "Không phân vùng"],
  ["agg_customer_segment", "Một khách hàng", "customer_id", "Như dim_customers", "customer_id nối 1-1 dim_customers"],
]}],
["p", "Khóa chính của Gold dùng lại khóa thay thế đã sinh ở Silver (mục 4.3.3), không sinh khóa mới, nên một dòng Gold truy ngược được về Silver và Bronze bằng cùng một giá trị. Riêng dim_date dùng khóa số dạng yyyyMMdd, được tính bằng cùng một hàm ở dim_date và fact_sales nên khóa ngoại luôn khớp. order_id là chiều suy biến (degenerate dimension) trong fact_sales, dùng để đếm số đơn bằng COUNT(DISTINCT order_id). Bảng chiều giữ cả dòng đã xóa mềm để khóa ngoại từ các dòng bán cũ không bị mất."],

["h3", "4.4.3. Bảng chiều"],
["ul", [
  "**dim_date:** lịch liên tục sinh bằng hàm sequence của Spark SQL, từ ngày 1/1 của năm nhỏ nhất giữa ngày đặt hàng và ngày mở cửa hàng đến hết năm thứ hai sau ngày đặt hàng lớn nhất; gồm năm, quý, tháng, tuần, thứ và các cờ cuối tuần, đầu tháng, cuối tháng.",
  "**dim_customers:** bản hiện tại của silver.customers, thêm tuổi tính theo ngày chạy và nhóm tuổi (<25, 25-34, 35-44, 45-54, 55-64, 65+, Unknown khi thiếu ngày sinh). Họ tên, ngày sinh và mã bưu chính được đánh dấu là dữ liệu cá nhân trong chú thích cột.",
  "**dim_stores:** bản hiện tại của silver.stores, thêm cờ is_online, tuổi cửa hàng tính theo năm và cờ is_default_open_date đánh dấu cửa hàng có ngày mở 01/01/2010, giá trị nghi là mặc định khi nguồn thiếu ngày mở.",
  "**dim_products:** bản hiện tại của silver.products, giữ đủ SKU kể cả chưa bán hoặc đã xóa mềm, kèm biên lợi nhuận và phân khúc giá đã tính ở Silver.",
]],
["p", "Bảng chiều ghi theo chế độ upsert: build() tính lại toàn bộ bảng, chương trình ép kết quả về đúng kiểu của bảng đích rồi lấy phần chênh lệch với dữ liệu đang có (phép EXCEPT trên mọi cột trừ _gold_loaded_at), và chỉ MERGE các dòng mới hoặc thay đổi. Không có thay đổi thì bảng được đánh dấu SKIPPED và không sinh snapshot mới; vì vậy _gold_loaded_at phản ánh lần cuối dòng thực sự thay đổi. Tuổi khách hàng và tuổi cửa hàng phụ thuộc ngày chạy, nên các dòng này được ghi lại định kỳ dù nguồn không đổi."],

["h3", "4.4.4. Bảng sự kiện fact_sales"],
["p", "fact_sales nạp tăng dần: chỉ đọc các dòng silver.sales có _silver_updated_at lớn hơn mốc trong fact_sales, rồi xử lý qua ba bước."],
["ul", [
  "**Gắn giá theo ngày đặt hàng.** Lịch sử SCD2 của silver.products được chuyển thành các khoảng ngày [price_from, price_to) cho từng phiên bản giá. Mỗi dòng bán nối với phiên bản có khoảng chứa ngày đặt hàng; đơn đặt trước phiên bản đầu tiên lấy giá của phiên bản đầu tiên; giá đổi nhiều lần trong một ngày thì đơn của ngày đó lấy giá cuối ngày. Phép nối là left join: dòng không tìm được giá không bị mất âm thầm mà làm lần ghi thất bại do vi phạm ràng buộc NOT NULL.",
  "**Tính chỉ tiêu.** gross_revenue_usd = quantity × unit_price_usd; total_cost_usd = quantity × unit_cost_usd; gross_profit_usd = quantity × (unit_price_usd − unit_cost_usd), kiểu DECIMAL(18,2). Các tỷ lệ như biên lợi nhuận không lưu mà tính khi truy vấn, để phép cộng dồn luôn đúng.",
  "**Sinh khóa ngày** cho ngày đặt hàng và ngày giao hiệu lực.",
]],
["p", "Giá chỉ được chụp một lần: khi một dòng vào Gold lần đầu, unit_price_usd, unit_cost_usd và price_snapshot_at được ghi. Khi dòng đó thay đổi ở Silver, chẳng hạn sửa số lượng hoặc bị xóa mềm, MERGE cập nhật mọi cột trừ ba cột giá đã chụp và tính lại chỉ tiêu bằng số lượng mới nhân giá đã chụp; MERGE chỉ cập nhật khi _silver_updated_at của bản mới lớn hơn bản đang có. Nhờ vậy số liệu của kỳ đã báo cáo không đổi khi giá sản phẩm thay đổi về sau. Bảng 4.10 minh họa với sản phẩm P1 có giá 80 USD từ 01/01/2019 và tăng lên 100 USD từ 01/01/2021."],
["table", { caption: "Bảng 4.10. Ví dụ gắn giá theo ngày đặt hàng", widths: [16, 20, 40, 24], rows: [
  ["Dòng bán", "Ngày đặt", "Phiên bản giá áp dụng", "unit_price_usd"],
  ["Đơn A", "15/01/2020", "Phiên bản 1 [01/01/2019, 01/01/2021)", "80"],
  ["Đơn B", "01/02/2021", "Phiên bản 2 [01/01/2021, NULL)", "100"],
  ["Đơn C", "10/06/2018", "Trước phiên bản đầu tiên, lấy phiên bản 1", "80"],
]}],

["h3", "4.4.5. Bảng tổng hợp agg_customer_segment"],
["p", "Bảng tính cho mỗi khách hiện có ở silver.customers, kể cả khách chưa mua: số đơn (COUNT DISTINCT order_id), doanh thu trọn đời, ngày mua đầu tiên và gần nhất, dựa trên fact_sales sau khi bỏ dòng xóa mềm. Phân khúc được xét theo thứ tự ưu tiên: REGISTERED_ONLY nếu chưa có đơn; VIP nếu thuộc nhóm 10% doanh thu cao nhất trong số khách đã mua; ONE_TIME nếu có đúng một đơn; còn lại là REPEAT. Hạng doanh thu được tính bằng percent_rank trong cùng hệ nguồn vì hai nguồn là hai tập khách khác nhau; ngưỡng 10% là tham số vip_top_pct trong gold_tables.yaml. Bảng được tính lại toàn bộ và ghi theo chế độ upsert như bảng chiều."],

["h3", "4.4.6. Ghi và kiểm tra tầng Gold"],
["p", "Gold có hai chế độ ghi khai báo trong gold_tables.yaml, đều là MERGE INTO theo khóa chính và không ghi đè cả bảng: upsert cho bảng chiều và bảng tổng hợp, merge cho fact_sales. Lần nạp đầu khi bảng còn rỗng thì ghi thẳng. Sau khi ghi, chương trình kiểm tra không trùng khóa trên các khóa vừa ghi (DQ-06) và đối soát với bảng Silver nguồn theo từng hệ nguồn (DQ-08): bảng chiều (trừ dim_date) và bảng tổng hợp so số dòng với phiên bản hiện tại của Silver; fact_sales so số dòng và tổng quantity với silver.sales ở mức BLOCKER. Đối soát chạy cả khi không có gì mới để phát hiện Gold lệch Silver. Không đạt thì bảng quay về snapshot trước và bảng phụ thuộc không chạy, ví dụ agg_customer_segment khi fact_sales lỗi. Hình 4.6 minh họa kết quả kiểm tra của tầng Gold; chi tiết đối soát được trình bày ở mục 5.3.6. Ghi đè theo phân vùng cho các bảng tổng hợp lớn trong tương lai là hướng phát triển **[ĐỀ XUẤT]**."],
["fig", "[CẦN BỔ SUNG MINH CHỨNG] Ảnh kết quả truy vấn: SELECT table_name, rule_code, check_name, severity, status, expected_value, actual_value, details FROM iceberg.audit.dq_check_results WHERE layer = 'gold' ORDER BY checked_at DESC LIMIT 10", "Hình 4.6. Kết quả kiểm tra tầng Gold trong audit.dq_check_results", 800],

// ═════════════════════════════════════════════ 4.5
["h2", "4.5. Truy vấn dữ liệu bằng Trino và Superset SQL Lab"],
["h3", "4.5.1. Kết nối Trino với lakehouse"],
["p", "Trino đọc bảng Iceberg qua catalog iceberg, trỏ tới cùng Iceberg REST Catalog và MinIO mà Spark dùng để ghi, nên thấy dữ liệu mới ngay sau mỗi commit mà không cần đồng bộ metadata. Tên bảng trên Trino có dạng iceberg.<namespace>.<bảng>, ví dụ iceberg.gold.fact_sales. Trino còn có catalog oracle (JDBC) để đối chiếu trực tiếp với hệ nguồn. Máy khách kết nối qua HTTPS cổng 8443 và xác thực bằng mật khẩu; cổng HTTP chỉ dùng nội bộ cho việc phát hiện nút và kiểm tra tình trạng dịch vụ. Mỗi truy vấn được giới hạn 640 MB bộ nhớ. Quyền truy cập được khai báo theo catalog trong tệp rules.json (Bảng 4.11)."],
["table", { caption: "Bảng 4.11. Phân quyền catalog trên Trino", widths: [34, 22, 22, 22], rows: [
  ["Tài khoản", "iceberg", "oracle", "system"],
  ["superset_service, airflow_service", "Chỉ đọc", "Không có quyền", "Chỉ đọc"],
  ["Tài khoản khác", "Toàn quyền", "Chỉ đọc", "Chỉ đọc"],
]}],

["h3", "4.5.2. Superset SQL Lab"],
["p", "Superset kết nối Trino bằng tài khoản dịch vụ superset_service qua chuỗi kết nối trino://superset_service@trino:8443/iceberg, xác thực chứng chỉ bằng CA riêng của Trino. Kết nối được đăng ký bằng script dang_ky_trino_superset.py, chạy lại nhiều lần không tạo trùng, và được bật cho SQL Lab. Người dùng viết truy vấn trên SQL Lab, lưu truy vấn và xuất kết quả ra tệp CSV; dự án không xây dựng dashboard nghiệp vụ. Vì Superset chỉ dùng một tài khoản dịch vụ chỉ đọc, người dùng Superset không thể ghi hay xóa dữ liệu trong lakehouse. Phân quyền chi tiết theo từng người dùng trên Superset [CẦN XÁC MINH]."],

["h3", "4.5.3. Truy vấn mẫu"],
["p", "Bảng 4.12 liệt kê các truy vấn mẫu đáp ứng những yêu cầu nghiệp vụ ở Bảng 1.3. Mọi truy vấn trên fact_sales lọc bỏ dòng đã xóa mềm. Truy vấn Q1 và Q4 được trình bày dưới bảng; kết quả của Q1 trên SQL Lab ở Hình 4.7."],
["table", { caption: "Bảng 4.12. Truy vấn mẫu trên tầng Gold", widths: [7, 38, 37, 18], rows: [
  ["Mã", "Câu hỏi", "Bảng sử dụng", "Yêu cầu"],
  ["Q1", "Doanh thu, lợi nhuận gộp và số đơn theo tháng và ngành hàng", "fact_sales, dim_date, dim_products", "YN1, YN2"],
  ["Q2", "Doanh thu bình quân mỗi cửa hàng theo quy mô diện tích", "fact_sales, dim_stores", "YN3"],
  ["Q3", "Số khách và doanh thu theo nhóm tuổi và phân khúc", "agg_customer_segment, dim_customers", "YN4"],
  ["Q4", "Lịch sử các lần ghi của fact_sales, dùng để truy vết hoặc đọc lại trạng thái cũ", "fact_sales$snapshots", "YN6"],
]}],
["code", [
  "-- Q1. Doanh thu, lợi nhuận gộp và số đơn theo tháng và ngành hàng",
  "SELECT d.year_month, p.category,",
  "       SUM(f.gross_revenue_usd)   AS revenue_usd,",
  "       SUM(f.gross_profit_usd)    AS gross_profit_usd,",
  "       COUNT(DISTINCT f.order_id) AS orders",
  "FROM iceberg.gold.fact_sales f",
  "JOIN iceberg.gold.dim_date d     ON f.order_date_key = d.date_key",
  "JOIN iceberg.gold.dim_products p ON f.product_id = p.product_id",
  "WHERE NOT f.is_deleted",
  "GROUP BY d.year_month, p.category",
  "ORDER BY d.year_month, revenue_usd DESC;",
  "",
  "-- Q2. Doanh thu bình quân mỗi cửa hàng theo quy mô diện tích",
  "SELECT s.store_size_tier,",
  "       COUNT(DISTINCT s.store_id) AS stores,",
  "       SUM(f.gross_revenue_usd) / COUNT(DISTINCT s.store_id) AS revenue_per_store",
  "FROM iceberg.gold.fact_sales f",
  "JOIN iceberg.gold.dim_stores s ON f.store_id = s.store_id",
  "WHERE NOT f.is_deleted AND NOT s.is_online",
  "GROUP BY s.store_size_tier;",
  "",
  "-- Q3. Số khách và doanh thu theo nhóm tuổi và phân khúc",
  "SELECT c.age_group, a.customer_segment,",
  "       COUNT(*) AS customers, SUM(a.lifetime_revenue_usd) AS lifetime_revenue",
  "FROM iceberg.gold.dim_customers c",
  "JOIN iceberg.gold.agg_customer_segment a ON c.customer_id = a.customer_id",
  "WHERE NOT c.is_deleted",
  "GROUP BY c.age_group, a.customer_segment;",
  "",
  "-- Q4. Lịch sử snapshot của fact_sales",
  "SELECT committed_at, snapshot_id, operation",
  "FROM iceberg.gold.\"fact_sales$snapshots\"",
  "ORDER BY committed_at DESC;",
]],
["p", "Một snapshot_id lấy từ Q4 có thể dùng với mệnh đề FOR VERSION AS OF của Trino để đọc lại fact_sales đúng như sau một lần ghi trước đó, phục vụ đối chiếu khi số liệu thay đổi giữa hai lần báo cáo."],
["fig", "[CẦN BỔ SUNG MINH CHỨNG] Ảnh màn hình Superset SQL Lab chạy truy vấn Q1", "Hình 4.7. Truy vấn Q1 trên Superset SQL Lab", 800],

["h3", "4.5.4. Đánh giá khả năng khai thác từ mô hình Gold"],
["p", "Mô hình Gold đủ để trả lời các yêu cầu YN1–YN4 và YN6 bằng SQL trên fact_sales, bốn bảng chiều và agg_customer_segment, mà không cần đọc Bronze hay hệ nguồn. Grain một dòng hàng cho phép cộng dồn doanh thu, lợi nhuận và số đơn theo bất kỳ tổ hợp chiều nào; giá đã chụp bảo đảm số liệu kỳ cũ không đổi khi danh mục thay giá; phân khúc và nhóm tuổi nằm sẵn trên bảng chiều hoặc bảng tổng hợp. Lịch sử thay đổi khách hàng, cửa hàng, sản phẩm không nằm ở Gold mà truy vấn trên Silver (SCD Type 2), đúng vai trò từng tầng đã nêu ở mục 2.4. Hạn chế khi khai thác: bảng chiều chỉ phản ánh phiên bản hiện tại nên phân tích “khách ở thành phố nào vào ngày bán” phải nối về Silver; fact_sales và agg_customer_segment là hai commit riêng nên trong khoảng giữa hai lần ghi, phân khúc có thể chưa khớp dòng bán mới nhất."],
];
