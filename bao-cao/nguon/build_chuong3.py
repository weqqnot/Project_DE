from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_CELL_VERTICAL_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.enum.section import WD_SECTION

OUT = r"D:\Learning\Học\DE\slide TPBank\project-de\bao-cao\Chuong-3-Xay-dung-va-trien-khai.docx"

doc = Document()
sec = doc.sections[0]
sec.page_width, sec.page_height = Inches(8.27), Inches(11.69)
sec.top_margin, sec.bottom_margin = Inches(.72), Inches(.72)
sec.left_margin, sec.right_margin = Inches(.82), Inches(.72)
sec.header_distance, sec.footer_distance = Inches(.35), Inches(.35)

styles = doc.styles
normal = styles['Normal']
normal.font.name = 'Times New Roman'; normal.font.size = Pt(10.5); normal.font.color.rgb = RGBColor(35, 43, 52)
normal._element.rPr.rFonts.set(qn('w:eastAsia'), 'Times New Roman')
normal.paragraph_format.space_after = Pt(4.5); normal.paragraph_format.line_spacing = 1.08
for name, size, color in [('Title', 22, '17365D'), ('Heading 1', 16, '17365D'), ('Heading 2', 12, '1F4E79'), ('Heading 3', 10.5, '365F91')]:
    st = styles[name]
    st.font.name = 'Times New Roman'; st.font.size = Pt(size); st.font.bold = True; st.font.color.rgb = RGBColor.from_string(color)
    st._element.rPr.rFonts.set(qn('w:eastAsia'), 'Times New Roman')
    st.paragraph_format.keep_with_next = True
    st.paragraph_format.space_before = Pt(10 if name != 'Title' else 0)
    st.paragraph_format.space_after = Pt(4)
styles['Heading 1'].paragraph_format.page_break_before = True

def shade(cell, fill):
    tcPr = cell._tc.get_or_add_tcPr(); shd = OxmlElement('w:shd'); shd.set(qn('w:fill'), fill); tcPr.append(shd)

def set_repeat_table_header(row):
    trPr = row._tr.get_or_add_trPr(); el = OxmlElement('w:tblHeader'); el.set(qn('w:val'), 'true'); trPr.append(el)

def cell_text(cell, value, bold=False, color=None, size=9):
    cell.text = ''
    p = cell.paragraphs[0]; p.paragraph_format.space_after = Pt(1); p.paragraph_format.line_spacing = 1.0
    r = p.add_run(str(value)); r.bold = bold; r.font.name = 'Times New Roman'; r.font.size = Pt(size)
    r._element.get_or_add_rPr().rFonts.set(qn('w:eastAsia'), 'Times New Roman')
    if color: r.font.color.rgb = RGBColor.from_string(color)
    cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER

def table(headers, rows, widths=None):
    t = doc.add_table(rows=1, cols=len(headers)); t.alignment = WD_TABLE_ALIGNMENT.CENTER; t.style = 'Table Grid'; t.autofit = False
    for i,h in enumerate(headers):
        cell_text(t.rows[0].cells[i],h,True,'FFFFFF',9); shade(t.rows[0].cells[i],'1F4E79')
    set_repeat_table_header(t.rows[0])
    for ri,row in enumerate(rows):
        cells=t.add_row().cells
        for i,val in enumerate(row):
            cell_text(cells[i],val,size=8.7)
            if ri%2==1: shade(cells[i],'F1F5F9')
    if widths:
        for row in t.rows:
            for i,w in enumerate(widths): row.cells[i].width = Inches(w)
    doc.add_paragraph().paragraph_format.space_after=Pt(0)
    return t

def para(text, boldlead=None):
    p=doc.add_paragraph()
    if boldlead and text.startswith(boldlead):
        p.add_run(boldlead).bold=True; p.add_run(text[len(boldlead):])
    else: p.add_run(text)
    return p

def bullets(items):
    for x in items:
        p=doc.add_paragraph(style='List Bullet'); p.paragraph_format.space_after=Pt(2); p.add_run(x)

def code(text):
    p=doc.add_paragraph(); p.paragraph_format.left_indent=Inches(.18); p.paragraph_format.space_before=Pt(2); p.paragraph_format.space_after=Pt(5)
    p.paragraph_format.keep_together=True
    r=p.add_run(text); r.font.name='Consolas'; r.font.size=Pt(8.5); r.font.color.rgb=RGBColor(43,73,112)
    return p

def h3(title, text=None):
    doc.add_heading(title,level=3)
    if text: para(text)

# Title block
p=doc.add_paragraph(style='Title'); p.alignment=WD_ALIGN_PARAGRAPH.CENTER; p.add_run('CHƯƠNG 3\nXÂY DỰNG VÀ TRIỂN KHAI NỀN TẢNG DỮ LIỆU')
p=doc.add_paragraph(); p.alignment=WD_ALIGN_PARAGRAPH.CENTER; p.paragraph_format.space_after=Pt(14)
r=p.add_run('Nền tảng Lakehouse bán lẻ với Docker, Apache Iceberg và Apache Spark'); r.italic=True; r.font.size=Pt(11); r.font.color.rgb=RGBColor(89,101,114)

para('Chương này mô tả cách hiện thực môi trường Lakehouse của dự án trên một máy triển khai dùng Docker Desktop. Hệ thống nhận dữ liệu từ Oracle Database và các tệp CSV, xử lý theo ba tầng Bronze, Silver, Gold bằng Spark, lưu bảng Iceberg trên MinIO, quản lý danh mục bằng Iceberg REST Catalog và PostgreSQL; Trino cung cấp truy vấn SQL, còn Airflow điều phối các job. Cấu hình được tổ chức trong docker-compose.yml và các thư mục infrastructure/, src/, data/.')
para('Các phiên bản, cổng, giới hạn tài nguyên và đường dẫn trong chương được đối chiếu với cấu hình hiện có của dự án. Các bước kiểm chứng nêu lệnh, đầu ra kỳ vọng và tiêu chí chấp nhận; đây là quy trình tái lập, không phải số đo hiệu năng hoặc biên bản chạy trên máy cụ thể.')

doc.add_heading('3.1. Thiết lập môi trường triển khai',level=1)
para('Môi trường được thiết kế cho triển khai phục vụ học tập, phát triển và kiểm chứng tích hợp trên một máy Windows. Docker Compose gom dịch vụ vào cùng một stack để có thể dựng lại nhất quán; dữ liệu quan trọng được tách khỏi vòng đời container bằng named volume.')
h3('3.1.1. Cấu hình phần cứng và tài nguyên hệ thống','Tài liệu cài đặt của dự án đặt mức RAM máy tối thiểu 12 GB, khuyến nghị 16 GB trở lên; Docker Desktop chạy backend WSL 2 và cần được cấp tối thiểu 8 GB RAM. Ổ đĩa trống tối thiểu là 40 GB, trong đó lần tải image đầu tiên có thể chiếm khoảng 18 GB. Các mức này là điều kiện chuẩn bị môi trường, không phải kết quả đo tải.')
table(['Tài nguyên','Mức cấu hình','Căn cứ sử dụng'],[
('Hệ điều hành','Windows với Docker Desktop, backend WSL 2','Các lệnh triển khai và ánh xạ thư mục được hướng dẫn cho PowerShell.'),
('RAM máy','Tối thiểu 12 GB; khuyến nghị 16 GB','Đủ chỗ cho Docker và hệ điều hành; nếu chỉ có 8 GB dành cho Docker, cần giới hạn dịch vụ chạy đồng thời.'),
('RAM Docker','Tối thiểu 8 GB; swap 4 GB theo hướng dẫn','Các mem_limit là trần riêng từng container, tổng trần lớn hơn RAM Docker do không phải mọi dịch vụ luôn dùng hết.'),
('Ổ đĩa','Ít nhất 40 GB còn trống','Phục vụ tải image, image tự build, volume cơ sở dữ liệu, object và log.'),
('CPU','Spark worker: 2 core','Worker chạy executor với 2 core; Airflow giới hạn pool Spark một slot để các job xử lý lần lượt.'),
('Công cụ máy chủ','Git for Windows, Docker Compose >= 2.24, Python 3','Git lấy mã nguồn; Compose dựng dịch vụ; Python chạy script hỗ trợ và kiểm tra.')], [1.15,2.15,3.75])
para('Giới hạn cụ thể được gán theo vai trò: Oracle XE 2,5 GB; MinIO 1 GB; PostgreSQL 1 GB; Spark worker 3,5 GB; Airflow scheduler 3 GB; Trino 1,5 GB. Đây là giới hạn bộ nhớ container trong Compose, không phải mức tiêu thụ quan sát được. Khi RAM Docker hạn chế, tài liệu cài đặt khuyến nghị dừng Trino và các dịch vụ Superset trong lúc chạy pipeline nặng.')

h3('3.1.2. Môi trường phần mềm và công cụ triển khai','Các thành phần được ghim phiên bản trong Dockerfile, image hoặc cấu hình phụ thuộc để giảm khác biệt giữa các lần dựng. Thành phần xử lý chạy trong container; máy Windows chủ yếu cung cấp Docker, Git, Python và dữ liệu CSV đầu vào.')
table(['Thành phần','Phiên bản/cấu hình dự án','Vai trò'],[
('Docker Compose','Compose V2, yêu cầu >= 2.24.0','Mô tả, build và điều phối 19 service.'),
('Apache Spark','3.5.5; Java 17; Python 3.12 trên worker','Xử lý dữ liệu phân tán ở chế độ standalone.'),
('Apache Iceberg','Runtime Spark 1.6.1; REST service 1.6.0','Định dạng bảng giao dịch và API catalog.'),
('Apache Airflow','2.9.3; LocalExecutor','Lập lịch, theo dõi DAG và gọi spark-submit.'),
('Trino','455','Truy vấn SQL qua Iceberg REST và Oracle connector.'),
('PostgreSQL','16.16 Alpine','Metadata backend của catalog, Airflow và Superset.'),
('MinIO','Bitnami legacy 2025.4.22','S3-compatible object storage cho dữ liệu và metadata Iceberg.'),
('Oracle XE','21-slim','Nguồn quan hệ mẫu; Spark dùng ojdbc11 23.4.0.24.05.'),
('Apache Superset','3.1.0','SQL Lab và giao diện khai thác qua Trino.')], [1.3,2.2,3.55])
para('Các công cụ làm việc với repo gồm PowerShell, Git, Docker CLI/Compose và Python 3. Các cổng giao diện được bind trên 127.0.0.1 nhằm giới hạn truy cập ở máy chủ. Cấu hình mật khẩu và khoá không viết trực tiếp vào mã nguồn; chúng được cung cấp qua .env cục bộ và các tệp xác thực riêng bị Git bỏ qua.')

h3('3.1.3. Cấu trúc và tổ chức các thành phần dự án')
table(['Đường dẫn','Nội dung và trách nhiệm'],[
('docker-compose.yml','Khai báo service, image, build, mạng, volume, biến môi trường, health check và giới hạn tài nguyên.'),
('infrastructure/spark/','Dockerfile và spark-defaults.conf cho Spark, Iceberg, REST Catalog, MinIO và Python.'),
('infrastructure/airflow/','Dockerfile, DAG, plugin SparkJobOperator, cấu hình và log Airflow.'),
('infrastructure/trino/etc/','Cấu hình node, JVM, coordinator và catalog Iceberg/Oracle.'),
('infrastructure/minio/','init-minio.sh tạo bucket, versioning, lifecycle và tài khoản ứng dụng.'),
('infrastructure/postgres/init/','SQL khởi tạo các role và database phục vụ từng ứng dụng.'),
('src/','Mã ETL: ingestion, transform, serving, cấu hình bảng, DDL và các tiện ích dùng chung.'),
('data/','Tệp CSV nguồn theo thư mục thực thể; được mount chỉ đọc vào container xử lý.'),
('docs/','Hướng dẫn cài đặt, cấu hình, kiến trúc, vận hành, kiểm tra và xử lý sự cố.'),
('backups/','Đích lưu bản dump PostgreSQL được tạo định kỳ trên máy triển khai.')], [2.0,5.05])
para('Tách cấu hình hạ tầng khỏi mã ETL giúp thay đổi cách triển khai mà không phải sửa từng job. Các script nạp, biến đổi và phục vụ được tổ chức theo tầng; DAG và plugin nằm riêng trong Airflow, còn các tệp cấu hình Trino, Spark và MinIO được mount hoặc đóng gói trong image tương ứng.')

h3('3.1.4. Quản lý phiên bản và thư viện phụ thuộc')
para('Phiên bản dịch vụ được ghim trong docker-compose.yml và Dockerfile. Thư viện Python cài trong image Airflow hoặc liệt kê trong requirements.txt; các thư viện JVM cần cho Spark được tải lúc build image và kiểm tra SHA-256 trước khi sử dụng. Cách đóng gói này tránh phụ thuộc vào Maven trong thời điểm submit job.')
table(['Thư viện','Phiên bản','Phạm vi'],[
('pyspark','3.5.5','Driver trong Airflow và môi trường Python của job.'),
('apache-airflow-providers-apache-spark','5.2.1','Provider hỗ trợ kết nối/submit Spark.'),
('trino','0.328.0','Client Python dùng trong DAG/script.'),
('PyYAML','6.0.2','Đọc cấu hình YAML của pipeline.'),
('docker','7.1.0','Thư viện Python dùng trong công cụ giám sát.'),
('Iceberg Spark runtime + AWS bundle','1.6.1','Tích hợp Spark SQL, Iceberg và S3 FileIO.'),
('ojdbc11','23.4.0.24.05','Kết nối JDBC từ Spark đến Oracle.')], [2.45,1.5,3.1])
para('requirements.txt hiện ghi các thư viện Python ở mức repo; các phụ thuộc cần thiết để chạy scheduler và submit job được khóa bổ sung trong Dockerfile Airflow. Khi nâng phiên bản Spark hoặc Iceberg cần đồng bộ runtime JAR, AWS bundle, cấu hình catalog và tương thích Java/Python giữa driver với worker.')

doc.add_heading('3.2. Triển khai hạ tầng Docker',level=1)
para('Docker Compose triển khai các dịch vụ dưới dạng container trong một project. Nhóm dùng các image có sẵn cho PostgreSQL, MinIO, Oracle, Trino và Airflow; riêng Spark, Airflow và Superset được build image tùy chỉnh để cài đúng runtime và thư viện cần thiết. Các service khởi tạo dữ liệu như minio-init và airflow-init chạy theo điều kiện phụ thuộc rồi kết thúc, còn dịch vụ nền được cấu hình restart phù hợp.')
h3('3.2.1. Mô hình triển khai bằng container','Mô hình một máy gồm các service ứng dụng độc lập, giao tiếp bằng DNS nội bộ Docker và các cổng mặc định trong mạng bridge. Tên service được dùng làm hostname, ví dụ `postgres`, `minio`, `iceberg-rest`, `spark-master` và `trino`. Từ máy chủ, chỉ những giao diện cần thiết mới được publish ra localhost.')
h3('3.2.2. Xây dựng Docker Image')
para('Image `lakehouse-spark:3.5.5` kế thừa Spark 3.5.5 với Scala 2.12 và Java 17. Image `lakehouse-airflow:2.9.3` bổ sung JRE 17, PySpark 3.5.5, Airflow Spark provider, client Trino và các JAR Iceberg/AWS/Oracle đã xác thực checksum. Các job gọi spark-submit từ scheduler Airflow; vì vậy image scheduler đóng vai trò môi trường driver và image worker cung cấp executor tương thích.')
para('Quy trình dựng cơ bản là `docker compose up -d --build`. Compose dùng cấu hình build trong các thư mục `infrastructure/spark`, `infrastructure/airflow` và `infrastructure/superset`, đặt tag nội bộ rồi khởi chạy dịch vụ theo `depends_on` và health condition. Lần build đầu cần truy cập nguồn image và Maven repository để tải các thành phần đã khai báo.')
h3('3.2.3. Tổ chức Docker Compose')
para('Tệp compose hiện khai báo 19 service gồm nguồn Oracle; MinIO và tác vụ khởi tạo; PostgreSQL và tác vụ sao lưu; Iceberg REST; Spark master/worker; Trino; Airflow init, webserver, scheduler và dọn log; Superset init, web, worker, beat; Valkey và Mailpit. Anchor YAML dùng chung biến S3, cấu hình Airflow, Superset và logging để tránh lặp.')
para('Thứ tự khởi tạo dựa vào điều kiện sẵn sàng, chẳng hạn Iceberg REST chỉ khởi động khi PostgreSQL và MinIO khỏe, Airflow init chờ PostgreSQL, scheduler chờ khởi tạo metadata và các dịch vụ nền. Các tác vụ init hoàn tất với mã 0 rồi dừng; trạng thái Exited (0) ở nhóm này là trạng thái kết thúc dự kiến.')
h3('3.2.4. Cấu hình Network và kết nối dịch vụ')
table(['Mạng','Dịch vụ chính','Mục đích'],[
('lakehouse_net','Oracle, MinIO, PostgreSQL, Iceberg REST, Spark, Airflow, Trino, Mailpit','Mạng dữ liệu và xử lý; các engine truy cập object storage, catalog và nguồn.'),
('bi_net','Superset, Valkey, PostgreSQL, Trino, Mailpit','Mạng phục vụ lớp truy vấn/BI; Trino và PostgreSQL là điểm nối tới dữ liệu.'),
('Dịch vụ hai mạng','PostgreSQL, Trino, Mailpit','Cho phép ứng dụng ở từng lớp dùng đúng giao diện cần thiết.')], [1.55,3.0,2.5])
para('Hai mạng bridge phân tách lớp dữ liệu và lớp khai thác ở mức kết nối container. Tên service được phân giải nội bộ mà không cần ghi IP tĩnh. Trino nhận truy vấn từ Superset qua HTTPS cổng nội bộ 8443; Airflow gửi job tới Spark master cổng 7077; các engine truy cập MinIO qua endpoint `http://minio:9000` và catalog qua `http://iceberg-rest:8181`.')
h3('3.2.5. Quản lý Volume và dữ liệu bền vững')
table(['Volume/Bind mount','Nội dung được duy trì'],[
('oracle_data','Tệp dữ liệu Oracle XE tại /opt/oracle/oradata.'),
('minio_data','Object trong MinIO, bao gồm file dữ liệu và metadata Iceberg.'),
('postgres_data','Các database metadata của PostgreSQL.'),
('superset_home','Tệp ứng dụng và dữ liệu tại /app/superset_home.'),
('./data → /opt/airflow/data:ro','CSV nguồn; mount chỉ đọc vào môi trường thực thi.'),
('./src và thư mục DAG/plugin/log','Mã ETL, DAG, plugin và log được chia sẻ với container tương ứng.'),
('./backups/postgres','Bản sao lưu định kỳ PostgreSQL trên filesystem máy chủ.')], [2.55,4.5])
para('Named volume tách vòng đời dữ liệu khỏi container, do đó tạo lại container không tự xóa dữ liệu. Lệnh `docker compose down` giữ volume; tùy chọn `-v` xóa volume thuộc project và làm mất dữ liệu đang lưu tại đó. PostgreSQL được sao lưu theo chu kỳ 24 giờ với thời hạn lưu mặc định 14 ngày; bản sao lưu cần nằm trên thiết bị lưu trữ phù hợp nếu yêu cầu khôi phục khi hỏng máy chủ.')
h3('3.2.6. Cấu hình tài nguyên và Health Check')
para('Compose khai báo mem_limit cho từng dịch vụ, số core và bộ nhớ executor cho Spark worker, cùng giới hạn heap JVM cho Spark driver và Trino. Các health check kiểm tra endpoint HTTP, kết nối PostgreSQL hoặc trạng thái MinIO. `depends_on: condition: service_healthy` giúp trì hoãn khởi động thành phần phụ thuộc đến khi dịch vụ nền vượt qua lần kiểm tra sẵn sàng.')
para('Health check xác nhận tiến trình hoặc endpoint sẵn sàng ở mức hạ tầng; nó không thay thế kiểm tra giao dịch Iceberg, quyền SQL hoặc tính đúng đắn ETL. Khi container ở trạng thái unhealthy, cần đọc log bằng `docker compose logs --tail 50 <service>` và so sánh với điều kiện health check được khai báo.')

doc.add_heading('3.3. Triển khai hệ thống lưu trữ MinIO',level=1)
para('MinIO cung cấp giao diện S3-compatible cho các file dữ liệu Iceberg. Trong cấu hình hiện tại, Iceberg REST và Trino/Spark sử dụng cùng bucket và endpoint nội bộ. Tách object storage khỏi compute cho phép các engine đọc cùng file mà không phải sao chép dữ liệu sang một kho riêng.')
h3('3.3.1. Triển khai và cấu hình MinIO Server','Service `minio` dùng image Bitnami MinIO legacy, publish S3 API tại 127.0.0.1:9000 và Console tại 127.0.0.1:9001. Root credentials lấy từ `.env`; dữ liệu được ghi vào volume `minio_data`. Health check gọi `mc ready local` trước khi các bước tạo bucket chạy.')
h3('3.3.2. Khởi tạo Bucket và Warehouse','Service `minio-init` đợi MinIO khỏe, sau đó chạy script idempotent. Mặc định bucket ứng dụng là `lakehouse`; danh sách có thể khai báo bằng `MINIO_APP_BUCKETS`, nhưng phải bao gồm bucket của warehouse. Iceberg REST đặt warehouse là `s3://lakehouse/`, nên bucket khởi tạo phải khớp URI này.')
h3('3.3.3. Tổ chức vùng lưu trữ dữ liệu','Bucket `lakehouse` chứa các đối tượng do Iceberg tạo theo namespace/bảng, gồm manifest, metadata JSON và file dữ liệu Parquet. Tên namespace như `bronze`, `silver`, `gold`, `audit` và `quarantine` được quản lý ở catalog; chúng không phải các bucket tách biệt. Cấu trúc thư mục/object cụ thể do Iceberg FileIO quản lý.')
h3('3.3.4. Cấu hình kết nối và quyền truy cập','Script khởi tạo bật versioning, quy tắc lifecycle giữ phiên bản object cũ không hiện hành trong 7 ngày và tạo user ứng dụng theo policy `lakehouse-rw`. Policy giới hạn quyền đọc/ghi object, multipart và liệt kê bucket được cấu hình; root credentials chỉ dùng cho quản trị/khởi tạo. Spark, Trino và Iceberg REST nhận access key ứng dụng qua các biến `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`; endpoint dùng path-style access tại `http://minio:9000`.')
para('REST Catalog không được publish cổng ra máy chủ và không cấu hình xác thực ở lớp REST; do đó thiết kế dựa trên phạm vi mạng nội bộ Docker và việc giới hạn các cổng publish. Đây là một giới hạn triển khai cần lưu ý nếu chuyển sang môi trường nhiều máy hoặc mở API ra ngoài mạng tin cậy.')
h3('3.3.5. Kiểm chứng khả năng đọc, ghi dữ liệu')
para('Kiểm tra readiness và giao diện Console: `docker compose ps minio` phải báo healthy; truy cập `http://localhost:9001` phải trả trang Console. Kiểm tra bucket bằng `docker compose exec minio mc ls local/lakehouse`. Tiếp theo, tạo hoặc đọc một bảng Iceberg mẫu từ Spark/Trino để kiểm tra đồng thời quyền truy cập catalog và object; chỉ phép kiểm tra S3 đơn lẻ chưa xác nhận đầy đủ đường ghi bảng.')

doc.add_heading('3.4. Triển khai Iceberg REST Catalog',level=1)
para('Catalog tách thông tin định danh bảng và vị trí dữ liệu khỏi engine truy vấn. Spark và Trino gọi cùng một REST Catalog, còn PostgreSQL lưu metadata backend của catalog; MinIO giữ file Iceberg. Nhờ dùng chung catalog, các engine tra cứu cùng namespace, schema và vị trí bảng.')
h3('3.4.1. Kiến trúc và vai trò của REST Catalog','Dịch vụ `iceberg-rest` sử dụng REST API Iceberg trên cổng container 8181. Spark khai báo catalog tên `lakehouse`, Trino khai báo catalog tên `iceberg`; hai tên engine khác nhau nhưng cùng trỏ URI REST và warehouse. Catalog xử lý thao tác tạo namespace/bảng và metadata commit; các file data vẫn được ghi trực tiếp vào object storage bởi engine.')
h3('3.4.2. Triển khai PostgreSQL làm Metadata Backend','Service `postgres` dùng PostgreSQL 16.16 và được dùng chung theo từng database riêng: `airflow`, `superset`, `iceberg_catalog_lakehouse`. Script init tạo role `airflow`, `superset`, `iceberg` tương ứng; REST catalog kết nối JDBC tới database `iceberg_catalog_lakehouse` bằng role `iceberg`. Volume `postgres_data` duy trì dữ liệu, còn health check dùng `pg_isready` qua TCP.')
h3('3.4.3. Triển khai và cấu hình Iceberg REST Catalog','Image `tabulario/iceberg-rest:1.6.0` được cấu hình theo JDBC Catalog (`org.apache.iceberg.jdbc.JdbcCatalog`), URI PostgreSQL và S3FileIO. Heap JVM giới hạn 384 MB trong container tối đa 640 MB. Kiểm tra health gọi `GET /v1/config` trên cổng 8181 và yêu cầu HTTP 200.')
h3('3.4.4. Khởi tạo Catalog và Namespace','Catalog được khởi tạo khi REST service kết nối được PostgreSQL. Namespace được tạo khi job thiết lập bảng hoặc bằng Spark SQL. Dự án tổ chức namespace `bronze`, `silver`, `gold`, `audit` và `quarantine`, tương ứng với dữ liệu thô, chuẩn hóa, phục vụ, nhật ký và dòng bị cách ly. Spark dùng định danh dạng `lakehouse.silver.sales`; Trino dùng `iceberg.silver.sales`.')
h3('3.4.5. Cấu hình liên kết với MinIO','Biến `CATALOG_WAREHOUSE` đặt `s3://lakehouse/`; S3 endpoint là `http://minio:9000`, bật `S3_PATH_STYLE_ACCESS` và dùng `S3FileIO`. Thông tin truy cập S3 được lấy từ user ứng dụng do `minio-init` tạo. Trong Iceberg, catalog lưu tham chiếu metadata còn object metadata và Parquet được đặt trong bucket warehouse.')
h3('3.4.6. Kiểm chứng khả năng quản lý bảng Iceberg','Gọi `GET http://iceberg-rest:8181/v1/config` từ container cùng mạng và kỳ vọng JSON `defaults`/`overrides`. Sau đó dùng Spark tạo namespace/bảng mẫu, ghi một dòng, đọc lại và liệt kê bảng; dùng Trino `SHOW SCHEMAS FROM iceberg` và `SHOW TABLES FROM iceberg.silver` để xác nhận catalog nhìn thấy cùng định nghĩa. Kiểm tra thành công phải bao gồm cả REST, PostgreSQL metadata và quyền MinIO.')

doc.add_heading('3.5. Triển khai Apache Spark',level=1)
para('Spark là engine thực thi các job nạp và biến đổi. Cụm standalone gồm master và một worker; Airflow scheduler đóng vai trò submit client và driver. Cấu hình này phù hợp với một máy lab, nhưng không cung cấp khả năng chịu lỗi hoặc mở rộng ngang như cụm nhiều node.')
h3('3.5.1. Mô hình triển khai Spark','`spark-master` điều phối ứng dụng, worker nhận executor; cổng 7077 chỉ dùng trong mạng nội bộ, giao diện master/worker lần lượt publish tại 8080 và 8081 trên localhost. Job được submit từ container scheduler ở chế độ client, qua plugin `SparkJobOperator`; driver chạy cùng tiến trình submit còn executor ở `spark-worker`.')
h3('3.5.2. Cấu hình môi trường và tài nguyên xử lý','Worker khai báo 2 core, 2 GB bộ nhớ executor và giới hạn container 3,5 GB; master giới hạn 512 MB. Spark driver đặt 1 GB và chạy bên trong Airflow scheduler có mem_limit 3 GB. Java 17 được cài trong image Airflow và Spark; Python 3.12 được bố trí đồng nhất giữa driver và worker để tránh sai khác phiên bản minor PySpark. Mọi job Spark sử dụng Airflow pool một slot để chạy tuần tự trong phạm vi worker đơn.')
h3('3.5.3. Tích hợp Apache Iceberg','`spark-defaults.conf` nạp Iceberg Spark extensions, khai báo SparkCatalog loại RESTCatalog, Iceberg runtime 1.6.1 và AWS bundle. JAR được đóng trong image Airflow ở `/opt/spark-jars` và chuyển tới executor; phiên bản runtime gắn với Spark 3.5/Scala 2.12.')
h3('3.5.4. Cấu hình kết nối REST Catalog và MinIO','Spark catalog `lakehouse` trỏ `http://iceberg-rest:8181`. Cấu hình catalog dùng Iceberg S3FileIO, endpoint `http://minio:9000` và bật path-style access. AWS SDK nhận key ứng dụng qua môi trường; URI warehouse do REST Catalog quản lý. Các đường dẫn container thay cho localhost để kết nối qua DNS Docker.')
h3('3.5.5. Cơ chế thực thi Spark Job','DAG con Airflow tạo task theo bảng và tầng dữ liệu; plugin SparkJobOperator dựng lệnh `spark-submit` tới `spark://spark-master:7077`, truyền tham số cấu hình/job và theo dõi mã thoát. Driver đọc Oracle qua JDBC hoặc đọc CSV từ bind mount, xử lý bằng mã trong `src/` và đọc/ghi bảng Iceberg qua catalog. Mã thoát phân biệt thành công, không có dữ liệu mới và lỗi dữ liệu/hệ thống để Airflow đặt trạng thái tương ứng.')
h3('3.5.6. Kiểm chứng khả năng đọc và ghi dữ liệu','Có thể xác nhận cụm qua giao diện `http://localhost:8080` và `http://localhost:8081`, sau đó chạy job Spark tạo/ghi/đọc bảng thử nghiệm trong catalog. Tiêu chí đạt: application được master nhận, executor đăng ký ở worker, lệnh đọc sau khi ghi trả lại dòng đã ghi, bảng xuất hiện trong catalog và đối tượng tương ứng được lưu ở bucket. Với pipeline thật, cần kiểm tra log submit và trạng thái task Airflow.')

doc.add_heading('3.6. Triển khai Trino',level=1)
para('Trino đóng vai trò query engine độc lập với Spark. Connector Iceberg đọc metadata qua REST Catalog và truy xuất file trên MinIO; Oracle connector cung cấp đường truy vấn trực tiếp tới nguồn. Superset và người dùng kết nối SQL qua cổng HTTPS có xác thực.')
h3('3.6.1. Kiến trúc và mô hình triển khai Trino','Một node coordinator thực hiện lập kế hoạch và xử lý truy vấn trong cấu hình hiện tại; cờ `coordinator=true` và `node-scheduler.include-coordinator=true` cho thấy cùng node nhận và thực thi công việc. Container giới hạn 1,5 GB, JVM heap 1 GB. Đây là cấu hình đơn node phục vụ lab.')
h3('3.6.2. Cấu hình các thành phần Trino','`node.properties` đặt môi trường production, ID node tĩnh và thư mục dữ liệu `/data/trino`. `config.properties` bật coordinator, discovery nội bộ, HTTPS 8443, password authentication và shared secret cho giao tiếp nội bộ. Cổng máy chủ 8082 được ánh xạ tới 8443; chứng chỉ và password DB được mount từ thư mục xác thực cục bộ.')
h3('3.6.3. Cấu hình Iceberg Connector','Tệp `catalog/iceberg.properties` khai báo `connector.name=iceberg`, loại catalog REST và URI catalog. Connector sử dụng native S3 client, bật S3 path-style và cấu hình bucket/region/endpoint phù hợp với MinIO. File này cho phép truy vấn theo schema Iceberg mà không cần Spark đang chạy.')
h3('3.6.4. Kết nối REST Catalog và MinIO','Trino gọi `http://iceberg-rest:8181`, warehouse `s3://lakehouse/` và MinIO `http://minio:9000`. Credentials lấy từ biến môi trường của container, dùng user ứng dụng thay cho tài khoản root. Tệp `catalog/oracle.properties` cấu hình JDBC Oracle qua hostname `oracle-db`, cổng 1521 và service `XEPDB1`.')
h3('3.6.5. Kiểm chứng khả năng truy vấn dữ liệu','Kết nối CLI qua HTTPS với CA đã cài và chạy `SHOW CATALOGS`; kết quả kỳ vọng có `iceberg`, `oracle`, `system`. Tiếp theo kiểm tra `SHOW SCHEMAS FROM iceberg`, `SHOW TABLES FROM iceberg.silver` và một câu `SELECT` có giới hạn dòng. Kiểm tra SQL Lab bằng Superset được hoàn tất khi kết nối `Trino - Iceberg` xác thực thành công và truy vấn đọc được bảng Gold.')

doc.add_heading('3.7. Thiết lập môi trường xử lý dữ liệu',level=1)
para('Môi trường thực thi được chia giữa Python/PySpark trong Airflow scheduler (driver), Spark worker (executor), thư viện JVM trong image và nguồn dữ liệu mount/kết nối. Các job tái sử dụng mã trong `src/` để có thể được gọi từ DAG hoặc chạy trực tiếp trong môi trường phù hợp.')
h3('3.7.1. Thiết lập môi trường Python và Spark','Airflow image khóa `apache-airflow==2.9.3`, `pyspark==3.5.5`, provider Spark 5.2.1 và client Trino 0.328.0. `PYTHONPATH=/opt/airflow/src` giúp import mã pipeline; `SPARK_CONF_DIR=/opt/spark/conf` nạp cấu hình Spark được bind mount. Python 3.12 và Java 17 phải tương thích giữa driver lẫn executor.')
h3('3.7.2. Cấu hình kết nối Oracle Database','Service Oracle XE mở cổng localhost 1521 và trong mạng Docker tại `oracle-db:1521/XEPDB1`. Tài khoản ứng dụng và mật khẩu truyền qua `.env`, không ghi vào mã. Spark sử dụng driver Oracle JDBC `ojdbc11`; Trino dùng Oracle connector với cùng endpoint và biến credential. Schema nguồn mặc định hiển thị là `LAKEHOUSE` (tên tài khoản trong cấu hình là `lakehouse`).')
h3('3.7.3. Cấu hình xử lý dữ liệu CSV','CSV được đặt theo quy ước `data/<thực thể>/YYYY-MM-DD.csv`; pipeline đọc thư mục của bảng và dùng ngày ở tên file làm thông tin ngày tệp. Thư mục `data/` mount vào Airflow và worker ở chế độ chỉ đọc. Vì dữ liệu không được đóng gói cùng mã nguồn, máy triển khai cần cung cấp các file đúng schema/encoding trước khi kích hoạt pipeline.')
h3('3.7.4. Cấu hình các thư viện và thành phần phục vụ ETL','Các thư viện gồm PySpark cho DataFrame/Spark SQL, PyYAML cho cấu hình khai báo, Oracle JDBC cho nguồn quan hệ, Iceberg runtime và AWS bundle cho bảng/MinIO. Các module nội bộ `src/common/` cung cấp tạo SparkSession, nạp cấu hình, DDL, ghi Iceberg, watermark, audit và kiểm tra chất lượng; `src/ingestion`, `src/transform`, `src/serving` phân chia nhiệm vụ theo Bronze, Silver, Gold.')
h3('3.7.5. Kiểm chứng khả năng kết nối với các nguồn dữ liệu','Với Oracle, xác nhận service healthy, đăng nhập được vào `XEPDB1` bằng user ứng dụng và đọc được bảng nguồn. Với CSV, xác nhận file có mặt trong đường dẫn mount, header và cột bắt buộc khớp cấu hình, rồi đọc thử bằng Spark. Với cả hai nguồn, chạy job Bronze trên một bảng mẫu và kiểm tra số dòng/mã nguồn trong bảng đích; số lượng kỳ vọng phải căn cứ dữ liệu thử thực tế, không suy rộng sang dung lượng sản xuất.')

doc.add_heading('3.8. Triển khai Apache Airflow',level=1)
para('Airflow cung cấp giao diện quản lý, scheduler lập lịch và thực thi task. Hệ thống dùng PostgreSQL cho metadata, LocalExecutor trong scheduler và Spark standalone cho khối lượng xử lý ETL. Cấu hình chia webserver và scheduler thành service riêng để phân biệt giao diện với điều phối.')
h3('3.8.1. Kiến trúc triển khai Airflow','Các service gồm `airflow-init` chạy migration/tạo tài khoản/pool, `airflow-webserver` phục vụ giao diện, `airflow-scheduler` lập lịch và chạy task, cùng `airflow-log-cleanup` dọn log. DAG và plugin mount từ máy chủ; log ghi ra bind mount. Scheduler có thể submit job Spark nhờ JRE, PySpark và JAR đã cài trong image tùy chỉnh.')
h3('3.8.2. Cấu hình các thành phần và Executor','Airflow 2.9.3 dùng `LocalExecutor`; scheduler quản lý các tiến trình task trên cùng container. Pool `spark` được khởi tạo với một slot để không chạy nhiều Spark job đồng thời trên worker đơn. DAG điều phối tổng thể chạy theo lịch hằng ngày; DAG con được trigger và chờ trạng thái hoàn tất. Cấu hình parsing processes bằng 1 để tránh cạnh tranh khi quét DAG trong môi trường này.')
h3('3.8.3. Cấu hình Metadata Database','Metadata database nằm ở PostgreSQL database `airflow`, do role `airflow` sở hữu. Chuỗi kết nối được dựng từ biến môi trường bởi `render_db_conn.py`; mật khẩu không cần ghi nguyên văn trong DAG. `airflow-init` chạy `airflow db migrate` và khởi tạo admin nếu chưa có. Khóa Fernet mã hóa bí mật trong Connection/Variable và phải được đặt trước lần khởi tạo đầu.')
h3('3.8.4. Thiết lập môi trường thực thi Spark Job','Scheduler nhận `SPARK_CONF_DIR`, đường dẫn mã nguồn, chứng chỉ CA công khai cần cho Trino và biến kết nối Oracle/MinIO. Connection `spark_default` hướng tới `spark://spark-master:7077`; plugin nội bộ đóng gói logic submit và ánh xạ mã thoát. Volume `src/` và DAG được mount vào đường dẫn mà các task sử dụng.')
h3('3.8.5. Quản lý Connections và biến cấu hình','Các giá trị triển khai được đọc từ `.env`, vốn bị Git ignore. Connection Spark và Trino được cung cấp qua biến Airflow; thông tin Trino gồm hostname, cổng HTTPS, user dịch vụ, password và CA. Thông tin SMTP mặc định đi qua Mailpit. Không đưa mật khẩu thật hoặc khóa Fernet vào báo cáo, git hay log công khai; khi đổi mật khẩu cần đồng bộ cả `.env` và credential trong dịch vụ đích.')
h3('3.8.6. Kiểm chứng khả năng điều phối Task','Đăng nhập giao diện Airflow tại localhost:8083, xác nhận DAG được parse và bật DAG điều phối. Chạy một DAG kiểm tra/nhánh pipeline; tiêu chí đạt là task được scheduler nhận, Spark application xuất hiện ở master, task chuyển trạng thái theo mã thoát, log được ghi và DAG cha chỉ chuyển sang tầng kế tiếp sau khi tầng trước thành công. Health endpoint webserver và scheduler cũng phải trả trạng thái healthy.')

doc.add_heading('3.9. Tích hợp và kiểm chứng nền tảng',level=1)
para('Kiểm chứng tích hợp cần đi theo chuỗi từ network và dịch vụ nền tới catalog, object storage, engine xử lý, query engine và scheduler. Các bước dưới đây xác định điểm cần quan sát để nhóm triển khai có thể tái lập và lưu lại minh chứng cho phiên bản stack cụ thể.')
h3('3.9.1. Ma trận kết nối giữa các dịch vụ')
table(['Nguồn → đích','Giao thức/điểm kết nối','Mục đích và tín hiệu kiểm tra'],[
('Airflow scheduler → Spark master','Spark standalone, spark-master:7077','Submit ứng dụng; master hiển thị application và worker nhận executor.'),
('Spark → Oracle','JDBC, oracle-db:1521/XEPDB1','Đọc dữ liệu nguồn bằng user ứng dụng và ojdbc11.'),
('Spark → Iceberg REST','HTTP, iceberg-rest:8181','Tạo/tra cứu namespace, schema và commit metadata.'),
('Spark → MinIO','S3 API, minio:9000','Đọc/ghi file Iceberg bằng user ứng dụng.'),
('Iceberg REST → PostgreSQL','JDBC nội bộ, postgres:5432','Lưu metadata catalog trong database riêng.'),
('Iceberg REST → MinIO','S3FileIO qua minio:9000','Quản lý metadata/object warehouse.'),
('Trino → Iceberg REST + MinIO','REST :8181; S3 :9000','Đọc cùng bảng Iceberg do Spark tạo.'),
('Trino → Oracle','JDBC, oracle-db:1521/XEPDB1','Truy vấn nguồn qua Oracle connector.'),
('Superset → Trino','HTTPS :8443, user dịch vụ','SQL Lab truy vấn catalog iceberg.'),
('Airflow → PostgreSQL','SQLAlchemy/JDBC :5432','Metadata DAG, task, connection và trạng thái chạy.')], [2.1,2.1,2.95])
h3('3.9.2. Kiểm tra khả năng tương tác giữa Spark, Trino và Catalog','Tạo bảng thử từ Spark qua catalog `lakehouse`, ghi một bản ghi có giá trị định danh, rồi dùng Trino qua catalog `iceberg` truy vấn bảng. Kiểm tra namespace và schema xuất hiện ở cả hai engine. Cùng một phép thử cần xác nhận Spark/Trino dùng cùng URI REST, warehouse và endpoint S3; nếu chỉ thấy bảng trong một engine, cần đối chiếu catalog properties và log REST.')
h3('3.9.3. Kiểm tra tính nhất quán dữ liệu giữa các Engine','Sau commit thành công, chạy truy vấn đếm/đọc có cùng bộ lọc ở Spark và Trino trên cùng snapshot hiện hành. So sánh schema, giá trị khóa và tổng số dòng của tập thử đã biết. Sai khác cần được khoanh vùng theo thời điểm commit, snapshot đang đọc, schema evolution, predicate hoặc timezone; không so sánh các lần đọc thuộc hai snapshot khác nhau.')
h3('3.9.4. Kiểm tra khả năng duy trì dữ liệu sau khi khởi động lại','Ghi một bản ghi thử và xác nhận bảng/đối tượng tồn tại; khởi động lại container hoặc chạy `docker compose down` rồi `docker compose up -d`, sau đó truy vấn lại. Kết quả đạt khi catalog còn metadata và Trino đọc lại được dữ liệu từ MinIO. Không dùng `docker compose down -v` trong phép thử duy trì vì lệnh đó xóa named volume. Versioning MinIO hỗ trợ phục hồi object trong thời hạn lifecycle, nhưng không thay thế bản sao lưu nhất quán của cả metadata database và object store.')
h3('3.9.5. Tổng hợp kết quả triển khai nền tảng')
table(['Hạng mục','Đã hiện thực trong cấu hình','Điều kiện nghiệm thu'],[
('Môi trường và container','Compose, image tùy chỉnh, 19 service, health check, resource limit','Các dịch vụ nền healthy; nhóm init kết thúc mã 0.'),
('Lưu trữ và catalog','MinIO bucket lakehouse, PostgreSQL backend, Iceberg REST','Tạo namespace/bảng được; metadata và file đều đọc lại được.'),
('Xử lý','Spark 3.5.5, Iceberg runtime, Oracle JDBC, CSV mount','Job đọc nguồn, ghi bảng và đọc lại được.'),
('Truy vấn','Trino 455 với Iceberg/Oracle catalog, HTTPS xác thực','SHOW CATALOGS và truy vấn bảng thành công.'),
('Điều phối','Airflow 2.9.3, PostgreSQL metadata, LocalExecutor, pool Spark','DAG được parse; task submit Spark và phản ánh đúng trạng thái.'),
('Tính bền vững','Named volumes, PostgreSQL backup, MinIO versioning','Dữ liệu còn sau recreate/restart; quy trình restore được kiểm chứng riêng.')], [1.35,3.0,2.8])
para('Tệp `docs/healthcheck_all.py` cung cấp bộ kiểm tra hạ tầng, gồm Docker, PostgreSQL, MinIO, REST Catalog và các phần tích hợp khác; tài liệu cài đặt cũng nêu đầu ra kỳ vọng của từng bước. Khi nghiệm thu một lần triển khai, cần lưu lại commit, cấu hình phiên bản đã dùng, kết quả `docker compose ps -a`, log/đầu ra health check và truy vấn Spark–Trino. Chương này không khẳng định các phép đo kiểm đã chạy thành công trên máy cụ thể; kết quả thực nghiệm cần bổ sung cùng ngày chạy và dữ liệu kiểm thử.')

# Footer with page field
for s in doc.sections:
    f=s.footer.paragraphs[0]; f.alignment=WD_ALIGN_PARAGRAPH.CENTER
    run=f.add_run('Chương 3  |  '); run.font.name='Times New Roman'; run.font.size=Pt(8); run.font.color.rgb=RGBColor(110,120,130)
    fld=OxmlElement('w:fldSimple'); fld.set(qn('w:instr'),'PAGE'); f._p.append(fld)

doc.core_properties.title='Chương 3 Xây dựng và triển khai nền tảng dữ liệu'
doc.core_properties.subject='Triển khai Docker, MinIO, Iceberg REST Catalog, Spark, Trino và Airflow'
doc.save(OUT)
print(OUT)
