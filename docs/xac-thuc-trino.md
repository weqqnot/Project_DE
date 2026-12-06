# Cấu hình xác thực Trino bằng tên người dùng và mật khẩu

Hướng dẫn này dùng **Windows PowerShell, Docker Desktop và Trino 455** trong Project DE. Sau khi làm xong, em có thể đăng nhập Trino, chứng minh mật khẩu sai bị từ chối, rồi chạy SQL từ Superset. Trino dùng một tệp mật khẩu trên chính máy lab, nên bài thực hành chỉ cần các dịch vụ sẵn có trong dự án. [Trino 455 · Password file authentication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md)

Để bắt đầu thực hành, [tạo chứng chỉ và hai tài khoản](#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ), [thử đăng nhập](#5-kiểm-tra-trino-bằng-cli-và-trình-duyệt) rồi [nối Superset](#6-nối-superset-sql-lab-với-trino).

## 1. Hiểu Trino bảo vệ điều gì

Giả sử phòng máy của trường có một máy tính chỉ cho người đã đăng ký sử dụng. **Xác thực** là bước kiểm tra em là ai, dựa trên tên và mật khẩu. **Phân quyền** là bước quyết định em được xem hay sửa dữ liệu nào sau khi nhận diện. **TLS** là lớp bảo vệ dữ liệu trên đường truyền. Khi em mở địa chỉ HTTPS, máy khách dùng chứng chỉ để kiểm tra danh tính máy chủ và thiết lập kết nối mã hóa trước khi gửi mật khẩu hoặc SQL. [Trino 455 · Security overview](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/overview.md) · [Trino 455 · TLS and HTTPS](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/tls.md)

Trino lưu mỗi tài khoản theo dạng `ten_nguoi_dung:ma_bam` trong `password.db`. **Mã băm bcrypt** là kết quả của một phép tính một chiều có thêm giá trị ngẫu nhiên gọi là *salt*. Khi nhận mật khẩu, Trino kiểm tra xem mật khẩu có khớp mã băm đã lưu hay không. Tham số *cost* điều chỉnh lượng công việc phải làm để kiểm tra mỗi lần đoán. Bài này dùng cost 10, cao hơn mức tối thiểu 8 của Trino 455. [Trino 455 · Định dạng tệp mật khẩu](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md#file-format) · [Apache HTTP Server · htpasswd](https://httpd.apache.org/docs/2.4/programs/htpasswd.html#options)

## 2. Kiến trúc trong Project DE

```mermaid
flowchart LR
    Browser["Trình duyệt trên Windows"] -->|"HTTPS localhost:8082"| T["Trino coordinator<br/>HTTPS :8443"]
    CLI["Trino CLI chạy trong container trino"] -->|"HTTPS localhost:8443"| T
    S["Superset SQL Lab"] -->|"HTTPS trino:8443<br/>superset_service"| T
    T -->|"Kiểm tra mã băm bcrypt"| P["password.db"]
    T -->|"Lên kế hoạch và thực thi SQL"| W["Cùng node Trino"]
    W -->|"Tra metadata và snapshot"| I["Iceberg REST Catalog"]
    W -->|"Đọc tệp dữ liệu"| M["MinIO · lakehouse"]
    W -->|"Truy vấn catalog oracle"| O["Oracle"]
```

1. **Coordinator** là nơi nhận yêu cầu. Sau khi kiểm tra thông tin đăng nhập, nó lập kế hoạch truy vấn. **Worker** thực hiện phần tính toán. Lab có một node kiêm cả hai vai trò vì `node-scheduler.include-coordinator=true`. [Trino 455 · Concepts](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/overview/concepts.md) · [Cấu hình của dự án](../infrastructure/trino/etc/config.properties)
2. **Catalog** là cấu hình để Trino kết nối tới một nguồn dữ liệu. Ví dụ, `iceberg.gold.fact_sales` gồm catalog `iceberg`, schema `gold` và bảng `fact_sales`. Với Iceberg, Trino hỏi catalog REST về bảng rồi đọc các tệp dữ liệu trong MinIO. Tài khoản đăng nhập Trino và thông tin Trino dùng để kết nối nguồn nằm ở các cấu hình riêng. [Trino 455 · Iceberg connector](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/connector/iceberg.md) · [Catalog Iceberg của dự án](../infrastructure/trino/etc/catalog/iceberg.properties)
3. **Cổng phụ thuộc nơi em đang đứng.** Windows gọi `localhost:8082` và Docker chuyển tới cổng `8443` của Trino. Superset ở cùng mạng Docker nên gọi trực tiếp tên dịch vụ `trino:8443`. Trong chính container Trino, CLI gọi `localhost:8443`. Trên máy Windows, cổng `8082` được mở tại địa chỉ loopback `127.0.0.1`. [Docker · Networking in Compose](https://docs.docker.com/compose/how-tos/networking/) · [Docker · Publishing ports](https://docs.docker.com/engine/network/port-publishing/)
4. **Trino xác thực Superset bằng tài khoản dịch vụ.** Người dùng vẫn đăng nhập vào Superset bằng tài khoản Superset của mình. Khi SQL Lab gửi truy vấn, Trino thấy tên `superset_service` vì kết nối dùng chung đặt tên này và tắt tùy chọn mạo danh người dùng. [Superset 3.1.0 · Trino Engine Spec](https://github.com/apache/superset/blob/3.1.0/superset/db_engine_specs/trino.py) · [Superset 3.1.0 · Cách chọn danh tính truy vấn](https://github.com/apache/superset/blob/3.1.0/superset/models/core.py)

## 3. Chuẩn bị mật khẩu và chứng chỉ

Mở Docker Desktop và PowerShell tại thư mục chứa `docker-compose.yml`, ví dụ `Set-Location C:\repo\Project_DE`. Trên máy mới, tạo `.env` theo [hướng dẫn dựng máy Windows](dung-may-moi.md#2-lấy-mã-nguồn-và-tạo-cấu-hình-máy). Kiểm tra `docker compose version` trả về phiên bản 2.24.0 trở lên. [Docker · Tệp môi trường tùy chọn](https://docs.docker.com/compose/how-tos/environment-variables/set-environment-variables/)

### Bước 1. Tạo chứng chỉ và hai tài khoản

Dán cả khối vào PowerShell. Script dùng OpenSSL để tạo chứng chỉ và `htpasswd` để tạo tài khoản. Docker tải image Apache nếu máy chưa có sẵn. [Docker Hub · Official httpd image](https://hub.docker.com/_/httpd)

```powershell
$trinoFolder = Join-Path (Get-Location).Path 'infrastructure\trino'
$authFolder = Join-Path $trinoFolder '.auth'
New-Item -ItemType Directory -Force $authFolder | Out-Null
$authMount = "type=bind,source=$authFolder,target=/work"
$scriptMount = "type=bind,source=$trinoFolder\init-auth.sh,target=/init-auth.sh,readonly"

docker run --rm -it --user 1000:1000 --mount $authMount --mount $scriptMount --entrypoint sh httpd:2.4.71 /init-auth.sh hocvien superset_service airflow_service
```

Script hỏi ba mật khẩu theo thứ tự `hocvien` để thực hành, `superset_service` để nối SQL Lab và `airflow_service` cho các DAG Airflow cần đọc Trino (Connection `trino_default`, ví dụ `daily_report` của DataOps). Ghi mật khẩu của `airflow_service` vào biến `TRINO_AIRFLOW_PASSWORD` trong `.env`. Script cũng chép chứng chỉ CA công khai sang `infrastructure/trino/.auth/public/ca.crt` để container Airflow kiểm tra TLS mà không cần thấy `password.db`. Máy đã tạo tài khoản trước đây chỉ cần chạy lại lệnh: tài khoản cũ được giữ, chỉ hỏi mật khẩu cho tài khoản mới. Khi thấy `New password:`, nhập mật khẩu, nhấn Enter rồi nhập lại. Ký tự gõ sẽ được ẩn. Lưu hai mật khẩu ở nơi quản lý mật khẩu của em. Khi thấy `Trino authentication files are ready`, chuyển sang bước 2. Chạy lại lệnh để tiếp tục nếu lần trước dừng giữa chừng. Script giữ các tài khoản và chứng chỉ đã tạo.

Container tạo tệp chạy với mã người dùng và nhóm `1000:1000`, trùng với tài khoản trong image Trino. Git bỏ qua toàn bộ thư mục `.auth`. [Script tạo tệp](../infrastructure/trino/init-auth.sh) · [Docker · Bind mounts](https://docs.docker.com/engine/storage/bind-mounts/)

| Tệp trong `.auth` | Vai trò |
| --- | --- |
| `trino.env` | Chứa khóa ngẫu nhiên để các node Trino xác thực lẫn nhau. |
| `files/password.db` | Chứa tên tài khoản và mã băm bcrypt. |
| `files/tls/ca.crt` | Chứng chỉ công khai của CA lab. Máy khách dùng bản này để kiểm tra chứng chỉ Trino. |
| `files/tls/trino.pem` | Chứa chứng chỉ máy chủ và khóa riêng. Trino giữ khóa riêng để chứng minh mình sở hữu chứng chỉ. |

**CA** là bên ký chứng chỉ. Script tạo một CA riêng cho lab và dùng nó ký chứng chỉ Trino trong 365 ngày. Danh sách tên hợp lệ trong chứng chỉ, gọi là **SAN**, chứa `localhost` và `trino` để Windows và Superset đều kiểm tra được đúng tên máy chủ. Khóa ký của CA chỉ tồn tại tạm trong container tạo chứng chỉ. [OpenSSL · req](https://docs.openssl.org/3.5/man1/openssl-req/) · [OpenSSL · x509](https://docs.openssl.org/3.5/man1/openssl-x509/) · [OpenSSL · Subject Alternative Name](https://docs.openssl.org/3.5/man5/x509v3_config/#subject-alternative-name)

### Bước 2. Khởi động Trino

```powershell
docker compose config --quiet
docker compose up -d --wait --wait-timeout 120 trino
docker compose ps trino
```

Nếu lệnh đầu báo lỗi, xem lại đường dẫn và tệp `.env` trước khi chạy tiếp. Compose sẽ khởi động các dịch vụ phụ thuộc của Trino nếu cần. Kết quả đúng là Trino `healthy` với ánh xạ `127.0.0.1:8082->8443/tcp`. Nếu muốn bật cả Airflow và Superset trên máy mới, tiếp tục theo [hướng dẫn chạy hạ tầng](dung-may-moi.md#3-bật-hạ-tầng-lõi-và-kiểm-tra-từng-dịch-vụ). [Docker · docker compose up](https://docs.docker.com/reference/cli/docker/compose/up/)

## 4. Đọc từng dòng cấu hình chính

| Tệp và cấu hình | Trino hoặc Docker làm gì |
| --- | --- |
| `config.properties` · `http-server.authentication.type=PASSWORD` | Bật xác thực tên người dùng và mật khẩu ở coordinator. |
| `http-server.https.enabled=true` và `http-server.https.port=8443` | Mở cổng HTTPS 8443 trong container. |
| `http-server.https.keystore.path=/run/trino-auth/tls/trino.pem` | Đọc chứng chỉ và khóa riêng để phục vụ TLS. |
| `http-server.http.enabled=true`, `http-server.http.port=8080` và `discovery.uri=http://localhost:8080` | Giữ listener HTTP cho discovery của node đơn và kiểm tra sức khỏe của image. Compose chỉ công bố cổng HTTPS của Trino ra Windows. |
| `http-server.authentication.allow-insecure-over-http=false` | Từ chối SQL từ client qua HTTP. Cổng HTTP nội bộ vẫn phục vụ endpoint công khai `/v1/info` mà health check dùng. |
| `internal-communication.shared-secret=${ENV:TRINO_INTERNAL_SHARED_SECRET}` | Đọc khóa nội bộ từ môi trường. Trino yêu cầu khóa khi bật xác thực phía client, kể cả lab một node. Nếu thêm worker, các node phải dùng cùng một giá trị. |
| `password-authenticator.properties` · `password-authenticator.name=file` | Chọn bộ xác thực đọc từ tệp. |
| `file.password-file=/run/trino-auth/password.db` | Chỉ đường dẫn của tệp mã băm bên trong container. |
| `docker-compose.yml` · `env_file` và bind mount | Compose đưa shared secret từ `trino.env` vào môi trường của Trino và gắn các thư mục ở chế độ chỉ đọc. Các dịch vụ khác có thể chạy trước bước khởi tạo Trino. |

Người dùng gửi **mật khẩu** để xác thực với coordinator. Trino lưu **mã băm** trong tệp. Máy khách tin **chứng chỉ CA** để kiểm tra máy chủ. Trino giữ **khóa riêng TLS** để thiết lập kết nối. Các node dùng **shared secret** cho xác thực nội bộ. [Cấu hình thực tế](../infrastructure/trino/etc/config.properties) · [Trino 455 · Password file](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md) · [Trino 455 · Internal communication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/internal-communication.md) · [Trino 455 · Secrets](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/secrets.md) · [Trino 455 · Docker health check](https://github.com/trinodb/trino/blob/455/core/docker/bin/health-check)

## 5. Kiểm tra Trino bằng CLI và trình duyệt

### Dùng CLI trong Docker

Chạy lệnh rồi nhập mật khẩu của `hocvien`. CLI đọc `ca.crt` để xác minh máy chủ. Khi thấy `trino>`, dán SQL. Để thoát, gõ `exit`. [Trino 455 · CLI authentication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/client/cli.md#authentication) · [Trino 455 · Mã nguồn đọc CA dạng PEM](https://github.com/trinodb/trino/blob/455/client/trino-client/src/main/java/io/trino/client/OkHttpUtil.java)

```powershell
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password
```

```sql
SELECT current_user AS tai_khoan;
SHOW CATALOGS;
```

Kết quả đúng là `tai_khoan` bằng `hocvien` và danh sách catalog có `iceberg` và `oracle`. Thoát CLI rồi chạy lại lệnh, lần này nhập sai mật khẩu và thử `SELECT current_user;`. Trino phải từ chối. Cuối cùng chạy thử thiếu mật khẩu và thử SQL qua HTTP nội bộ. Hai lệnh dưới đều phải báo lỗi kết nối hoặc xác thực truy vấn. [Trino 455 · Verify configuration](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md#verify-configuration)

```powershell
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --execute 'SELECT 1'
docker compose exec trino trino --server http://localhost:8080 --user hocvien --execute 'SELECT 1'
```

### Kiểm tra bằng tệp mật khẩu mã hóa trên Windows

Nếu máy lab đã được cấp tệp `hocvien.credential.xml`, em có thể dùng tệp này khi gặp lỗi dán mật khẩu. Tệp chỉ mở được bằng tài khoản Windows đã tạo nó trên cùng máy. Với máy mới, dùng mật khẩu em đã đặt ở bước tạo tài khoản. Lệnh bên dưới chuyển tạm mật khẩu vào biến `TRINO_PASSWORD` rồi khôi phục biến sau khi chạy xong. [Trino 455 · CLI authentication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/client/cli.md#username-and-password-authentication)

```powershell
$credential = Import-Clixml -LiteralPath '.\infrastructure\trino\.auth\hocvien.credential.xml'
$previousTrinoPassword = $env:TRINO_PASSWORD
try {
    $env:TRINO_PASSWORD = $credential.GetNetworkCredential().Password
    docker compose exec -T -e TRINO_PASSWORD trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute 'SELECT current_user AS tai_khoan; SHOW CATALOGS;'
} finally {
    $env:TRINO_PASSWORD = $previousTrinoPassword
}
```

Kết quả đúng là `hocvien`, rồi danh sách `iceberg`, `oracle`, `system`. Dấu nhắc `trino>` của phiên tương tác chỉ cho biết CLI đã sẵn sàng nhận câu lệnh. Kết quả của câu `SELECT current_user` mới xác nhận tài khoản đã đăng nhập thành công.

### Dùng trình duyệt trên Windows

Để Edge hoặc Chrome tin CA do chính em vừa tạo, nhập chứng chỉ công khai vào kho tin cậy của **tài khoản Windows hiện tại**. Nếu Windows hỏi, kiểm tra em đang nhập đúng tệp của lab rồi xác nhận. Lệnh in ra `Thumbprint`, tức mã nhận diện chứng chỉ. Em có thể lưu mã này để gỡ đúng CA trong `certmgr.msc` sau khi kết thúc lab. [Microsoft Learn · Import-Certificate](https://learn.microsoft.com/en-us/powershell/module/pki/import-certificate#example-1)

```powershell
$caPath = (Resolve-Path 'infrastructure/trino/.auth/files/tls/ca.crt').Path
Import-Certificate -FilePath $caPath -CertStoreLocation Cert:\CurrentUser\Root |
    Select-Object Subject, Thumbprint
```

Mở [Trino Web UI](https://localhost:8082/ui/) và thử mật khẩu sai trước. Khi nhập đúng, trang tổng quan hiện tên `hocvien`. Nếu đang đăng nhập sẵn, dùng cửa sổ riêng tư để thử lại hai tình huống. Web UI hiển thị tình trạng của cụm và truy vấn. Dùng CLI hoặc SQL Lab để gõ và chạy SQL. [Trino 455 · Web interface](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/admin/web-interface.md)

## 6. Nối Superset SQL Lab với Trino

1. Mở [Superset](http://localhost:8088) và đăng nhập bằng tài khoản quản trị Superset. Vào **Settings → Database Connections**. Nếu đã có **Trino - Iceberg**, chỉnh sửa kết nối đó để các truy vấn đã lưu tiếp tục trỏ đến cùng mục. Nếu dựng mới, tạo một kết nối Trino bằng SQLAlchemy URI. [Superset · Connecting Through the UI](https://superset.apache.org/docs/databases/#connecting-through-the-ui)
2. Điền **SQLAlchemy URI** là `trino://superset_service@trino:8443/iceberg`. Trong **Advanced → Security**, dán toàn bộ nội dung tệp `infrastructure/trino/.auth/files/tls/ca.crt` vào **Root certificate**, gồm hai dòng `BEGIN CERTIFICATE` và `END CERTIFICATE`. Mở tệp bằng Notepad hoặc lấy nội dung bằng `Get-Content -Raw infrastructure/trino/.auth/files/tls/ca.crt`. Superset dùng CA này để kiểm tra TLS khi gọi `trino:8443`. [Superset 3.1.0 · Root certificate](https://github.com/apache/superset/blob/3.1.0/superset-frontend/src/features/databases/DatabaseModal/ExtraOptions.tsx#L346-L396) · [Superset 3.1.0 · Kiểm tra TLS và xác thực Trino](https://github.com/apache/superset/blob/3.1.0/superset/db_engine_specs/trino.py#L241-L297)
3. Trong **Secure extra**, dán JSON bên dưới và thay `MAT_KHAU_SUPERSET_SERVICE` bằng mật khẩu của tài khoản dịch vụ. Nếu mật khẩu có dấu nháy kép hoặc dấu gạch chéo ngược, nhập theo cú pháp JSON `\"` hoặc `\\`. Nếu kết nối có các khóa cấu hình riêng trong **Secure extra**, giữ chúng và chỉ cập nhật hai khóa xác thực bên dưới. [Superset 3.1.0 · BasicAuthentication cho Trino](https://github.com/apache/superset/blob/3.1.0/superset/db_engine_specs/trino.py#L259-L294)

```json
{
  "auth_method": "basic",
  "auth_params": {
    "username": "superset_service",
    "password": "MAT_KHAU_SUPERSET_SERVICE"
  }
}
```

4. Trong **Advanced → SQL Lab**, bật **Expose database in SQL Lab**. Giữ **Impersonate logged in user** tắt trong **Security**. Lưu kết nối rồi mở **SQL → SQL Lab**, chọn **Trino - Iceberg**, chọn schema `gold` nếu đã có và chạy hai câu dưới đây lần lượt. [Superset 3.1.0 · Tùy chọn kết nối](https://github.com/apache/superset/blob/3.1.0/superset-frontend/src/features/databases/DatabaseModal/ExtraOptions.tsx)

```sql
SELECT current_user AS tai_khoan;
SELECT count(*) AS so_dong FROM iceberg.gold.fact_sales;
```

Câu đầu phải trả về `superset_service`. Câu sau trả số dòng của bảng Gold sau khi pipeline tạo bảng. Trên máy mới chưa có bảng, dùng `SHOW SCHEMAS FROM iceberg;` để kiểm tra kết nối tới catalog trước. [Trino 455 · Iceberg connector](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/connector/iceberg.md)

## 7. Đổi mật khẩu và đọc lỗi

Để đổi mật khẩu, chạy khối lệnh dưới đây tại thư mục repo. Thay `hocvien` bằng `superset_service` nếu đổi mật khẩu của Superset, rồi cập nhật **Secure extra** cùng lúc. Trino đọc lại tệp theo chu kỳ mặc định 5 giây. Thử bằng phiên đăng nhập mới. [Trino 455 · file.refresh-period](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md#password-authenticator-configuration)

```powershell
$authFolder = (Resolve-Path 'infrastructure/trino/.auth').Path
$authMount = "type=bind,source=$authFolder,target=/work"
docker run --rm -it --user 1000:1000 --mount $authMount --entrypoint htpasswd httpd:2.4.71 -B -C 10 /work/files/password.db hocvien
```

`-B` chọn bcrypt và `-C 10` đặt cost 10. Dùng lời nhắc nhập mật khẩu của `htpasswd` để tránh đưa mật khẩu lên dòng lệnh. Tùy chọn `-c` tạo lại tệp và xóa các tài khoản đã lưu. [Apache HTTP Server · htpasswd](https://httpd.apache.org/docs/2.4/programs/htpasswd.html#options)

Khi cần thay chứng chỉ lab, chuyển thư mục `.auth/files/tls` sang một tên dự phòng trong `.auth`, rồi chạy lại bước 1 và `docker compose restart trino`. Nhập CA mới vào Windows và Superset như bước kiểm tra HTTPS. Tệp mật khẩu và khóa nội bộ nằm ngoài thư mục `tls`. [Script tạo tệp](../infrastructure/trino/init-auth.sh) · [Trino 455 · Đặt chứng chỉ trên coordinator](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/tls.md#place-the-certificate-file)

| Dấu hiệu | Kiểm tra |
| --- | --- |
| Trino báo thiếu đường dẫn `.auth/files` hoặc thiếu `TRINO_INTERNAL_SHARED_SECRET` | Chạy bước 1 từ thư mục chứa `docker-compose.yml`. |
| Trino chưa `healthy` | Chạy `docker compose logs --tail 100 trino`. Tìm lỗi đầu tiên về đường dẫn, PEM, shared secret hoặc bộ xác thực. |
| Trình duyệt báo lỗi chứng chỉ | Kiểm tra CA của lab đã được nhập, thời hạn chứng chỉ và URL đang dùng tên `localhost`. Với Superset, dùng tên `trino` và nhập CA vào **Root certificate**. |
| `401 Unauthorized` hoặc `Invalid credentials` | Kiểm tra tên tài khoản và mật khẩu. Nếu vừa đổi mật khẩu, chờ vài giây rồi mở kết nối mới. |
| CLI chạy được, SQL Lab lỗi kết nối | Kiểm tra URI nội bộ dùng `trino:8443`, hai trường **Secure extra**, **Root certificate** và trạng thái tùy chọn mạo danh. |
| Đăng nhập được nhưng báo bảng Gold không tồn tại | Kiểm tra schema `gold` và trạng thái Airflow. Xác thực đã qua nếu câu `SELECT current_user` thành công. |

Thiết lập này dành cho lab một node. Trino của dự án dùng quyền hệ thống mặc định, cho phép hầu hết thao tác sau đăng nhập và ngoại lệ gồm mạo danh. Nếu triển khai cho nhiều người trên môi trường dùng chung, cần thiết kế chính sách truy cập bảng, dùng chứng chỉ từ CA được tổ chức tin cậy và đánh giá TLS giữa các node. [Trino 455 · System access control](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/built-in-system-access-control.md) · [Trino 455 · Hạn chế của chứng chỉ tự ký](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/tls.md#limitations-of-self-signed-certificates) · [Trino 455 · Internal TLS](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/internal-communication.md#configure-internal-tls)

## 8. Kết quả nghiệm thu trên lab Project DE

| Phép thử ngày 03/12/2026 | Kết quả |
| --- | --- |
| Trino sau khi tạo lại container | `healthy`, cổng HTTPS công bố tại `127.0.0.1:8082`. |
| Gửi SQL qua HTTPS bằng đúng mật khẩu | API trả `200` và `current_user` là `hocvien`. CLI liệt kê được `iceberg`, `oracle` và `system`. |
| Gửi SQL qua HTTPS với mật khẩu sai hoặc thiếu | API trả `401` trong cả hai trường hợp. |
| Gửi SQL qua HTTP nội bộ cổng `8080` | API trả `403`. |
| Gửi form đăng nhập Web UI qua HTTPS và xác minh bằng CA lab | Mật khẩu sai quay về trang đăng nhập. Mật khẩu đúng mở trang tổng quan và tạo cookie bảo mật. |
| Chạy hai câu SQL qua API của Superset SQL Lab | `current_user` là `superset_service`. Bảng `iceberg.gold.fact_sales` có **547.661 dòng** tại thời điểm thử. |

Khi em thử lại với bộ dữ liệu khác, hãy đối chiếu danh tính và trạng thái chấp nhận hoặc từ chối. Số dòng Gold thay đổi theo dữ liệu của mỗi máy.

## 9. Kiểm thử Cluster Overview và quyền truy cập

### Theo dõi một truy vấn thành công và một truy vấn lỗi

1. Mở [Superset SQL Lab](http://localhost:8088/sqllab/) và chọn **Trino - Iceberg**. Chạy câu đầu tiên. Kết quả đúng là `kiem_thu_sql_lab` và `superset_service`.
2. Mở [Trino Cluster Overview](https://localhost:8082/ui/) bằng tài khoản `hocvien`. Kiểm tra **Active Workers** bằng **1**, rồi bật bộ lọc **Finished** và tìm `kiem_thu_sql_lab` trong **Query Details**. Bấm vào mã truy vấn để xem trạng thái và chi tiết. Truy vấn ngắn có thể hoàn tất trước khi đồng hồ **Running Queries** kịp cập nhật.
3. Quay về SQL Lab và chạy riêng câu thứ hai. Câu này cố ý chuyển chữ thành số nguyên để tạo lỗi. Trong **Query Details**, bật bộ lọc **Failed** cho lỗi người dùng rồi tìm `kiem_thu_that_bai`. Trino báo `INVALID_CAST_ARGUMENT`.

```sql
SELECT 'kiem_thu_sql_lab' AS phep_thu, current_user AS tai_khoan;
SELECT CAST('kiem_thu_that_bai' AS BIGINT);
```

Sau khi thử xong, bấm **Log Out** ở Cluster Overview rồi tải lại `https://localhost:8082/ui/`. Trang phải yêu cầu đăng nhập lại. [Trino 455 · Theo dõi trạng thái truy vấn](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/admin/web-interface.md#user-interface-overview) · [Trino 455 · Đăng xuất Web UI](https://github.com/trinodb/trino/blob/455/core/trino-main/src/main/java/io/trino/server/ui/LoginResource.java#L92-L105)

### Kiểm tra quyền hiện có của `hocvien`

Chạy từng câu sau bằng [CLI đăng nhập với `hocvien`](#dùng-cli-trong-docker). Nếu dùng [tệp mật khẩu mã hóa trên Windows](#kiểm-tra-bằng-tệp-mật-khẩu-mã-hóa-trên-windows), thay đoạn SQL sau `--execute` bằng câu muốn thử.

```sql
SELECT 1 AS kiem_thu_gold FROM iceberg.gold.fact_sales LIMIT 1;
SELECT 1 AS kiem_thu_silver FROM iceberg.silver.customers LIMIT 1;

EXPLAIN (TYPE VALIDATE)
INSERT INTO iceberg.gold.fact_sales
SELECT * FROM iceberg.gold.fact_sales WHERE false;
```

Hai câu đầu kiểm tra được quyền đọc Gold và Silver bằng cách trả về một hằng số. Trên lab, cả hai trả `1`. Câu cuối kiểm tra cú pháp, bảng và quyền ở bước phân tích câu `INSERT`. Kết quả lab là `true`. `EXPLAIN (TYPE VALIDATE)` chỉ xác thực câu lệnh SQL và không thực hiện ghi dữ liệu. [Trino 455 · EXPLAIN TYPE VALIDATE](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/sql/explain.md#explain-type-validate) · [Trino 455 · Kiểm tra quyền INSERT khi phân tích SQL](https://github.com/trinodb/trino/blob/455/core/trino-main/src/main/java/io/trino/sql/analyzer/StatementAnalyzer.java#L560-L570)

Trên lab, `hocvien` cũng xem được chi tiết truy vấn do `superset_service` gửi. Trino từ chối khi `hocvien` yêu cầu chạy SQL dưới tên `superset_service`. Hai kết quả này phù hợp với cấu hình phân quyền mặc định của Trino. Superset hiện chỉ có một tài khoản quản trị hoạt động, nên mục này chưa kiểm tra việc phân quyền giữa hai người dùng Superset. [Trino 455 · Quyền của Web UI](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/admin/web-interface.md#authentication) · [Trino 455 · System access control](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/built-in-system-access-control.md)

## 10. Phân quyền theo catalog (file `rules.json`)

Trước đây mọi tài khoản đăng nhập được đều có toàn quyền trên cả catalog `oracle`, tức là có thể `INSERT`/`DELETE`/`DROP` thẳng vào DB nguồn qua Trino. Từ bản này Trino bật phân quyền theo file: `infrastructure/trino/etc/access-control.properties` trỏ tới `infrastructure/trino/etc/rules.json`. Trino áp dụng **luật đầu tiên khớp**, đọc từ trên xuống; không khớp luật nào thì bị từ chối. Trino đọc lại file mỗi 60 giây nên sửa quyền không cần restart. [Trino · File-based access control](https://trino.io/docs/current/security/file-system-access-control.html)

| Tài khoản | `iceberg` | `oracle` | `system` |
|---|---|---|---|
| `superset_service`, `airflow_service` | chỉ đọc | không thấy | chỉ đọc |
| Người dùng khác (vd `hocvien`, DE/vận hành) | toàn quyền (xoá/nạp lại bảng, xem `lenh-van-hanh-giam-sat.md` mục 4) | chỉ đọc | chỉ đọc |

Kiểm tra sau khi bật:

```powershell
# superset_service không ghi được vào Gold và không thấy catalog oracle
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user superset_service --password --execute "SHOW CATALOGS; EXPLAIN (TYPE VALIDATE) DELETE FROM iceberg.gold.dim_date WHERE 1 = 0"
# hocvien không ghi được vào Oracle
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "EXPLAIN (TYPE VALIDATE) DELETE FROM oracle.lakehouse.customers WHERE 1 = 0"
```

Kết quả đúng: lệnh đầu chỉ liệt kê `iceberg` và `system` rồi báo `Access Denied` ở câu `DELETE`; lệnh sau báo `Access Denied`.

**Rollback:** xoá `infrastructure/trino/etc/access-control.properties` rồi `docker compose restart trino`. Trino quay về mặc định cho phép tất cả.
