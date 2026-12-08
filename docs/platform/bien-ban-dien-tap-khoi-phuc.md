# Biên bản diễn tập khôi phục catalog Iceberg — 06/12/2026

> Người thực hiện: Data Platform. Làm theo `van-hanh-platform.md` mục 5, "Diễn tập khôi phục". Chỉ khôi phục vào DB tạm `restore_drill`, **không đụng DB thật**.

## Mục tiêu

Chứng minh rằng nếu DB catalog Iceberg (`iceberg_catalog_lakehouse`) bị hỏng hoặc bị xoá, bản sao lưu tự động có thể dựng lại đầy đủ "mục lục" của mọi bảng.

## Các bước đã làm

| # | Bước | Kết quả |
|---|---|---|
| 1 | Lấy bản sao lưu tự động mới nhất `backups/postgres/20261206T083542Z/iceberg_catalog_lakehouse.dump` | Có |
| 2 | Chép file dump vào container `postgres` | OK |
| 3 | `CREATE DATABASE restore_drill` rồi `pg_restore --no-owner` | OK, không lỗi |
| 4 | Đếm bảng theo namespace trong DB tạm, so với DB thật | **Khớp hoàn toàn** (bảng dưới) |
| 5 | `DROP DATABASE restore_drill`, xoá file tạm | Đã dọn |

| Namespace | DB thật | Bản khôi phục |
|---|---|---|
| `audit` | 2 | 2 |
| `bronze` | 5 | 5 |
| `silver` | 5 | 5 |
| `gold` | 6 | 6 |
| `quarantine` | 1 | 1 |
| `legacy_20261206` | 21 | 21 |
| `legacy_20261206b` | 14 | 14 |

**Thời gian khôi phục: dưới 2 giây.** Catalog chỉ chứa con trỏ tới file metadata trên MinIO, không chứa dữ liệu, nên rất nhỏ.

## Phát hiện trong lúc diễn tập

- **Lỗi:** sau khi Docker khởi động lại (07:35), `pg-backup` chạy trước khi Postgres sẵn sàng. Lần sao lưu đó lỗi `Connection refused`, rồi script **chờ 24 giờ** mới thử lại.
- **Vì sao không ai biết:** healthcheck vẫn báo `healthy` vì bản cũ chưa quá 36 giờ.
- **Đã sửa:** khi lỗi, `infrastructure/backup/pg_backup.sh` thử lại sau 5 phút. Sau khi sửa, bản `20261206T083542Z` được tạo ngay.

## Kết luận

- Bản sao lưu dùng được.
- Quy trình khôi phục ở `van-hanh-platform.md` mục 5 chạy đúng.
- Nên diễn tập lại mỗi tháng, hoặc sau mỗi lần đổi cấu hình Postgres.
