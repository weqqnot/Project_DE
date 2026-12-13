-- =====================================================================
-- DỌN DỮ LIỆU NHÓM 2 KHỎI ORACLE (chỉ chạy khi muốn bỏ dữ liệu thử)
-- =====================================================================
-- Xoá đúng các dòng lượt A đã thêm: dải mã dành riêng + phiên bản đổi giá ngày 12/12 của 820001-820005.
-- Không đụng lakehouse: muốn lùi Bronze / Silver / Gold thì dùng mốc snapshot (README.md mục 4).
-- Cách chạy (Git Bash, từ thư mục gốc repo):
--   MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < testdata/nhom2-1211/99-don-dep.sql
-- =====================================================================
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET DEFINE OFF
SET SERVEROUTPUT ON SIZE UNLIMITED
SET FEEDBACK ON

ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;

-- 1. Sales lượt A: đơn 83.000.001 - 83.999.999
DELETE FROM SALES
WHERE CASE WHEN REGEXP_LIKE("order_number", '^[0-9]+$') THEN TO_NUMBER("order_number") END BETWEEN 83000001 AND 83999999;

-- 2. Master mới của lượt A
DELETE FROM CUSTOMERS WHERE "customer_key" BETWEEN 8300001 AND 8300020;
DELETE FROM PRODUCTS  WHERE "product_key"  BETWEEN 830001 AND 830003;
DELETE FROM STORES    WHERE "store_key" = 8301;

-- 3. Phiên bản đổi giá ngày 12/12 của 5 sản phẩm bộ 1 (giữ phiên bản gốc ngày 10/12)
DELETE FROM PRODUCTS
WHERE "product_key" BETWEEN 820001 AND 820005 AND "updated_at" >= TIMESTAMP '2026-12-12 00:00:00';

COMMIT;
PROMPT Nhom 2: da don xong phan Oracle.
EXIT
