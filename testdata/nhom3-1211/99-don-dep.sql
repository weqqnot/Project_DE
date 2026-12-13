-- NHÓM 3 - DỌN DẸP ORACLE: trả cửa hàng 8201 về bản gốc (lưu ở NHOM3_CH_GOC), xoá đơn 831xxxxx của lượt E2.
-- Chỉ dọn Oracle; dữ liệu đã nạp vào lakehouse giữ nguyên làm lịch sử kiểm thử.
-- Chạy: MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < testdata/nhom3-1211/99-don-dep.sql
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET FEEDBACK OFF
ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;
UPDATE STORES s SET ("square_meters", "updated_at") =
    (SELECT g."square_meters", g."updated_at" FROM NHOM3_CH_GOC g WHERE g."store_key" = s."store_key")
WHERE s."store_key" IN (SELECT "store_key" FROM NHOM3_CH_GOC);
DELETE FROM SALES WHERE "order_number" LIKE '831%';
COMMIT;
DROP TABLE NHOM3_CH_GOC PURGE;
PROMPT Nhom 3: da don Oracle.
EXIT
