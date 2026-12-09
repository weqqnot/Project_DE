-- =====================================================================
-- KHÔI PHỤC 4 BẢNG ORACLE VỀ TRƯỚC KHI CHẠY 01-sinh-du-lieu.sql
-- =====================================================================
-- Chép lại toàn bộ dữ liệu từ các bản sao lưu *_BAK_1209 (do 01-sinh-du-lieu.sql tạo ra).
-- Bản sao lưu được GIỮ LẠI sau khi khôi phục; xoá tay khi không cần nữa:
--   DROP TABLE LAKEHOUSE.SALES_BAK_1209 PURGE;  (tương tự CUSTOMERS / PRODUCTS / STORES)
--
-- Lưu ý: Lakehouse KHÔNG tự lùi theo. Nếu pipeline đã nạp dữ liệu bơm thêm vào Bronze/Silver/Gold
-- thì phải reset lakehouse rồi nạp lại từ đầu.
--
-- Cách chạy (từ thư mục gốc repo):
--   docker exec -i oracle-db sqlplus -s "/ as sysdba" < infrastructure/testdata/oracle-1trieu/99-khoi-phuc.sql
-- =====================================================================

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET FEEDBACK OFF

ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;

-- 1. Xoá dữ liệu hiện tại rồi chép lại từ bản sao lưu, trong 1 giao dịch
BEGIN
    DELETE FROM SALES;     INSERT INTO SALES     SELECT * FROM SALES_BAK_1209;
    DELETE FROM CUSTOMERS; INSERT INTO CUSTOMERS SELECT * FROM CUSTOMERS_BAK_1209;
    DELETE FROM PRODUCTS;  INSERT INTO PRODUCTS  SELECT * FROM PRODUCTS_BAK_1209;
    DELETE FROM STORES;    INSERT INTO STORES    SELECT * FROM STORES_BAK_1209;
    COMMIT;
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        RAISE;
END;
/

-- 2. Cập nhật thống kê
BEGIN
    FOR t IN (SELECT column_value AS name FROM TABLE(sys.odcivarchar2list('CUSTOMERS', 'PRODUCTS', 'STORES', 'SALES'))) LOOP
        DBMS_STATS.GATHER_TABLE_STATS('LAKEHOUSE', t.name);
    END LOOP;
END;
/

SET FEEDBACK ON
PROMPT ===== Số dòng sau khi khôi phục =====
SELECT 'CUSTOMERS' AS bang, COUNT(*) AS tong FROM CUSTOMERS
UNION ALL SELECT 'PRODUCTS', COUNT(*) FROM PRODUCTS
UNION ALL SELECT 'STORES',   COUNT(*) FROM STORES
UNION ALL SELECT 'SALES',    COUNT(*) FROM SALES;

EXIT
