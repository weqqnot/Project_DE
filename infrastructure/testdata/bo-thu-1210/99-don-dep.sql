-- =====================================================================
-- DỌN DỮ LIỆU THỬ BỘ 1 + BỘ 2 KHỎI ORACLE (trả nguồn về như trước khi chạy oracle.sql)
-- =====================================================================
-- Cách chạy (Git Bash, từ thư mục gốc repo):
--   MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < infrastructure/testdata/bo-thu-1210/99-don-dep.sql
--
-- Xoá / khôi phục:
--   SALES      xoá đơn 82.000.000 - 82.999.999 (đơn bộ 1, bộ 2); trả 100 dòng cũ về bản gốc (BT1210_BAN_GOC)
--   STORES     xoá cửa hàng 8.200 - 8.299; trả 2 cửa hàng cũ về bản gốc (BT1210_CH_GOC)
--   CUSTOMERS  xoá mọi dòng updated_at >= 2026-12-10 (khách mới + phiên bản chuyển nhà / xoá mềm)
--   PRODUCTS   xoá mọi dòng updated_at >= 2026-12-10 (sản phẩm mới + phiên bản tăng giá)
--   rồi xoá các bảng BT1210_*.
-- oracle.sql bộ 1 đã kiểm tra nguồn KHÔNG có dòng nào từ 10/12 trước khi ghi, nên xoá theo ngày chỉ trúng dòng thử.
--
-- Chỉ dọn Oracle. Còn phải: xoá file CSV thử trong data/ và lùi lakehouse về snapshot trước khi thử
-- (xem README.md, mục Dọn dẹp).
-- =====================================================================

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET SERVEROUTPUT ON SIZE UNLIMITED
SET FEEDBACK OFF

ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;

DECLARE
    FUNCTION co_bang(p_ten VARCHAR2) RETURN BOOLEAN IS
        v_n NUMBER;
    BEGIN
        SELECT COUNT(*) INTO v_n FROM all_tables WHERE owner = 'LAKEHOUSE' AND table_name = p_ten;
        RETURN v_n > 0;
    END;

    PROCEDURE in_so_dong(p_viec VARCHAR2) IS
    BEGIN
        DBMS_OUTPUT.PUT_LINE(RPAD(p_viec, 45) || ': ' || SQL%ROWCOUNT || ' dong');
    END;
BEGIN
    -- 1. SALES
    DELETE FROM SALES WHERE LENGTH("order_number") = 8 AND "order_number" BETWEEN '82000000' AND '82999999';
    in_so_dong('SALES xoa don thu');
    -- Bảng sao lưu có thể chưa có (bộ 1 chưa ghi lần nào) nên dùng SQL động, không viết thẳng tên bảng
    IF co_bang('BT1210_BAN_GOC') THEN
        EXECUTE IMMEDIATE '
            UPDATE SALES s
            SET ("quantity", "updated_at", "is_deleted") = (
                SELECT g."quantity", g."updated_at", g."is_deleted" FROM BT1210_BAN_GOC g
                WHERE g."order_number" = s."order_number" AND g."line_item" = s."line_item")
            WHERE ("order_number", "line_item") IN (SELECT "order_number", "line_item" FROM BT1210_BAN_GOC)';
        in_so_dong('SALES tra dong cu ve ban goc');
    END IF;

    -- 2. STORES
    DELETE FROM STORES WHERE "store_key" BETWEEN 8200 AND 8299;
    in_so_dong('STORES xoa cua hang thu');
    IF co_bang('BT1210_CH_GOC') THEN
        EXECUTE IMMEDIATE '
            UPDATE STORES s
            SET ("square_meters", "updated_at", "is_deleted") = (
                SELECT g."square_meters", g."updated_at", g."is_deleted" FROM BT1210_CH_GOC g
                WHERE g."store_key" = s."store_key")
            WHERE "store_key" IN (SELECT "store_key" FROM BT1210_CH_GOC)';
        in_so_dong('STORES tra cua hang cu ve ban goc');
    END IF;

    -- 3. CUSTOMERS, PRODUCTS
    DELETE FROM CUSTOMERS WHERE "updated_at" >= TIMESTAMP '2026-12-10 00:00:00';
    in_so_dong('CUSTOMERS xoa dong tu 10/12');
    DELETE FROM PRODUCTS WHERE "updated_at" >= TIMESTAMP '2026-12-10 00:00:00';
    in_so_dong('PRODUCTS xoa dong tu 10/12');

    COMMIT;

    -- 4. Bảng sao lưu (DROP tự COMMIT nên để sau cùng, khi dữ liệu đã khôi phục xong)
    FOR t IN (SELECT table_name FROM all_tables
              WHERE owner = 'LAKEHOUSE' AND table_name LIKE 'BT1210\_%' ESCAPE '\') LOOP
        EXECUTE IMMEDIATE 'DROP TABLE LAKEHOUSE.' || t.table_name || ' PURGE';
        DBMS_OUTPUT.PUT_LINE('Da xoa bang ' || t.table_name);
    END LOOP;
END;
/

PROMPT Da don xong du lieu thu bo 1 + bo 2 trong Oracle.
EXIT
