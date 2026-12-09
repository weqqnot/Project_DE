-- =====================================================================
-- BƠM DỮ LIỆU ORACLE LÊN ĐỦ 1 TRIỆU DÒNG SALES (CSV + ORACLE)
-- =====================================================================
-- Mục đích: chuẩn bị 1 lần chạy INCREMENTAL lớn để thử tải + thử DQ + thử SCD2.
--   - CSV giữ nguyên (data/sales: 500.002 dòng).
--   - Oracle SALES được thêm dòng cho tới khi CSV + Oracle = 1.000.000.
--   - CUSTOMERS / PRODUCTS / STORES thêm vài nghìn / vài trăm / vài chục dòng.
--   - Cài sẵn ca thử SCD2 (đổi thông tin, xoá mềm, khôi phục, đổi 2 lần trong 1 lô,
--     "đổi" mà nội dung y hệt) và ~0,1% dòng lỗi DQ.
--
-- Mọi dòng thêm / sửa đều có updated_at trong [2026-12-05 00:00, 2026-12-09 00:00):
-- mới hơn mốc Bronze hiện tại (2026-12-04 02:02:38) nên lần chạy incremental kế tiếp nhận hết.
--
-- Cách chạy (từ thư mục gốc repo, Oracle đang chạy):
--   docker exec -i oracle-db sqlplus -s "/ as sysdba" < infrastructure/testdata/oracle-1trieu/01-sinh-du-lieu.sql
--   (Git Bash trên Windows: đặt trước  MSYS_NO_PATHCONV=1  để "/" không bị đổi thành đường dẫn)
--
-- Quay lại trạng thái trước khi bơm: 99-khoi-phuc.sql (chép lại từ các bảng *_BAK_1209).
--
-- Cấu trúc:
--   Phần A  chuẩn bị : chặn chạy 2 lần, sao lưu, tạo các bảng nháp TMP_SINH_* (chọn ngẫu nhiên trước)
--   Phần B  ghi dữ liệu: toàn bộ INSERT / UPDATE trong 1 giao dịch, lỗi giữa chừng -> ROLLBACK hết
--   Phần C  dọn dẹp  : cập nhật thống kê, in số dòng, xoá bảng nháp
--
-- Lưu ý cột: bảng nguồn đặt tên cột chữ thường nên phải viết trong ngoặc kép, vd "customer_key".
-- =====================================================================

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET SERVEROUTPUT ON SIZE UNLIMITED
SET FEEDBACK OFF
SET LINESIZE 200

ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;

-- =====================================================================
-- PHẦN A. CHUẨN BỊ
-- =====================================================================

-- A1. Chặn chạy lần 2: đơn 7000001 là đơn đầu tiên script này tạo ra
DECLARE
    v_n NUMBER;
BEGIN
    SELECT COUNT(*) INTO v_n FROM SALES WHERE "order_number" = '7000001';
    IF v_n > 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Script đã chạy rồi (đã có đơn 7000001). Muốn chạy lại: chạy 99-khoi-phuc.sql trước.');
    END IF;
END;
/

-- A2. Xoá bảng nháp / bản sao lưu cũ (nếu lần trước chạy lỗi giữa chừng thì dữ liệu gốc vẫn nguyên, sao lưu lại được)
BEGIN
    FOR t IN (SELECT table_name FROM all_tables
              WHERE owner = 'LAKEHOUSE' AND (table_name LIKE 'TMP\_SINH\_%' ESCAPE '\' OR table_name LIKE '%\_BAK\_1209' ESCAPE '\')) LOOP
        EXECUTE IMMEDIATE 'DROP TABLE LAKEHOUSE.' || t.table_name || ' PURGE';
    END LOOP;
END;
/

-- A3. Sao lưu 4 bảng nguồn (Bronze không đọc các bảng *_BAK_1209)
CREATE TABLE CUSTOMERS_BAK_1209 AS SELECT * FROM CUSTOMERS;
CREATE TABLE PRODUCTS_BAK_1209  AS SELECT * FROM PRODUCTS;
CREATE TABLE STORES_BAK_1209    AS SELECT * FROM STORES;
CREATE TABLE SALES_BAK_1209     AS SELECT * FROM SALES;

-- Cố định hạt giống ngẫu nhiên: chạy lại trên cùng dữ liệu gốc ra cùng kết quả
EXEC DBMS_RANDOM.SEED(20261209);

-- ---------------------------------------------------------------------
-- A4. KHÁCH HÀNG
-- ---------------------------------------------------------------------
-- Phiên bản hiện tại của mỗi khách (bản có updated_at mới nhất), bỏ khách TEST (mã >= 9.000.000),
-- khách đã xoá và khách thiếu tên. Mỗi dòng có:
--   rn = số thứ tự để bốc ngẫu nhiên theo số
--   g  = thứ hạng ngẫu nhiên, dùng để chia nhóm ca thử SCD2 (xem phần B1)
--   r1, r2 = 2 khách ngẫu nhiên khác để lấy địa chỉ mới (ca "chuyển nhà")
CREATE TABLE TMP_SINH_CUR_CUST AS
SELECT x.*,
       ROW_NUMBER() OVER (ORDER BY "customer_key") AS rn,
       ROW_NUMBER() OVER (ORDER BY DBMS_RANDOM.VALUE) AS g,
       TRUNC(DBMS_RANDOM.VALUE * COUNT(*) OVER ()) + 1 AS r1,
       TRUNC(DBMS_RANDOM.VALUE * COUNT(*) OVER ()) + 1 AS r2
FROM (
    SELECT c.*, ROW_NUMBER() OVER (PARTITION BY "customer_key" ORDER BY "updated_at" DESC) AS v
    FROM CUSTOMERS c
    WHERE "customer_key" < 9000000
) x
WHERE x.v = 1 AND x."is_deleted" = 0 AND x."name" IS NOT NULL;

-- Khách mới: n = 1..2000 là khách tốt, n = 2001..2003 là khách thiếu tên (DQ-01).
-- Mã khách tiếp nối theo bước 20 như dữ liệu có sẵn. ra = lấy giới tính + tên, rb = lấy địa chỉ.
CREATE TABLE TMP_SINH_NEW_CUST AS
SELECT n,
       (SELECT MAX("customer_key") FROM CUSTOMERS WHERE "customer_key" < 9000000) + 20 * n AS k,
       TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_CUR_CUST)) + 1 AS ra,
       TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_CUR_CUST)) + 1 AS rb,
       DATE '1950-01-01' + TRUNC(DBMS_RANDOM.VALUE * 20000) AS birthday,
       TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND') AS upd
FROM (SELECT ROWNUM AS n FROM dual CONNECT BY LEVEL <= 2003);

-- ---------------------------------------------------------------------
-- A5. SẢN PHẨM
-- ---------------------------------------------------------------------
CREATE TABLE TMP_SINH_CUR_PROD AS
SELECT x.*,
       ROW_NUMBER() OVER (ORDER BY "product_key") AS rn,
       ROW_NUMBER() OVER (ORDER BY DBMS_RANDOM.VALUE) AS g
FROM (
    SELECT p.*, ROW_NUMBER() OVER (PARTITION BY "product_key" ORDER BY "updated_at" DESC) AS v
    FROM PRODUCTS p
    WHERE "product_key" < 900000
) x
WHERE x.v = 1 AND x."is_deleted" = 0
  AND x."unit_cost_usd" >= 0 AND x."unit_price_usd" > 0 AND x."unit_cost_usd" <= x."unit_price_usd"
  AND x."category" IS NOT NULL AND x."subcategory" IS NOT NULL;

-- Sản phẩm mới: n = 1..500 tốt, n = 501..506 lỗi DQ (xem B2).
-- ra = sản phẩm mẫu (hãng, nhóm hàng, giá vốn), rb = lấy màu. cf/mf = hệ số giá vốn / hệ số lời.
CREATE TABLE TMP_SINH_NEW_PROD AS
SELECT n,
       (SELECT MAX("product_key") FROM PRODUCTS WHERE "product_key" < 900000) + n AS k,
       TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_CUR_PROD)) + 1 AS ra,
       TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_CUR_PROD)) + 1 AS rb,
       DBMS_RANDOM.VALUE(0.9, 1.1) AS cf,
       DBMS_RANDOM.VALUE(1.2, 2.0) AS mf,
       TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND') AS upd
FROM (SELECT ROWNUM AS n FROM dual CONNECT BY LEVEL <= 506);

-- ---------------------------------------------------------------------
-- A6. CỬA HÀNG (chỉ cửa hàng thật, bỏ store 0 = Online và mã TEST >= 900.000)
-- ---------------------------------------------------------------------
-- g: cửa hàng có diện tích 1..1499 m2 xếp trước -> nhóm "nới diện tích" (g 1..15) chắc chắn đổi hạng.
CREATE TABLE TMP_SINH_CUR_STORE AS
SELECT s.*,
       ROW_NUMBER() OVER (ORDER BY "store_key") AS rn,
       ROW_NUMBER() OVER (ORDER BY CASE WHEN "square_meters" BETWEEN 1 AND 1499 THEN 0 ELSE 1 END,
                                   DBMS_RANDOM.VALUE) AS g
FROM STORES s
WHERE "store_key" BETWEEN 1 AND 899999 AND "is_deleted" = 0 AND "square_meters" > 0
  AND "country" IS NOT NULL AND "state" IS NOT NULL;

-- Cửa hàng mới: n = 1..20 tốt, n = 21 (0 m2) và 22 (NULL m2) lỗi DQ-02.
CREATE TABLE TMP_SINH_NEW_STORE AS
SELECT n,
       (SELECT MAX("store_key") FROM STORES WHERE "store_key" < 900000) + n AS k,
       TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_CUR_STORE)) + 1 AS ra,
       CASE n WHEN 21 THEN 0 WHEN 22 THEN NULL ELSE TRUNC(DBMS_RANDOM.VALUE(300, 2500)) END AS sqm,
       DATE '2026-06-01' + TRUNC(DBMS_RANDOM.VALUE * 180) AS open_date,
       TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND') AS upd
FROM (SELECT ROWNUM AS n FROM dual CONNECT BY LEVEL <= 22);

-- ---------------------------------------------------------------------
-- A7. "KHO" MÃ HỢP LỆ ĐỂ ĐƠN HÀNG MỚI THAM CHIẾU
-- ---------------------------------------------------------------------
-- Gồm mã hiện có (trừ những mã sẽ bị xoá mềm ở phần B) + mã mới tốt.
-- Đánh số rn liên tục 1..N để bốc ngẫu nhiên bằng 1 số.
CREATE TABLE TMP_SINH_POOL_CUST AS
SELECT ROWNUM AS rn, k FROM (
    SELECT "customer_key" AS k FROM TMP_SINH_CUR_CUST WHERE g NOT BETWEEN 301 AND 350
    UNION ALL
    SELECT k FROM TMP_SINH_NEW_CUST WHERE n <= 2000
);

CREATE TABLE TMP_SINH_POOL_PROD AS
SELECT ROWNUM AS rn, k FROM (
    SELECT "product_key" AS k FROM TMP_SINH_CUR_PROD WHERE g NOT BETWEEN 201 AND 220
    UNION ALL
    SELECT k FROM TMP_SINH_NEW_PROD WHERE n <= 500
);

CREATE TABLE TMP_SINH_POOL_STORE AS
SELECT ROWNUM AS rn, k FROM (
    SELECT "store_key" AS k FROM TMP_SINH_CUR_STORE WHERE g NOT BETWEEN 16 AND 18
    UNION ALL
    SELECT k FROM TMP_SINH_NEW_STORE WHERE n <= 20
);

-- ---------------------------------------------------------------------
-- A8. ĐƠN HÀNG MỚI (sinh dư 180.000 đơn, phần B cắt đúng số dòng cần)
-- ---------------------------------------------------------------------
-- Số dòng mỗi đơn (1..7) theo đúng tỉ lệ trong CSV: 35% 1 dòng, 25% 2 dòng, 15% 3 dòng, ... 3% 7 dòng.
-- ROWNUM trong truy vấn con giữ mỗi số ngẫu nhiên u chỉ được tính 1 lần cho mỗi đơn.
CREATE TABLE TMP_SINH_ORD AS
SELECT n,
       1 + CASE WHEN u < 0.649 THEN 1 ELSE 0 END + CASE WHEN u < 0.400 THEN 1 ELSE 0 END
         + CASE WHEN u < 0.249 THEN 1 ELSE 0 END + CASE WHEN u < 0.150 THEN 1 ELSE 0 END
         + CASE WHEN u < 0.081 THEN 1 ELSE 0 END + CASE WHEN u < 0.031 THEN 1 ELSE 0 END AS nlines,
       order_date,
       CASE WHEN online_u < 0.08 THEN 1 ELSE 0 END AS is_online,  -- ~8% đơn online như dữ liệu có sẵn
       c_rn, s_rn, ship_days, upd
FROM (
    SELECT ROWNUM AS n,
           DBMS_RANDOM.VALUE AS u,
           DBMS_RANDOM.VALUE AS online_u,
           DATE '2021-02-01' + TRUNC(DBMS_RANDOM.VALUE * (DATE '2026-12-04' - DATE '2021-02-01' + 1)) AS order_date,
           TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_POOL_CUST)) + 1 AS c_rn,
           TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_POOL_STORE)) + 1 AS s_rn,
           TRUNC(DBMS_RANDOM.VALUE(1, 11)) AS ship_days,
           TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND') AS upd
    FROM dual CONNECT BY LEVEL <= 180000
);

-- Dòng hàng: mỗi dòng 1 sản phẩm, số lượng 1..5.
-- dq_u < 0.001 (~0,1%) -> dòng lỗi; dq_t chọn loại lỗi (xem B4).
CREATE TABLE TMP_SINH_LINE AS
SELECT o.n, l.li,
       TRUNC(DBMS_RANDOM.VALUE * (SELECT COUNT(*) FROM TMP_SINH_POOL_PROD)) + 1 AS p_rn,
       TRUNC(DBMS_RANDOM.VALUE(1, 6)) AS qty,
       DBMS_RANDOM.VALUE AS dq_u,
       DBMS_RANDOM.VALUE AS dq_t
FROM TMP_SINH_ORD o
JOIN (SELECT LEVEL AS li FROM dual CONNECT BY LEVEL <= 7) l ON l.li <= o.nlines;

-- ---------------------------------------------------------------------
-- A9. DÒNG SALES CŨ SẼ BỊ SỬA (sales là SCD1: Silver ghi đè, không tăng số dòng)
-- ---------------------------------------------------------------------
-- g 1..500 sửa số lượng (+1), g 501..600 huỷ (xoá mềm). Chỉ chọn đơn số thật, bỏ đơn TEST-*.
CREATE TABLE TMP_SINH_SALES_UPD AS
SELECT "order_number", "line_item", ROW_NUMBER() OVER (ORDER BY DBMS_RANDOM.VALUE) AS g
FROM SALES
WHERE REGEXP_LIKE("order_number", '^[0-9]+$') AND "is_deleted" = 0 AND "quantity" BETWEEN 1 AND 4;

-- =====================================================================
-- PHẦN B. GHI DỮ LIỆU (1 giao dịch)
-- =====================================================================
DECLARE
    -- Mốc giờ cố định cho các ca SCD2 cần thứ tự rõ ràng
    c_t1 CONSTANT TIMESTAMP := TIMESTAMP '2026-12-05 09:00:00';
    c_t2 CONSTANT TIMESTAMP := TIMESTAMP '2026-12-07 09:00:00';
    -- Số dòng sales CSV hiện có (data/sales, 20 file 2026-11-04..23), không đổi
    c_csv_sales CONSTANT NUMBER := 500002;
    v_add NUMBER;
    -- Ghi chú: giờ ngẫu nhiên của mọi dòng thêm / sửa nằm trong [05/12 00:00, 09/12 00:00)
    -- = TIMESTAMP '2026-12-05' + 0..345.599 giây (viết thẳng trong câu SQL vì SQL không gọi được hàm PL/SQL cục bộ)

BEGIN
    -- -----------------------------------------------------------------
    -- B1. CUSTOMERS (PK = customer_key + updated_at -> mỗi thay đổi là 1 dòng mới ở nguồn)
    -- -----------------------------------------------------------------
    -- 2.000 khách mới + 3 khách thiếu tên (DQ-01)
    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT nc.k, a."gender", CASE WHEN nc.n > 2000 THEN NULL ELSE a."name" END,
           b."city", b."state_code", b."state", b."zip_code", b."country", b."continent",
           nc.birthday, nc.upd, 0
    FROM TMP_SINH_NEW_CUST nc
    JOIN TMP_SINH_CUR_CUST a ON a.rn = nc.ra
    JOIN TMP_SINH_CUR_CUST b ON b.rn = nc.rb;

    -- g 1..300: chuyển nhà (địa chỉ lấy từ khách r2) -> 1 phiên bản mới
    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT c."customer_key", c."gender", c."name", geo."city", geo."state_code", geo."state", geo."zip_code",
           geo."country", geo."continent", c."birthday", TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND'), 0
    FROM TMP_SINH_CUR_CUST c JOIN TMP_SINH_CUR_CUST geo ON geo.rn = c.r2
    WHERE c.g BETWEEN 1 AND 300;

    -- g 301..350: xoá mềm -> 1 phiên bản mới, is_deleted = true
    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT "customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
           "country", "continent", "birthday", TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND'), 1
    FROM TMP_SINH_CUR_CUST WHERE g BETWEEN 301 AND 350;

    -- g 351..370: đổi 2 lần trong cùng 1 lô (05/12 và 07/12) -> 2 phiên bản mới, bản 07/12 là hiện tại
    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT c."customer_key", c."gender", c."name", geo."city", geo."state_code", geo."state", geo."zip_code",
           geo."country", geo."continent", c."birthday", c_t1, 0
    FROM TMP_SINH_CUR_CUST c JOIN TMP_SINH_CUR_CUST geo ON geo.rn = c.r2
    WHERE c.g BETWEEN 351 AND 370;

    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT c."customer_key", c."gender", c."name", geo."city", geo."state_code", geo."state", geo."zip_code",
           geo."country", geo."continent", c."birthday", c_t2, 0
    FROM TMP_SINH_CUR_CUST c JOIN TMP_SINH_CUR_CUST geo ON geo.rn = c.r1
    WHERE c.g BETWEEN 351 AND 370;

    -- g 371..380: xoá mềm 05/12 rồi khôi phục 07/12 -> 2 phiên bản mới, cuối cùng is_deleted = false
    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT "customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
           "country", "continent", "birthday", ts, del
    FROM TMP_SINH_CUR_CUST
    CROSS JOIN (SELECT c_t1 AS ts, 1 AS del FROM dual UNION ALL SELECT c_t2, 0 FROM dual)
    WHERE g BETWEEN 371 AND 380;

    -- g 381..400: updated_at mới nhưng nội dung y hệt -> KHÔNG được sinh phiên bản mới
    INSERT INTO CUSTOMERS ("customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                           "country", "continent", "birthday", "updated_at", "is_deleted")
    SELECT "customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
           "country", "continent", "birthday", TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND'), 0
    FROM TMP_SINH_CUR_CUST WHERE g BETWEEN 381 AND 400;

    -- -----------------------------------------------------------------
    -- B2. PRODUCTS (PK = product_key + updated_at)
    -- -----------------------------------------------------------------
    -- 500 sản phẩm mới (tên = hãng + nhóm hàng + màu như dữ liệu có sẵn) + 6 sản phẩm lỗi:
    --   501: giá bán = 0 (DQ-02)      502: giá bán âm (DQ-02)       503: giá vốn âm (DQ-02)
    --   504: giá vốn > giá bán (DQ-03) 505: thiếu category (DQ-01)  506: thiếu subcategory (DQ-01)
    INSERT INTO PRODUCTS ("product_key", "product_name", "brand", "color", "unit_cost_usd", "unit_price_usd",
                          "subcategory_key", "subcategory", "category_key", "category", "updated_at", "is_deleted")
    SELECT np.k,
           a."brand" || ' ' || a."subcategory" || ' ' || b."color",
           a."brand", b."color",
           CASE np.n WHEN 503 THEN -1 ELSE ROUND(a."unit_cost_usd" * np.cf, 2) END,
           CASE np.n WHEN 501 THEN 0
                     WHEN 502 THEN -5
                     WHEN 504 THEN ROUND(a."unit_cost_usd" * np.cf * 0.8, 2)  -- bán lỗ
                     ELSE ROUND(a."unit_cost_usd" * np.cf * np.mf, 2) END,
           a."subcategory_key",
           CASE np.n WHEN 506 THEN NULL ELSE a."subcategory" END,
           a."category_key",
           CASE np.n WHEN 505 THEN NULL ELSE a."category" END,
           np.upd, 0
    FROM TMP_SINH_NEW_PROD np
    JOIN TMP_SINH_CUR_PROD a ON a.rn = np.ra
    JOIN TMP_SINH_CUR_PROD b ON b.rn = np.rb;

    -- g 1..200: tăng giá bán 5–15% -> 1 phiên bản mới
    INSERT INTO PRODUCTS ("product_key", "product_name", "brand", "color", "unit_cost_usd", "unit_price_usd",
                          "subcategory_key", "subcategory", "category_key", "category", "updated_at", "is_deleted")
    SELECT "product_key", "product_name", "brand", "color", "unit_cost_usd",
           ROUND("unit_price_usd" * DBMS_RANDOM.VALUE(1.05, 1.15), 2),
           "subcategory_key", "subcategory", "category_key", "category", TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND'), 0
    FROM TMP_SINH_CUR_PROD WHERE g BETWEEN 1 AND 200;

    -- g 201..220: ngừng kinh doanh (xoá mềm)
    INSERT INTO PRODUCTS ("product_key", "product_name", "brand", "color", "unit_cost_usd", "unit_price_usd",
                          "subcategory_key", "subcategory", "category_key", "category", "updated_at", "is_deleted")
    SELECT "product_key", "product_name", "brand", "color", "unit_cost_usd", "unit_price_usd",
           "subcategory_key", "subcategory", "category_key", "category", TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND'), 1
    FROM TMP_SINH_CUR_PROD WHERE g BETWEEN 201 AND 220;

    -- -----------------------------------------------------------------
    -- B3. STORES (PK = store_key -> thay đổi phải UPDATE tại chỗ, như hệ OLTP thật)
    -- -----------------------------------------------------------------
    -- 20 cửa hàng mới + 2 cửa hàng lỗi DQ-02 (diện tích 0 / NULL)
    INSERT INTO STORES ("store_key", "country", "state", "square_meters", "open_date", "updated_at", "is_deleted")
    SELECT ns.k, a."country", a."state", ns.sqm, ns.open_date, ns.upd, 0
    FROM TMP_SINH_NEW_STORE ns JOIN TMP_SINH_CUR_STORE a ON a.rn = ns.ra;

    -- g 1..15: nới diện tích -> đổi hạng (SMALL -> MEDIUM, MEDIUM -> LARGE)
    UPDATE STORES s
    SET "square_meters" = CASE WHEN "square_meters" < 500 THEN "square_meters" + 700 ELSE "square_meters" + 1000 END,
        "updated_at" = TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND')
    WHERE "store_key" IN (SELECT "store_key" FROM TMP_SINH_CUR_STORE WHERE g BETWEEN 1 AND 15);

    -- g 16..18: đóng cửa (xoá mềm)
    UPDATE STORES
    SET "is_deleted" = 1, "updated_at" = TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND')
    WHERE "store_key" IN (SELECT "store_key" FROM TMP_SINH_CUR_STORE WHERE g BETWEEN 16 AND 18);

    -- -----------------------------------------------------------------
    -- B4. SALES MỚI: thêm đúng v_add dòng để CSV + Oracle = 1.000.000
    -- -----------------------------------------------------------------
    SELECT 1000000 - c_csv_sales - COUNT(*) INTO v_add FROM SALES;

    -- Dòng lỗi (~0,1%, dq_u < 0.001), chia theo dq_t:
    --   < 0.250 : customer_key NULL                   (DQ-01)
    --   < 0.500 : quantity = 0 hoặc -1                (DQ-02)
    --   < 0.750 : customer_key không tồn tại (88xxxxx) (DQ-05)
    --   < 0.875 : product_key không tồn tại (88xxxx)  (DQ-05)
    --   còn lại : store_key không tồn tại (88xx)      (DQ-05)
    -- Đơn online (store 0) có delivery_date = order_date + 1..10 ngày; nếu ngày đó sau 08/12 thì
    -- để trống (đơn đang giao -> Silver ghi PENDING). Đơn tại cửa hàng không có delivery_date.
    INSERT INTO SALES ("order_number", "line_item", "order_date", "delivery_date", "customer_key", "store_key",
                       "product_key", "quantity", "updated_at", "is_deleted")
    SELECT order_number, line_item, order_date, delivery_date, customer_key, store_key,
           product_key, quantity, updated_at, 0
    FROM (
        SELECT TO_CHAR(7000000 + o.n) AS order_number,
               l.li AS line_item,
               o.order_date,
               CASE WHEN o.is_online = 1 AND o.order_date + o.ship_days <= DATE '2026-12-08'
                    THEN o.order_date + o.ship_days END AS delivery_date,
               CASE WHEN l.dq_u < 0.001 AND l.dq_t < 0.25 THEN NULL
                    WHEN l.dq_u < 0.001 AND l.dq_t >= 0.5 AND l.dq_t < 0.75 THEN 8800000 + o.n
                    ELSE pc.k END AS customer_key,
               CASE WHEN l.dq_u < 0.001 AND l.dq_t >= 0.875 THEN 8800 + l.li
                    WHEN o.is_online = 1 THEN 0
                    ELSE ps.k END AS store_key,
               CASE WHEN l.dq_u < 0.001 AND l.dq_t >= 0.75 AND l.dq_t < 0.875 THEN 880000 + l.li
                    ELSE pp.k END AS product_key,
               CASE WHEN l.dq_u < 0.001 AND l.dq_t >= 0.25 AND l.dq_t < 0.5
                    THEN CASE WHEN l.dq_t < 0.375 THEN 0 ELSE -1 END
                    ELSE l.qty END AS quantity,
               o.upd AS updated_at
        FROM TMP_SINH_LINE l
        JOIN TMP_SINH_ORD o ON o.n = l.n
        JOIN TMP_SINH_POOL_CUST pc ON pc.rn = o.c_rn
        JOIN TMP_SINH_POOL_STORE ps ON ps.rn = o.s_rn
        JOIN TMP_SINH_POOL_PROD pp ON pp.rn = l.p_rn
        ORDER BY o.n, l.li
    )
    WHERE ROWNUM <= v_add;

    -- -----------------------------------------------------------------
    -- B5. SALES CŨ BỊ SỬA (SCD1)
    -- -----------------------------------------------------------------
    -- g 1..500: khách đổi số lượng (+1)
    UPDATE SALES
    SET "quantity" = "quantity" + 1, "updated_at" = TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND')
    WHERE ("order_number", "line_item") IN (SELECT "order_number", "line_item" FROM TMP_SINH_SALES_UPD WHERE g <= 500);

    -- g 501..600: huỷ dòng hàng (xoá mềm)
    UPDATE SALES
    SET "is_deleted" = 1, "updated_at" = TIMESTAMP '2026-12-05 00:00:00' + NUMTODSINTERVAL(TRUNC(DBMS_RANDOM.VALUE * 345600), 'SECOND')
    WHERE ("order_number", "line_item") IN (SELECT "order_number", "line_item" FROM TMP_SINH_SALES_UPD WHERE g BETWEEN 501 AND 600);

    COMMIT;
    DBMS_OUTPUT.PUT_LINE('Đã ghi xong. Sales Oracle thêm ' || v_add || ' dòng.');
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        RAISE;
END;
/

-- =====================================================================
-- PHẦN C. DỌN DẸP + BÁO CÁO
-- =====================================================================
BEGIN
    FOR t IN (SELECT column_value AS name FROM TABLE(sys.odcivarchar2list('CUSTOMERS', 'PRODUCTS', 'STORES', 'SALES'))) LOOP
        DBMS_STATS.GATHER_TABLE_STATS('LAKEHOUSE', t.name);
    END LOOP;
    FOR t IN (SELECT table_name FROM all_tables WHERE owner = 'LAKEHOUSE' AND table_name LIKE 'TMP\_SINH\_%' ESCAPE '\') LOOP
        EXECUTE IMMEDIATE 'DROP TABLE LAKEHOUSE.' || t.table_name || ' PURGE';
    END LOOP;
END;
/

SET FEEDBACK ON
PROMPT ===== Số dòng sau khi bơm (dòng có updated_at >= 05/12 = dòng thêm / sửa) =====
SELECT 'CUSTOMERS' AS bang, COUNT(*) AS tong, SUM(CASE WHEN "updated_at" >= TIMESTAMP '2026-12-05 00:00:00' THEN 1 ELSE 0 END) AS moi_hoac_sua FROM CUSTOMERS
UNION ALL SELECT 'PRODUCTS', COUNT(*), SUM(CASE WHEN "updated_at" >= TIMESTAMP '2026-12-05 00:00:00' THEN 1 ELSE 0 END) FROM PRODUCTS
UNION ALL SELECT 'STORES',   COUNT(*), SUM(CASE WHEN "updated_at" >= TIMESTAMP '2026-12-05 00:00:00' THEN 1 ELSE 0 END) FROM STORES
UNION ALL SELECT 'SALES',    COUNT(*), SUM(CASE WHEN "updated_at" >= TIMESTAMP '2026-12-05 00:00:00' THEN 1 ELSE 0 END) FROM SALES;

EXIT
