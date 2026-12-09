-- Chay MOI LAN oracle-db khoi dong (image gvenzl/oracle-xe chay /container-entrypoint-startdb.d sau khi mo DB),
-- voi quyen SYSDBA o CDB root. Idempotent: dat lai cung gia tri thi khong doi gi.
-- Muc dich: bo loi noi bo Oracle XE in vao alert_XE.log moi lan khoi dong trong container
-- (giai thich: docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md, nhom Oracle).
-- Rollback: xoa file nay, roi chay 2 lenh duoi day mot lan va khoi dong lai oracle-db:
--   ALTER SYSTEM RESET "_disable_image_check" SCOPE = SPFILE;
--   ALTER SYSTEM SET dispatchers = '(PROTOCOL=TCP) (SERVICE=XEXDB)' SCOPE = SPFILE;

-- 1. Kiem tra "image" cua tien trinh moi so voi tien trinh da khoi dong instance hong trong container
--    -> ORA-00600 [OSDEP_INTERNAL] [skgpiidcompa] va "Oracle dynamic library mismatch detected".
--    Chinh Oracle in kem huong dan: issue alter system set "_disable_image_check" = true.
--    Tham so tinh: co hieu luc tu lan khoi dong SAU (lan dau cua volume moi van in loi).
ALTER SYSTEM SET "_disable_image_check" = TRUE SCOPE = SPFILE;

-- 2. Dispatcher XDB (shared server cho EM Express/HTTP) duoc bat san nhung SHARED_SERVERS = 0
--    -> "Warning: Shared server clients will not be able to connect". Du an chi dung ket noi dedicated
--    (Spark JDBC, Trino, sqlplus) va khong publish cong EM Express -> tat dispatcher.
ALTER SYSTEM SET dispatchers = '' SCOPE = BOTH;
