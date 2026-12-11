"""
=====================================================================
KIỂM THỬ PIPELINE + GIÁM SÁT VẬN HÀNH (chạy thật, có ảnh thực nghiệm từng ca)
=====================================================================
Chạy trên stack Docker Compose đang chạy, từ thư mục gốc repo:

    python -X utf8 infrastructure/scripts/kiem_thu_pipeline.py --giai-doan <tên>

Các giai đoạn, chạy LẦN LƯỢT (mỗi giai đoạn chạy lại riêng được):
    chuan-bi   tạm chuyển email Airflow về Mailpit, PL-01, VHP-00 (sửa Gold lệch schema có sẵn)
    moc        ghi số dòng + snapshot mọi bảng (để đối chiếu và để lùi lại khi dọn)
    bo1        Bộ 1 dữ liệu sạch: PL-02..PL-07
    chay-lai   PL-08 chạy lại khi không có dữ liệu mới
    backfill   PL-11 xử lý lại ngày 10/12 (from_date/to_date)
    bo2        Bộ 2 lỗi DQ: PL-09, PL-13, GS-06 (cảnh báo Superset), GS-07
    bo3        Bộ 3 file thiếu cột: PL-10, GS-04, GS-05, VHP-01
    khac-phuc  VHP-02 sửa file rồi chạy lại
    smoke      GS-01..GS-03 thư cảnh báo của alert_smoke_test
    giam-sat   PL-12, GS-08, GS-09, GS-10
    don-dep    VHP-03, VHP-04: lùi lakehouse về mốc, dọn Oracle + CSV + cảnh báo, trả .env

Kết quả: bao-cao/kiem-thu-pipeline/ket-qua.json, nhat-ky.log, anh/*.png
Dữ liệu thử: infrastructure/testdata/bo-thu-1210 (sinh bằng sinh_du_lieu.py trước).
Mật khẩu chỉ đọc từ .env / file credential của Trino; mọi giá trị bí mật bị thay bằng *** khi ghi file.
=====================================================================
"""
import argparse
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import time
import traceback
import urllib.request
from pathlib import Path
from urllib.parse import quote

GOC = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from chup_anh import AIRFLOW, MAILPIT, MINIO, SPARK, SUPERSET, MayChup  # noqa: E402

THU_MUC = GOC / "bao-cao" / "kiem-thu-pipeline"
THU_MUC_ANH = THU_MUC / "anh"
FILE_KQ = THU_MUC / "ket-qua.json"
FILE_TT = THU_MUC / "trang-thai.json"      # mốc số liệu, run_id từng bộ (không có bí mật)
FILE_LOG = THU_MUC / "nhat-ky.log"
DU_LIEU_THU = GOC / "infrastructure" / "testdata" / "bo-thu-1210"
KQ_THU = DU_LIEU_THU / "ket-qua"
# Bản sao .env để khôi phục: để NGOÀI repo cho khỏi lỡ commit mật khẩu
SAO_LUU_ENV = Path(os.environ["LOCALAPPDATA"]) / "ProjectDE" / "kiem-thu-pipeline" / "env.truoc-kiem-thu"

NHOM_PL = "Pipeline dữ liệu"
NHOM_GS = "Giám sát & cảnh báo"
NHOM_VH = "Vận hành & xử lý sự cố"

BANG_DU_LIEU = ["bronze.customers", "bronze.products", "bronze.stores", "bronze.sales",
                "silver.customers", "silver.products", "silver.stores", "silver.sales",
                "gold.dim_customers", "gold.dim_products", "gold.dim_stores", "gold.dim_date",
                "gold.fact_sales", "gold.agg_customer_segment", "quarantine.silver_rejects"]
BANG_AUDIT = ["audit.etl_run_log", "audit.dq_check_results"]
BANG_ORACLE = ["customers", "products", "stores", "sales"]


# =====================================================================
# 1. Tiện ích chung
# =====================================================================
def doc_env():
    gia_tri = {}
    for dong in open(GOC / ".env", encoding="utf-8"):
        dong = dong.strip()
        if dong and not dong.startswith("#") and "=" in dong:
            k, v = dong.split("=", 1)
            gia_tri[k.strip()] = v.strip().strip('"').strip("'")
    return gia_tri


ENV = doc_env() if (GOC / ".env").exists() else {}


def mat_khau_hocvien():
    """Mật khẩu tài khoản hocvien của Trino nằm trong file credential (DPAPI) -> đọc bằng PowerShell."""
    lenh = ("(Import-Clixml 'infrastructure/trino/.auth/hocvien.credential.xml')"
            ".GetNetworkCredential().Password")
    kq = subprocess.run(["powershell", "-NoProfile", "-Command", lenh], cwd=GOC, capture_output=True, text=True)
    return kq.stdout.strip()


MK_HOCVIEN = mat_khau_hocvien()
# Giá trị cần che: biến có tên chứa PASSWORD/SECRET/KEY/TOKEN (dài từ 8 ký tự) + mật khẩu hocvien
BI_MAT = sorted({v for k, v in ENV.items() if re.search("PASSWORD|SECRET|KEY|TOKEN", k) and len(v) >= 8}
                | ({MK_HOCVIEN} if len(MK_HOCVIEN) >= 8 else set()), key=len, reverse=True)


def che(chu):
    chu = str(chu)
    for bi_mat in BI_MAT:
        chu = chu.replace(bi_mat, "***")
    return chu


def bay_gio():
    return dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def ghi_log(chu):
    THU_MUC.mkdir(parents=True, exist_ok=True)
    dong = f"[{bay_gio()}] {che(chu)}"
    print(dong, flush=True)
    with open(FILE_LOG, "a", encoding="utf-8") as f:
        f.write(dong + "\n")


def chay(lenh, dau_vao=None, timeout=3600):
    """Chạy lệnh, trả (mã thoát, đầu ra gộp stdout + stderr). Mật khẩu hocvien đi qua biến môi trường."""
    moi_truong = dict(os.environ, TRINO_PASSWORD=MK_HOCVIEN, MSYS_NO_PATHCONV="1")
    kq = subprocess.run(lenh, input=dau_vao, capture_output=True, text=True, encoding="utf-8",
                        errors="replace", timeout=timeout, cwd=GOC, env=moi_truong)
    return kq.returncode, (kq.stdout or "") + (kq.stderr or "")


def doc_json(file, mac_dinh):
    return json.loads(file.read_text(encoding="utf-8")) if file.exists() else mac_dinh


def ghi_json(file, du_lieu):
    file.write_text(json.dumps(du_lieu, ensure_ascii=False, indent=2), encoding="utf-8")


def trang_thai():
    return doc_json(FILE_TT, {})


def luu_trang_thai(khoa, gia_tri):
    tt = trang_thai()
    tt[khoa] = gia_tri
    ghi_json(FILE_TT, tt)


# =====================================================================
# 2. Trino, Spark, Airflow, Oracle, Mailpit
# =====================================================================
def trino(sql):
    """Chạy SQL trên Trino bằng tài khoản hocvien (HTTPS). Trả (tên cột, các dòng)."""
    ma, ra = chay(["docker", "exec", "-e", "TRINO_PASSWORD", "trino", "trino", "--server", "https://localhost:8443",
                   "--truststore-path", "/run/trino-auth/tls/ca.crt", "--user", "hocvien", "--password",
                   "--output-format", "TSV_HEADER", "--execute", sql], timeout=600)
    dong = [d for d in ra.replace("\r", "").split("\n") if d and "jline" not in d.lower() and "terminal" not in d.lower()]
    if ma != 0:
        raise RuntimeError(f"Trino loi (ma {ma}): {che(ra)[-800:]}")
    cot = dong[0].split("\t") if dong else []
    return cot, [d.split("\t") for d in dong[1:]]


def bang_chu(cot, dong):
    """In kết quả SQL thành bảng chữ thẳng cột (làm bằng chứng)."""
    tat_ca = [cot] + dong
    rong = [max(len(str(h[i])) for h in tat_ca) for i in range(len(cot))]
    ra = [" | ".join(str(h[i]).ljust(rong[i]) for i in range(len(cot))) for h in tat_ca]
    ra.insert(1, "-+-".join("-" * r for r in rong))
    return "\n".join(ra)


def trino_bang(sql):
    cot, dong = trino(sql)
    return cot, dong, bang_chu(cot, dong)


def spark_sql(cac_cau):
    """Lệnh GHI trên lakehouse (Trino chỉ đọc): chạy qua infrastructure/scripts/chay_spark_sql.py."""
    tam = THU_MUC / "_tam_spark.sql"
    tam.write_text("\n---\n".join(cac_cau), encoding="utf-8")
    try:
        chay(["docker", "cp", str(GOC / "infrastructure" / "scripts" / "chay_spark_sql.py"),
              "airflow-scheduler:/tmp/chay_spark_sql.py"])
        chay(["docker", "cp", str(tam), "airflow-scheduler:/tmp/kiem_thu_pipeline.sql"])
        ma, ra = chay(["docker", "exec", "airflow-scheduler", "spark-submit", "--master", "local[2]",
                       "/tmp/chay_spark_sql.py", "/tmp/kiem_thu_pipeline.sql"], timeout=1800)
    finally:
        tam.unlink(missing_ok=True)
    ra = "\n".join(d for d in ra.split("\n") if not re.search(r"WARN|INFO|NativeCodeLoader|log4j|^\s*$", d))
    return ma, ra


def airflow(*tham_so, timeout=600):
    return chay(["docker", "exec", "airflow-scheduler", "airflow", *tham_so], timeout=timeout)


def json_trong(chu):
    """Lấy phần JSON (mảng) trong đầu ra Airflow CLI (bỏ các dòng cảnh báo phía trước)."""
    vi_tri = chu.find("[")
    return json.loads(chu[vi_tri:chu.rfind("]") + 1]) if vi_tri >= 0 else []


def trang_thai_task(dag, run_id):
    _, ra = airflow("tasks", "states-for-dag-run", dag, run_id, "-o", "json")
    return {t["task_id"]: t["state"] for t in json_trong(ra)}


def kich_hoat(dag, conf=None):
    """Trigger DAG với logical_date = bây giờ (UTC, bỏ phần lẻ giây). Trả (run_id, logical_date)."""
    ngay = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()
    tham_so = ["dags", "trigger", dag, "-e", ngay]
    if conf:
        tham_so += ["-c", json.dumps(conf)]
    ma, ra = airflow(*tham_so)
    if ma != 0:
        raise RuntimeError("Trigger loi: " + che(ra)[-500:])
    ghi_log(f"trigger {dag} logical_date={ngay} conf={conf}")
    return f"manual__{ngay}", ngay


def lay_mau_tai_nguyen():
    """1 mẫu docker stats (RAM, CPU từng container) -> trang-thai.json, dùng cho GS-09."""
    ma, ra = chay(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}"], timeout=120)
    if ma != 0:
        return
    mau = {"luc": bay_gio(), "container": {}}
    for dong in ra.strip().split("\n"):
        phan = dong.split("|")
        if len(phan) == 3:
            mau["container"][phan[0]] = {"ram": phan[1].split("/")[0].strip(), "cpu": phan[2].strip()}
    tt = trang_thai()
    tt.setdefault("tai_nguyen", []).append(mau)
    ghi_json(FILE_TT, tt)


def cho_dag(dag, ngay, gioi_han_phut=120):
    """Chờ lượt chạy kết thúc (success / failed); mỗi phút lấy 1 mẫu tài nguyên."""
    bat_dau = time.time()
    while time.time() - bat_dau < gioi_han_phut * 60:
        _, ra = airflow("dags", "state", dag, ngay)
        trang = [d.strip() for d in ra.strip().split("\n") if d.strip()][-1].split(",")[0].strip()
        if trang in ("success", "failed"):
            ghi_log(f"{dag} {ngay}: {trang} sau {int(time.time() - bat_dau)} s")
            return trang, int(time.time() - bat_dau)
        lay_mau_tai_nguyen()
        time.sleep(45)
    return "timeout", int(time.time() - bat_dau)


def oracle(file_sql):
    return chay(["docker", "exec", "-i", "oracle-db", "sqlplus", "-s", "/ as sysdba"],
                dau_vao=Path(file_sql).read_text(encoding="utf-8"), timeout=600)


def mailpit_thu(tu_luc, chua=""):
    """Thư trong Mailpit nhận từ lúc tu_luc (UTC ISO) có tiêu đề chứa chuỗi `chua`."""
    with urllib.request.urlopen(MAILPIT + "/api/v1/messages?limit=200", timeout=30) as r:
        ds = json.loads(r.read())["messages"]
    return [m for m in ds if m["Created"] >= tu_luc and chua in m["Subject"]]


def mailpit_noi_dung(id_thu):
    with urllib.request.urlopen(f"{MAILPIT}/api/v1/message/{id_thu}", timeout=30) as r:
        return json.loads(r.read())


def utc_bay_gio():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


# =====================================================================
# 3. Số liệu: đếm dòng + snapshot hiện tại các bảng
# =====================================================================
def do_so_lieu(kem_snapshot=False):
    sql = " UNION ALL ".join(f"SELECT '{b}', count(*) FROM iceberg.{b}" for b in BANG_DU_LIEU + BANG_AUDIT)
    sql += " UNION ALL " + " UNION ALL ".join(
        f"SELECT 'silver.{b}.is_current', count(*) FROM iceberg.silver.{b} WHERE is_current"
        for b in ("customers", "products", "stores"))
    sql += " UNION ALL SELECT 'silver.sales.qty.' || _source_system, sum(quantity) FROM iceberg.silver.sales GROUP BY _source_system"
    sql += " UNION ALL SELECT 'gold.fact_sales.qty.' || _source_system, sum(quantity) FROM iceberg.gold.fact_sales GROUP BY _source_system"
    sql += " UNION ALL SELECT 'silver.sales.ngay_tuong_lai', count(*) FROM iceberg.silver.sales WHERE order_date > current_date"
    sql += " UNION ALL " + " UNION ALL ".join(
        f"SELECT 'oracle.{b}', count(*) FROM oracle.lakehouse.{b}" for b in BANG_ORACLE)
    _, dong = trino(sql)
    so = {d[0]: int(float(d[1] or 0)) for d in dong}
    if kem_snapshot:
        # Snapshot hiện hành = dòng mới nhất còn là tổ tiên hiện hành (lùi snapshot không thêm dòng $history mới)
        sql = " UNION ALL ".join(
            f"SELECT '{b}', (SELECT CAST(snapshot_id AS varchar) FROM iceberg.{b.split('.')[0]}.\"{b.split('.')[1]}$history\" "
            f"WHERE is_current_ancestor ORDER BY made_current_at DESC LIMIT 1)" for b in BANG_DU_LIEU)
        _, dong = trino(sql)
        so["snapshot"] = {d[0]: d[1] for d in dong}
    return so


def chenh(truoc, sau, khoa):
    return sau.get(khoa, 0) - truoc.get(khoa, 0)


# =====================================================================
# 4. Ghi kết quả từng ca
# =====================================================================
class Ca:
    """Một test case: điền thuc_te / bang_chung / anh trong hàm kiểm, rồi gọi xong(dat)."""

    def __init__(self, ma, nhom, ten, muc_dich, mong_doi, lenh=""):
        self.du_lieu = {"ma": ma, "nhom": nhom, "ten": ten, "muc_dich": muc_dich, "mong_doi": mong_doi,
                        "lenh": lenh, "thuc_te": "", "bang_chung": "", "anh": [], "luc": bay_gio()}
        self._bat_dau = time.time()
        self.bang_chung = []
        ghi_log(f"=== {ma} {ten}")

    def them(self, tieu_de, noi_dung):
        self.bang_chung.append(f"# {tieu_de}\n{noi_dung}")

    def anh(self, ten_file, chu_thich):
        if ten_file:
            self.du_lieu["anh"].append({"file": ten_file, "chu_thich": chu_thich})

    def xong(self, dat, thuc_te, loi_do=False):
        d = self.du_lieu
        d["ket_qua"] = "LOI DO" if loi_do else ("DAT" if dat else "KHONG DAT")
        d["thuc_te"] = che(thuc_te)
        d["bang_chung"] = che("\n\n".join(self.bang_chung))
        d["lenh"] = che(d["lenh"])
        d["thoi_gian_giay"] = int(time.time() - self._bat_dau)
        kq = doc_json(FILE_KQ, {"thong_tin": {}, "cac_ca": []})
        kq["cac_ca"] = [c for c in kq["cac_ca"] if c["ma"] != d["ma"]] + [d]
        kq["cac_ca"].sort(key=lambda c: ({"PL": 0, "GS": 1, "VHP": 2}[c["ma"].split("-")[0]], c["ma"]))
        ghi_json(FILE_KQ, kq)
        ghi_log(f"--> {d['ma']}: {d['ket_qua']} - {d['thuc_te']}")


def chay_ca(ca, ham_kiem):
    """Chạy hàm kiểm; lỗi bất ngờ (lệnh không chạy được) -> LỖI ĐO, không bao giờ coi là đạt."""
    try:
        dat, thuc_te = ham_kiem(ca)
        ca.xong(dat, thuc_te)
    except Exception as loi:  # noqa: BLE001
        ca.them("Lỗi khi đo", traceback.format_exc()[-1500:])
        ca.xong(False, f"Không đo được: {loi}", loi_do=True)


_MAY = None


def may_chup():
    global _MAY
    if _MAY is None:
        _MAY = MayChup(ENV, THU_MUC_ANH)
    return _MAY


def id_db_trino():
    return int(trang_thai().get("id_db_trino", 1))


def anh_sqllab(ca, sql, ten_file, chu_thich):
    """Ảnh SQL Lab; nếu giao diện lỗi thì chụp kết quả cùng câu SQL chạy qua Trino CLI (ca vẫn đo được)."""
    try:
        ca.anh(may_chup().chup_sqllab(id_db_trino(), sql, ten_file), chu_thich)
    except Exception as loi:  # noqa: BLE001
        ghi_log(f"SQL Lab loi ({loi}), chup ket qua Trino CLI thay the")
        _, _, bang = trino_bang(sql)
        ca.anh(may_chup().chup_lenh(chu_thich + " (Trino CLI)", "trino --execute \"" + " ".join(sql.split())[:300] + "\"",
                                    bang, ten_file), chu_thich + " – kết quả qua Trino CLI")


def anh_lenh(ca, tieu_de, lenh, dau_ra, ten_file):
    ca.anh(may_chup().chup_lenh(tieu_de, che(lenh), che(dau_ra), ten_file), tieu_de)


def url_grid(dag, run_id, tab=None, task=None):
    url = f"{AIRFLOW}/dags/{dag}/grid?dag_run_id={quote(run_id)}"
    if task:
        url += f"&task_id={quote(task)}"
    if tab:
        url += f"&tab={tab}"
    return url


def anh_grid(ca, dag, run_id, ten_file, chu_thich, tab="graph"):
    ca.anh(may_chup().chup_trang(url_grid(dag, run_id, tab), ten_file, cho_chu=dag, cho_giay=4), chu_thich)


# =====================================================================
# 5. Chạy 1 bộ dữ liệu qua full_pipeline_DAG
# =====================================================================
def va_oracle_bo1(noi_dung):
    """Bản vá TẠM (không sửa file gốc của bộ dữ liệu): oracle.sql bộ 1 giả định khoá CUSTOMERS / PRODUCTS là
    (key + updated_at) nên thêm dòng phiên bản mới; nguồn thật có khoá chính chỉ là customer_key / product_key
    -> ORA-00001. Nguồn thật đổi dữ liệu bằng UPDATE tại chỗ (như STORES), nên đổi 3 câu C2, C3, C4 thành MERGE
    cùng giá trị và cùng updated_at. Số dòng tự kiểm ở phần D (225 / 30 dòng ngày 10/12) vẫn đúng.
    Giá gốc + updated_at gốc của 10 sản phẩm lưu vào BT1210_KT_SP_GOC (99-don-dep.sql tự xoá bảng BT1210_*)."""
    dau_c2 = noi_dung.index("-- C2.")
    dau_c3 = noi_dung.index("-- C3.")
    dau_c4 = noi_dung.index("-- C4.")
    dau_c5 = noi_dung.index("-- C5.")
    c2 = noi_dung[dau_c2:dau_c3]
    c2 = re.sub(r'INSERT INTO CUSTOMERS \([^)]*\)\nSELECT ma, gioi_tinh, ten, city, state_code, state, zip_code, country, continent, ngay_sinh, cap_nhat, 0',
                "MERGE INTO CUSTOMERS c USING (\nSELECT ma, city, state_code, state, zip_code, country, continent, cap_nhat", c2)
    c2 = c2.replace("WHERE chon = 1;",
                    'WHERE chon = 1) s ON (c."customer_key" = s.ma)\nWHEN MATCHED THEN UPDATE SET c."city" = s.city, '
                    'c."state_code" = s.state_code, c."state" = s.state, c."zip_code" = s.zip_code, c."country" = s.country, '
                    'c."continent" = s.continent, c."updated_at" = s.cap_nhat, c."is_deleted" = 0;')
    c3 = ("-- C3 (bản vá kiểm thử). 5 khách bị xoá mềm: UPDATE tại chỗ is_deleted = 1\n"
          "MERGE INTO CUSTOMERS c USING (SELECT k.\"customer_key\" AS ma, TIMESTAMP '2026-12-10 04:00:00' + "
          "NUMTODSINTERVAL(k.rn, 'MINUTE') AS cap_nhat FROM BT1210_KHACH_CHON k WHERE k.rn > 20) s\n"
          "ON (c.\"customer_key\" = s.ma) WHEN MATCHED THEN UPDATE SET c.\"updated_at\" = s.cap_nhat, c.\"is_deleted\" = 1;\n\n")
    c4 = ("-- C4 (bản vá kiểm thử). 10 sản phẩm tăng giá bán 10%: UPDATE tại chỗ\n"
          "MERGE INTO PRODUCTS p USING (SELECT g.\"product_key\" AS ma, ROUND(g.\"unit_price_usd\" * 1.1, 2) AS gia, "
          "TIMESTAMP '2026-12-10 03:30:00' + NUMTODSINTERVAL(g.rn, 'MINUTE') AS cap_nhat FROM BT1210_SP_CHON g) s\n"
          "ON (p.\"product_key\" = s.ma) WHEN MATCHED THEN UPDATE SET p.\"unit_price_usd\" = s.gia, p.\"updated_at\" = s.cap_nhat;\n\n")
    if "MERGE INTO CUSTOMERS c USING" not in c2 or "WHEN MATCHED" not in c2:
        raise RuntimeError("Khong va duoc cau C2 cua oracle.sql bo 1 (file da doi?)")
    noi_dung = noi_dung[:dau_c2] + c2 + c3 + c4 + noi_dung[dau_c5:]
    # Lưu bản gốc sản phẩm ở cuối phần B (trước khi ghi; CREATE TABLE tự COMMIT nên phải đặt trước phần C)
    sao_luu = ('-- Bản vá kiểm thử: lưu giá + updated_at gốc của sản phẩm sẽ bị đổi, để khôi phục trước 99-don-dep.sql\n'
               'CREATE TABLE BT1210_KT_SP_GOC AS SELECT "product_key", "unit_price_usd", "updated_at" FROM PRODUCTS\n'
               'WHERE "product_key" IN (SELECT "product_key" FROM BT1210_SP_CHON);\n\n')
    vi_tri = noi_dung.index("-- PHẦN C.")
    vi_tri = noi_dung.rindex("-- ====", 0, vi_tri)
    return noi_dung[:vi_tri] + sao_luu + noi_dung[vi_tri:]


def va_oracle_bo2(noi_dung):
    """Bản vá TẠM bộ 2: nguồn Oracle thật có ràng buộc mà bộ dữ liệu không tính tới, nên 2 ca không ghi được:
      - 100 dòng SALES customer_key NULL (ca DQ-01): cột NOT NULL -> ORA-01400
      - 150 dòng SALES product_key 829999 (ca DQ-05): khoá ngoại SALES -> PRODUCTS -> ORA-02291
    Nguồn thật không thể sinh 2 ca này, bỏ 250 dòng, tự kiểm SALES 2000 -> 1750.
    Kỳ vọng mới: Bronze Oracle sales 1.750; quarantine sales Oracle 250 (DQ-02 150, DQ-05 100 cửa hàng 8.208)."""
    dong = noi_dung.split("\n")
    khoa_null = [d for d in dong if re.search(r"INTO SALES .*VALUES \([^,]+, \d+, [^,]+, [^,]+, NULL,", d)]
    sp_khong_co = [d for d in dong if re.search(r"INTO SALES .*VALUES \([^,]+, \d+, [^,]+, [^,]+, [^,]+, [^,]+, 829999,", d)]
    if len(khoa_null) != 100 or len(sp_khong_co) != 150:
        raise RuntimeError(f"Bo 2: tim thay {len(khoa_null)} dong customer_key NULL (ky vong 100), "
                           f"{len(sp_khong_co)} dong product_key 829999 (ky vong 150): file da doi?")
    bo = set(khoa_null) | set(sp_khong_co)
    giu = [d for d in dong if d not in bo]
    return "\n".join(giu).replace("kiem_tra('SALES', 2000);", "kiem_tra('SALES', 1750);")


# Trả 25 khách + 10 sản phẩm bị UPDATE tại chỗ về bản gốc. Phải chạy TRƯỚC 99-don-dep.sql
# (99 xoá mọi dòng updated_at >= 10/12; không trả trước thì xoá mất dòng thật).
KHOI_PHUC_ORACLE_BO1 = """WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET SERVEROUTPUT ON
SET FEEDBACK OFF
ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;
DECLARE
    v_n NUMBER;
BEGIN
    SELECT COUNT(*) INTO v_n FROM all_tables WHERE owner = 'LAKEHOUSE' AND table_name = 'BT1210_KHACH_CHON';
    IF v_n > 0 THEN
        EXECUTE IMMEDIATE 'UPDATE CUSTOMERS c SET ("city", "state_code", "state", "zip_code", "country", "continent", "updated_at", "is_deleted") =
            (SELECT k."city", k."state_code", k."state", k."zip_code", k."country", k."continent", k.updated_at_goc, 0
             FROM BT1210_KHACH_CHON k WHERE k."customer_key" = c."customer_key")
            WHERE c."customer_key" IN (SELECT "customer_key" FROM BT1210_KHACH_CHON)';
        DBMS_OUTPUT.PUT_LINE('CUSTOMERS tra ve ban goc: ' || SQL%ROWCOUNT || ' dong');
    END IF;
    SELECT COUNT(*) INTO v_n FROM all_tables WHERE owner = 'LAKEHOUSE' AND table_name = 'BT1210_KT_SP_GOC';
    IF v_n > 0 THEN
        EXECUTE IMMEDIATE 'UPDATE PRODUCTS p SET ("unit_price_usd", "updated_at") =
            (SELECT g."unit_price_usd", g."updated_at" FROM BT1210_KT_SP_GOC g WHERE g."product_key" = p."product_key")
            WHERE p."product_key" IN (SELECT "product_key" FROM BT1210_KT_SP_GOC)';
        DBMS_OUTPUT.PUT_LINE('PRODUCTS tra ve ban goc: ' || SQL%ROWCOUNT || ' dong');
    END IF;
    COMMIT;
END;
/
EXIT
"""


def nap_bo(ten_bo, ngay_file, bang_csv, co_oracle):
    """Ghi Oracle (nếu có) + chép CSV ngay trước khi trigger. Trả đầu ra sqlplus."""
    ra_oracle = ""
    if co_oracle:
        # Ghi bản vá tạm (file gốc của bộ dữ liệu giữ nguyên), xem va_oracle_bo1 / va_oracle_bo2
        ham_va = {"bo1-day-du": va_oracle_bo1, "bo2-quy-tac-dq": va_oracle_bo2}[ten_bo]
        file_sql = THU_MUC / f"_tam_oracle_{ten_bo}.sql"
        file_sql.write_text(ham_va((KQ_THU / ten_bo / "oracle.sql").read_text(encoding="utf-8")), encoding="utf-8")
        try:
            ma, ra_oracle = oracle(file_sql)
        finally:
            file_sql.unlink(missing_ok=True)
        ghi_log(f"oracle.sql {ten_bo}: ma {ma}\n{ra_oracle[-1500:]}")
        if ma != 0 or "da ghi xong" not in ra_oracle:
            raise RuntimeError(f"Ghi Oracle {ten_bo} khong dat:\n{ra_oracle[-800:]}")
    for bang in bang_csv:
        shutil.copy(KQ_THU / ten_bo / "csv" / bang / f"{ngay_file}.csv", GOC / "data" / bang / f"{ngay_file}.csv")
    return ra_oracle


def chay_full(ten, conf=None):
    """Trigger full_pipeline_DAG, chờ xong, ghi run_id + trạng thái từng DAG con vào trang-thai.json."""
    # Lượt đã trigger mà script bị dừng giữa chừng -> chờ tiếp đúng lượt đó, không trigger lượt mới
    dang = trang_thai().get("dang_chay", {}).get(ten)
    if dang:
        truoc, tu_luc, run_id, ngay = dang["truoc"], dang["tu_luc"], dang["run_id"], dang["ngay"]
        ghi_log(f"Tiep tuc cho luot da trigger: {run_id}")
    else:
        truoc = do_so_lieu()
        tu_luc = utc_bay_gio()
        run_id, ngay = kich_hoat("full_pipeline_DAG", conf)
        tt = trang_thai()
        tt.setdefault("dang_chay", {})[ten] = {"truoc": truoc, "tu_luc": tu_luc, "run_id": run_id, "ngay": ngay}
        ghi_json(FILE_TT, tt)
    ket_thuc, giay = cho_dag("full_pipeline_DAG", ngay)
    con = {}
    for dag in ("full_pipeline_DAG", "bronze", "silver", "gold"):
        _, ra = airflow("dags", "state", dag, ngay)
        # DAG con in thêm conf sau dấu phẩy: "success, {...}" -> chỉ lấy trạng thái
        con[dag] = {"trang_thai": [d.strip() for d in ra.strip().split("\n") if d.strip()][-1].split(",")[0].strip(),
                    "task": trang_thai_task(dag, run_id)}
    sau = do_so_lieu()
    lan = {"run_id": run_id, "ngay": ngay, "tu_luc": tu_luc, "ket_thuc": ket_thuc, "giay": giay,
           "dag": con, "truoc": truoc, "sau": sau}
    tt = trang_thai()
    tt[ten] = lan
    tt.get("dang_chay", {}).pop(ten, None)
    ghi_json(FILE_TT, tt)
    return lan


def mo_ta_dag(lan):
    return "; ".join(f"{d}: {v['trang_thai']}" for d, v in lan["dag"].items())


def tom_tat_task(lan):
    dong = []
    for dag, v in lan["dag"].items():
        dong.append(f"{dag} [{v['trang_thai']}]")
        for t, s in sorted(v["task"].items()):
            dong.append(f"    {t:<32} {s}")
    return "\n".join(dong)


def sql_etl(run_id, them=""):
    return ("SELECT dag_id, task_id, try_number AS lan, source_system AS nguon, target_table, load_mode, "
            "rows_read, rows_written, status FROM iceberg.audit.etl_run_log "
            f"WHERE batch_code = '{run_id}' {them} ORDER BY started_at")


# =====================================================================
# 6. Các giai đoạn
# =====================================================================
def gd_chuan_bi():
    THU_MUC_ANH.mkdir(parents=True, exist_ok=True)
    luu_trang_thai("bat_dau", bay_gio())

    # 6.1 Email Airflow -> Mailpit: sao lưu .env ra ngoài repo, đặt '#KT# ' trước các dòng AIRFLOW_ALERT_SMTP_*
    #     -> docker-compose.yml dùng mặc định (mailpit:1025). Khôi phục ở giai đoạn don-dep.
    SAO_LUU_ENV.parent.mkdir(parents=True, exist_ok=True)
    if not SAO_LUU_ENV.exists():
        shutil.copy(GOC / ".env", SAO_LUU_ENV)
    noi_dung = (GOC / ".env").read_text(encoding="utf-8")
    moi = re.sub(r"(?m)^(AIRFLOW_ALERT_SMTP_)", r"#KT# \1", noi_dung)
    if moi != noi_dung:
        (GOC / ".env").write_text(moi, encoding="utf-8", newline="\n")
        ma, ra = chay(["docker", "compose", "up", "-d", "--wait"], timeout=900)
        ghi_log(f"docker compose up -d (SMTP -> Mailpit): ma {ma}\n{ra[-600:]}")
    _, host = airflow("config", "get-value", "smtp", "smtp_host")
    ghi_log("smtp_host hien tai: " + host.strip().split("\n")[-1])
    if host.strip().split("\n")[-1] != "mailpit":
        raise SystemExit("SMTP chua ve Mailpit, dung lai de khong gui thu that")

    # id kết nối Trino trong Superset (cho ảnh SQL Lab)
    from tao_canh_bao_superset import Superset
    ss = Superset(SUPERSET, ENV["SUPERSET_ADMIN_USER"], ENV["SUPERSET_ADMIN_PASSWORD"])
    _, kq = ss.goi("GET", "/api/v1/database/?q=(page_size:100)")
    luu_trang_thai("id_db_trino", [d["id"] for d in kq["result"] if d.get("backend") == "trino"][0])

    # PL-01
    def pl01(ca):
        _, ra = airflow("dags", "list", "-o", "json")
        ds = {d["dag_id"]: d["is_paused"] for d in json_trong(ra)}
        _, loi = airflow("dags", "list-import-errors", "-o", "plain")
        chinh = ["full_pipeline_DAG", "bronze", "silver", "gold"]
        cu = ["customers_pipeline", "products_pipeline", "stores_pipeline", "sales_pipeline", "alert_smoke_test"]
        bat_dung = all(str(ds.get(d)).lower() == "false" for d in chinh)
        tat_dung = all(str(ds.get(d)).lower() == "true" for d in cu)
        khong_loi = "No data found" in loi
        bang = "\n".join(f"{d:<22} is_paused={p}" for d, p in sorted(ds.items()))
        ca.them("airflow dags list", bang)
        ca.them("airflow dags list-import-errors", loi.strip()[-400:])
        ca.anh(may_chup().chup_trang(AIRFLOW + "/home", "PL-01-danh-sach-dag.png", cho_chu="full_pipeline_DAG"),
               "Danh sách DAG trên Airflow (4 DAG chính bật, DAG theo bảng tắt)")
        anh_lenh(ca, "PL-01 – Trạng thái DAG và lỗi import", "airflow dags list; airflow dags list-import-errors",
                 bang + "\n\n" + loi.strip()[-300:], "PL-01-lenh.png")
        return (bat_dung and tat_dung and khong_loi,
                f"{len(ds)} DAG; 4 DAG chính bật={bat_dung}; DAG theo bảng + alert_smoke_test tắt={tat_dung}; "
                f"lỗi import: {'không' if khong_loi else 'CÓ'}")

    chay_ca(Ca("PL-01", NHOM_PL, "DAG đúng trạng thái, không lỗi import",
               "Chỉ luồng chính (full_pipeline_DAG → bronze → silver → gold) được lập lịch, tránh 2 luồng cùng ghi 1 bảng.",
               "full_pipeline_DAG, bronze, silver, gold bật; 4 DAG theo bảng + alert_smoke_test tắt; không có lỗi import.",
               "airflow dags list -o json; airflow dags list-import-errors"), pl01)

    # VHP-00: sự cố có sẵn trước kiểm thử - gold.dim_customers còn cột customer_segment cũ
    def vhp00(ca):
        run_cu = "manual__2026-12-10T01:37:00.703598+00:00"
        ngay_cu = "2026-12-10T01:37:00.703598+00:00"
        _, ra = chay(["docker", "exec", "airflow-scheduler", "bash", "-c",
                      "grep -h 'UNRESOLVED_COLUMN' '/opt/airflow/logs/dag_id=gold/run_id=" + run_cu +
                      "/task_id=gold_dim_customers/attempt=2.log' | head -n 1 | cut -c1-400"])
        ca.them("Lỗi gốc (log gold_dim_customers lần thử 2)", ra.strip())
        ca.anh(may_chup().chup_trang(url_grid("gold", run_cu, "logs", "gold_dim_customers"),
                                     "VHP-00-1-loi-truoc-khi-sua.png", cho_chu="UNRESOLVED_COLUMN", cho_giay=4),
               "Trước khi sửa: gold_dim_customers lỗi UNRESOLVED_COLUMN customer_segment")
        cot, dong, bang = trino_bang("SELECT column_name FROM iceberg.information_schema.columns "
                                     "WHERE table_schema='gold' AND table_name='dim_customers' AND column_name='customer_segment'")
        ca.them("Cột thừa trên bảng thật", bang)
        if dong:
            ma, ra = spark_sql(["ALTER TABLE lakehouse.gold.dim_customers DROP COLUMN customer_segment"])
            ca.them("Spark: ALTER TABLE ... DROP COLUMN customer_segment", f"mã thoát {ma}\n{ra[-600:]}")
        # chạy lại tầng gold của lượt hỏng: clear run_gold (+ task sau nó) trong full_pipeline_DAG
        ma, ra = airflow("tasks", "clear", "full_pipeline_DAG", "-t", "^run_gold$", "-d", "-s", ngay_cu, "-e", ngay_cu, "-y")
        ca.them("airflow tasks clear full_pipeline_DAG -t ^run_gold$ -d", ra.strip()[-500:])
        time.sleep(20)
        trang, giay = cho_dag("full_pipeline_DAG", ngay_cu)
        task_gold = trang_thai_task("gold", run_cu)
        ca.them("Trạng thái task gold sau khi chạy lại", "\n".join(f"{t:<28} {s}" for t, s in sorted(task_gold.items())))
        cot, dong, bang = trino_bang("SELECT 'dim_customers' AS bang, count(*) AS so_dong FROM iceberg.gold.dim_customers "
                                     "UNION ALL SELECT 'agg_customer_segment', count(*) FROM iceberg.gold.agg_customer_segment")
        ca.them("Gold sau khi sửa", bang)
        anh_grid(ca, "gold", run_cu, "VHP-00-2-gold-sau-khi-sua.png", "Sau khi sửa: lượt gold chạy lại xanh toàn bộ")
        dat = trang == "success" and all(s in ("success", "skipped") for s in task_gold.values())
        return dat, (f"Bảng gold.dim_customers có cột customer_segment mà code hiện tại (commit b76eaca) đã bỏ → mọi lượt "
                     f"lỗi ở gold_dim_customers. Đã DROP COLUMN (chỉ đổi metadata Iceberg) và chạy lại run_gold: "
                     f"full_pipeline_DAG {trang} sau {giay} s; dim_customers {dong[0][1]} dòng, agg_customer_segment {dong[1][1]} dòng.")

    chay_ca(Ca("VHP-00", NHOM_VH, "Khắc phục sự cố có sẵn: Gold lệch schema",
               "Trước kiểm thử, lượt 10/12 lỗi ở gold_dim_customers. Xác định nguyên nhân, sửa và chạy lại đúng phần hỏng.",
               "Sau khi bỏ cột thừa và clear run_gold: full_pipeline_DAG success, mọi task gold success, agg_customer_segment có dữ liệu.",
               "ALTER TABLE lakehouse.gold.dim_customers DROP COLUMN customer_segment; airflow tasks clear full_pipeline_DAG -t ^run_gold$ -d"),
            vhp00)


def gd_moc():
    so = do_so_lieu(kem_snapshot=True)
    luu_trang_thai("moc", so)
    ghi_log("Moc so lieu:\n" + json.dumps(so, ensure_ascii=False, indent=1))
    lay_mau_tai_nguyen()


KY_VONG_BRONZE_BO1 = {("customers", "csv"): 230, ("customers", "oracle"): 225, ("products", "csv"): 30,
                      ("products", "oracle"): 30, ("stores", "csv"): 5, ("stores", "oracle"): 7,
                      ("sales", "csv"): 10050, ("sales", "oracle"): 10100}


def gd_bo1():
    ca02 = Ca("PL-02", NHOM_PL, "Bộ 1 (dữ liệu sạch): chạy trọn full_pipeline_DAG",
              "Một lượt full_pipeline_DAG nạp dữ liệu mới của cả 2 nguồn qua đủ 3 tầng, đúng thứ tự, không lỗi.",
              "full_pipeline_DAG, bronze, silver, gold đều success; đúng 1 thư [SUCCESS] full_pipeline_DAG trong Mailpit, không có thư lỗi.",
              "docker exec -i oracle-db sqlplus < bo1-day-du/oracle.sql; chép 4 file data/<bảng>/2026-12-10.csv; "
              "airflow dags trigger full_pipeline_DAG")
    ra_oracle = nap_bo("bo1-day-du", "2026-12-10", BANG_ORACLE, True)
    lan = chay_full("bo1")
    run = lan["run_id"]

    def pl02(ca):
        ca.them("Ghi Oracle bộ 1 (oracle.sql tự kiểm)", ra_oracle.strip()[-900:])
        ca.them("Trạng thái DAG và task", tom_tat_task(lan))
        thu_ok = mailpit_thu(lan["tu_luc"], "[SUCCESS] full_pipeline_DAG")
        thu_loi = [m for m in mailpit_thu(lan["tu_luc"]) if "[SUCCESS]" not in m["Subject"]]
        ca.them("Thư trong Mailpit từ lúc trigger", "\n".join(m["Subject"] for m in mailpit_thu(lan["tu_luc"])) or "(không có)")
        anh_grid(ca, "full_pipeline_DAG", run, "PL-02-1-full-pipeline.png", "full_pipeline_DAG: run_bronze → run_silver → run_gold success")
        anh_grid(ca, "bronze", run, "PL-02-2-bronze.png", "DAG bronze: 8 task nạp (oracle/csv × 4 bảng) success")
        anh_grid(ca, "silver", run, "PL-02-3-silver.png", "DAG silver: customers/products/stores → sales success")
        anh_grid(ca, "gold", run, "PL-02-4-gold.png", "DAG gold: 4 dim → fact_sales → agg_customer_segment success")
        if thu_ok:
            ca.anh(may_chup().chup_trang(f"{MAILPIT}/view/{thu_ok[0]['ID']}", "PL-02-5-thu-success.png", cho_giay=2),
                   "Thư [Lakehouse][SUCCESS] full_pipeline_DAG trong Mailpit")
        dat = all(v["trang_thai"] == "success" for v in lan["dag"].values()) and len(thu_ok) == 1 and not thu_loi
        return dat, f"{mo_ta_dag(lan)}; thời gian {lan['giay']} s; thư SUCCESS: {len(thu_ok)}, thư lỗi: {len(thu_loi)}."

    chay_ca(ca02, pl02)

    def pl03(ca):
        sql = ("SELECT replace(target_table,'lakehouse.bronze.','') AS bang, source_system AS nguon, status, rows_written, "
               f"source_file_count FROM iceberg.audit.etl_run_log WHERE batch_code = '{run}' AND dag_id = 'bronze' ORDER BY 1, 2")
        cot, dong, bang = trino_bang(sql)
        ca.them("etl_run_log của lô Bronze", bang)
        thuc = {(d[0], d[1]): int(d[3] or 0) for d in dong if d[2] == "SUCCESS"}
        sai = {k: (thuc.get(k), v) for k, v in KY_VONG_BRONZE_BO1.items() if thuc.get(k) != v}
        anh_sqllab(ca, sql, "PL-03-bronze-etl-run-log.png", "rows_written của lô Bronze theo bảng / nguồn")
        csv_1_file = all(d[4] in ("1", "") for d in dong if d[1] == "csv" and d[2] == "SUCCESS")
        return (not sai and csv_1_file,
                "Đúng 8/8 cặp bảng–nguồn so với ky-vong.md (customers 230/225, products 30/30, stores 5/7, sales 10.050/10.100)"
                if not sai else f"Lệch (thực tế, kỳ vọng): {sai}")

    chay_ca(Ca("PL-03", NHOM_PL, "Bronze nạp đủ số dòng của 2 nguồn",
               "Chốt 1 (nguồn → Bronze): mọi dòng mới của Oracle (theo updated_at) và CSV (theo tên file) vào Bronze, không thiếu không thừa.",
               "etl_run_log lô Bronze: rows_written = customers 230/225, products 30/30, stores 5/7, sales 10.050/10.100 (csv/oracle); CSV 1 file mỗi bảng.",
               "SELECT ... FROM iceberg.audit.etl_run_log WHERE batch_code = <run_id> AND dag_id = 'bronze'"), pl03)

    def pl04(ca):
        sql = ("SELECT 'bronze' AS tang, count(*) AS so_dong, sum(quantity) AS tong_quantity FROM iceberg.bronze.sales "
               "WHERE _source_file = '2026-12-10.csv' UNION ALL SELECT 'silver', count(*), sum(quantity) FROM iceberg.silver.sales "
               "WHERE _source_system = 'csv' AND order_number BETWEEN '81000001' AND '81003254' "
               "UNION ALL SELECT 'silver: so khoa trung', count(*) - count(DISTINCT (order_number, line_item)), 0 "
               "FROM iceberg.silver.sales WHERE order_number BETWEEN '81000001' AND '81003254'")
        cot, dong, bang = trino_bang(sql)
        ca.them("Bronze vs Silver sales CSV bộ 1", bang)
        anh_sqllab(ca, sql, "PL-04-dong-lap.png", "50 dòng gửi lặp: Bronze giữ 10.050 dòng, Silver còn 10.000 dòng, quantity 49.773")
        b, s, trung = dong[0], dong[1], dong[2]
        dat = int(b[1]) == 10050 and int(s[1]) == 10000 and int(float(s[2])) == 49773 and int(trung[1]) == 0
        return dat, (f"Bronze {b[1]} dòng (quantity {b[2]}); Silver {s[1]} dòng (quantity {s[2]}); khoá trùng trong Silver: {trung[1]}.")

    chay_ca(Ca("PL-04", NHOM_PL, "Dòng gửi lặp: bản mới hơn thắng, không nhân đôi",
               "File CSV có 50 dòng lặp mã (bản sau mới hơn 1 giờ, quantity khác). Silver phải khử trùng theo khoá, giữ bản mới nhất.",
               "Bronze 10.050 dòng (giữ nguyên gốc); Silver 10.000 dòng, tổng quantity 49.773 (= giữ bản sau); 0 khoá trùng.",
               "Trino: đếm iceberg.bronze.sales (_source_file 2026-12-10.csv) và iceberg.silver.sales (đơn 81.000.001–81.003.254)"), pl04)

    def pl05(ca):
        t, s = lan["truoc"], lan["sau"]
        so = {b: (chenh(t, s, f"silver.{b}"), chenh(t, s, f"silver.{b}.is_current")) for b in ("customers", "products", "stores")}
        ky_vong = {"customers": (455, 400), "products": (60, 40), "stores": (12, 10)}
        sql = ("SELECT table_name, rule_code, status, rows_failed FROM iceberg.audit.dq_check_results "
               f"WHERE batch_code = '{run}' AND rule_code IN ('DQ-06','DQ-07') ORDER BY 1, 2")
        cot, dong, bang = trino_bang(sql)
        sql2 = ("SELECT customer_code, valid_from, valid_to, is_current, is_deleted, city FROM iceberg.silver.customers "
                "WHERE customer_code IN (SELECT customer_code FROM iceberg.silver.customers "
                f"WHERE _batch_code = '{run}' AND _source_system = 'csv' AND NOT is_current) ORDER BY 1, 2 LIMIT 6")
        cot2, dong2, bang2 = trino_bang(sql2)
        _, nhieu, bang3 = trino_bang("SELECT count(*) AS khoa_co_2_ban_hien_hanh FROM (SELECT _source_system, customer_code "
                                     "FROM iceberg.silver.customers WHERE is_current GROUP BY 1, 2 HAVING count(*) > 1)")
        ca.them("Phần tăng thêm (dòng, is_current) theo bảng", json.dumps(so))
        ca.them("dq_check_results DQ-06/DQ-07 của lô", bang)
        ca.them("Ví dụ khách chuyển nhà (2 phiên bản)", bang2)
        ca.them("Khoá có hơn 1 bản hiện hành", bang3)
        anh_sqllab(ca, sql2, "PL-05-1-scd2-vi-du.png", "Khách chuyển nhà: bản cũ đóng (valid_to, is_current=false), bản mới hiện hành")
        anh_sqllab(ca, sql, "PL-05-2-dq07.png", "DQ-06 (trùng khoá) và DQ-07 (1 bản hiện hành) của lô: PASS")
        dat = (so == ky_vong and dong and all(d[2] == "PASS" for d in dong) and int(nhieu[0][0]) == 0)
        return dat, (f"Phần tăng (dòng / is_current): customers {so['customers']}, products {so['products']}, stores {so['stores']} "
                     f"(kỳ vọng 455/400, 60/40, 12/10); DQ-06/07: {', '.join(d[0] + ' ' + d[1] + ' ' + d[2] for d in dong)}; "
                     f"khoá có >1 bản hiện hành: {nhieu[0][0]}.")

    chay_ca(Ca("PL-05", NHOM_PL, "SCD2 bảng master: đổi thuộc tính tạo phiên bản mới",
               "Khách chuyển nhà / sản phẩm tăng giá / xoá mềm phải đóng bản cũ và mở bản mới, mỗi khoá đúng 1 bản hiện hành.",
               "Silver tăng: customers +455 (is_current +400), products +60 (+40), stores +12 (+10); DQ-06, DQ-07 PASS; 0 khoá có >1 bản hiện hành.",
               "Trino: số dòng trước/sau, dq_check_results, silver.customers theo customer_code"), pl05)

    def pl06(ca):
        t, s = lan["truoc"], lan["sau"]
        so = {b: chenh(t, s, f"gold.{b}") for b in ("dim_customers", "dim_products", "dim_stores", "fact_sales", "agg_customer_segment")}
        ky = {"dim_customers": 400, "dim_products": 40, "dim_stores": 10, "fact_sales": 20000, "agg_customer_segment": 400}
        qty = {n: (chenh(t, s, f"silver.sales.qty.{n}"), chenh(t, s, f"gold.fact_sales.qty.{n}")) for n in ("csv", "oracle")}
        sql = ("SELECT table_name, rule_code, status, expected_value, actual_value FROM iceberg.audit.dq_check_results "
               f"WHERE batch_code = '{run}' AND layer = 'gold' ORDER BY 1, 2")
        cot, dong, bang = trino_bang(sql)
        sql2 = ("SELECT s._source_system AS nguon, s.so_dong AS silver_dong, g.so_dong AS gold_dong, s.qty AS silver_qty, g.qty AS gold_qty "
                "FROM (SELECT _source_system, count(*) so_dong, sum(quantity) qty FROM iceberg.silver.sales GROUP BY 1) s "
                "JOIN (SELECT _source_system, count(*) so_dong, sum(quantity) qty FROM iceberg.gold.fact_sales GROUP BY 1) g "
                "ON s._source_system = g._source_system ORDER BY 1")
        cot2, dong2, bang2 = trino_bang(sql2)
        ca.them("Phần tăng Gold", json.dumps(so))
        ca.them("Phần tăng tổng quantity (silver, gold) theo nguồn", json.dumps(qty))
        ca.them("dq_check_results tầng gold của lô", bang)
        ca.them("Đối soát toàn bảng Silver sales ↔ Gold fact_sales", bang2)
        anh_sqllab(ca, sql2, "PL-06-1-doi-soat.png", "Đối soát Silver sales ↔ Gold fact_sales theo nguồn: số dòng và tổng quantity khớp")
        anh_sqllab(ca, sql, "PL-06-2-dq-gold.png", "Kiểm tra cả bảng tầng Gold của lô (DQ-08 đối soát)")
        khop = all(d[1] == d[2] and d[3] == d[4] for d in dong2)
        dq_ok = dong and all(d[2] == "PASS" for d in dong)
        dat = so == ky and qty == {"csv": (49773, 49773), "oracle": (50458, 50458)} and khop and dq_ok
        return dat, (f"Gold tăng {so} (kỳ vọng {ky}); quantity (silver, gold): {qty} (kỳ vọng csv 49.773, oracle 50.458); "
                     f"toàn bảng Silver↔Gold khớp: {khop}; kiểm tra Gold: {', '.join(d[1] + ' ' + d[2] for d in dong) or 'không có'}.")

    chay_ca(Ca("PL-06", NHOM_PL, "Gold khớp Silver (đối soát số dòng và quantity)",
               "Chốt 3 (Silver → Gold): star schema nhận đủ dữ liệu, fact khớp Silver theo nguồn.",
               "dim_customers +400, dim_products +40, dim_stores +10, fact_sales +20.000, agg +400; quantity csv +49.773, oracle +50.458; "
               "Silver = Gold toàn bảng; mọi kiểm tra Gold PASS.",
               "Trino: số dòng trước/sau, đối soát silver.sales ↔ gold.fact_sales, dq_check_results layer gold"), pl06)

    def pl07(ca):
        cot, dong, bang = trino_bang(sql_etl(run))
        ca.them("etl_run_log của lô", bang)
        _, dq, bang_dq = trino_bang("SELECT layer, status, count(*) AS so_kiem_tra FROM iceberg.audit.dq_check_results "
                                    f"WHERE batch_code = '{run}' GROUP BY 1, 2 ORDER BY 1, 2")
        ca.them("dq_check_results của lô", bang_dq)
        task_chay = {(d, t) for d in ("bronze", "silver", "gold") for t, st in lan["dag"][d]["task"].items()
                     if st == "success" and t != "done"}
        co_log = {(d[0], d[1]) for d in dong}
        thieu = sorted(task_chay - co_log)
        sai_tt = [d for d in dong if d[8] not in ("SUCCESS", "SKIPPED")]
        dq_fail = [d for d in dq if d[1] == "FAIL"]
        q = chenh(lan["truoc"], lan["sau"], "quarantine.silver_rejects")
        anh_sqllab(ca, sql_etl(run), "PL-07-etl-run-log.png", "Nhật ký etl_run_log của cả lô (batch_code = run_id)")
        dat = not thieu and not sai_tt and not dq_fail and q == 0
        return dat, (f"{len(dong)} dòng nhật ký cho {len(task_chay)} task chạy; task thiếu nhật ký: {thieu or 'không'}; "
                     f"dòng FAILED: {len(sai_tt)}; kiểm tra DQ FAIL: {len(dq_fail)}; quarantine tăng {q}.")

    chay_ca(Ca("PL-07", NHOM_PL, "Nhật ký vận hành đầy đủ cho cả lô",
               "Mỗi task Spark ghi 1 dòng etl_run_log có batch_code = run_id, để truy vết theo lần chạy.",
               "Mọi task success có dòng etl_run_log, status SUCCESS/SKIPPED; dq_check_results không có FAIL; quarantine +0.",
               "SELECT ... FROM iceberg.audit.etl_run_log / dq_check_results WHERE batch_code = <run_id>"), pl07)


def gd_chay_lai():
    lan = chay_full("chay_lai")
    run = lan["run_id"]

    def pl08(ca):
        ca.them("Trạng thái DAG và task", tom_tat_task(lan))
        so = {b: chenh(lan["truoc"], lan["sau"], b) for b in BANG_DU_LIEU}
        ca.them("Phần tăng số dòng các bảng", json.dumps(so))
        bronze_task = {t: s for t, s in lan["dag"]["bronze"]["task"].items() if t != "done"}
        cot, dong, bang = trino_bang(sql_etl(run))
        ca.them("etl_run_log của lô", bang)
        anh_grid(ca, "bronze", run, "PL-08-1-bronze-skipped.png", "Không có dữ liệu mới: 8 task nạp Bronze Skipped (mã thoát 99)")
        anh_sqllab(ca, sql_etl(run), "PL-08-2-etl-skipped.png", "etl_run_log: lô chạy lại ghi SKIPPED, rows_written = 0")
        dat = (lan["ket_thuc"] == "success" and all(s == "skipped" for s in bronze_task.values())
               and all(v == 0 for v in so.values()))
        return dat, (f"{mo_ta_dag(lan)}; task Bronze: {sorted(set(bronze_task.values()))}; "
                     f"bảng thay đổi số dòng: {[b for b, v in so.items() if v] or 'không'}.")

    chay_ca(Ca("PL-08", NHOM_PL, "Chạy lại khi không có dữ liệu mới (idempotent)",
               "Lượt chạy tự động hằng ngày không có file / dòng mới không được nạp lại, không nhân đôi dữ liệu.",
               "full_pipeline_DAG success; mọi task nạp Bronze Skipped (exit 99); số dòng mọi bảng không đổi.",
               "airflow dags trigger full_pipeline_DAG (không chép thêm file)"), pl08)


def gd_backfill():
    lan = chay_full("backfill", {"from_date": "2026-12-10", "to_date": "2026-12-10"})
    run = lan["run_id"]

    def pl11(ca):
        ca.them("Trạng thái DAG và task", tom_tat_task(lan))
        sql = (f"SELECT dag_id, task_id, source_system AS nguon, target_table, load_mode, watermark_from, watermark_to, "
               f"rows_written, status FROM iceberg.audit.etl_run_log WHERE batch_code = '{run}' AND dag_id = 'bronze' ORDER BY 2")
        cot, dong, bang = trino_bang(sql)
        ca.them("etl_run_log Bronze của lô xử lý lại", bang)
        so = {b: chenh(lan["truoc"], lan["sau"], b) for b in BANG_DU_LIEU}
        ca.them("Phần tăng số dòng các bảng", json.dumps(so))
        anh_sqllab(ca, sql, "PL-11-1-reload.png", "Bronze xử lý lại 10/12: load_mode = reload, mốc 2026-12-10 → 2026-12-10")
        anh_grid(ca, "full_pipeline_DAG", run, "PL-11-2-full.png", "full_pipeline_DAG chạy với conf from_date/to_date")
        reload = [d for d in dong if d[4] == "reload"]
        bronze_ok = len(reload) == 8 and all(d[8] == "SUCCESS" for d in reload)
        sau_bronze_khong_doi = all(v == 0 for b, v in so.items() if not b.startswith("bronze"))
        return (lan["ket_thuc"] == "success" and bronze_ok and sau_bronze_khong_doi,
                f"{mo_ta_dag(lan)}; {len(reload)}/8 task Bronze load_mode=reload; Bronze ghi thêm "
                f"{sum(v for b, v in so.items() if b.startswith('bronze'))} dòng (đúng thiết kế: Bronze chỉ ghi thêm); "
                f"Silver/Gold/quarantine thay đổi: {[b for b, v in so.items() if v and not b.startswith('bronze')] or 'không'}.")

    chay_ca(Ca("PL-11", NHOM_PL, "Xử lý lại một ngày đã nạp (from_date/to_date)",
               "Khi nguồn sửa dữ liệu cũ, vận hành chạy lại 1 khoảng ngày bằng conf; Silver/Gold không được nhân đôi.",
               "8 task Bronze load_mode = reload, SUCCESS; Bronze ghi thêm bản đọc lại; Silver, Gold, quarantine không đổi số dòng.",
               "airflow dags trigger full_pipeline_DAG -c '{\"from_date\":\"2026-12-10\",\"to_date\":\"2026-12-10\"}'"), pl11)


def superset():
    from tao_canh_bao_superset import Superset
    return Superset(SUPERSET, ENV["SUPERSET_ADMIN_USER"], ENV["SUPERSET_ADMIN_PASSWORD"])


def id_canh_bao(ss):
    from tao_canh_bao_superset import CANH_BAO
    return {cb["ten"]: ss.tim_theo_ten("/api/v1/report/", "name", cb["ten"]) for cb in CANH_BAO}


def gd_bo2():
    # Tạo 3 cảnh báo Superset (lịch 08:00 như thật) TRƯỚC khi nạp; sau khi nạp mới chuyển lịch mỗi phút để kiểm
    ma, ra = chay([sys.executable, "-X", "utf8", "infrastructure/scripts/tao_canh_bao_superset.py", "--env-file", ".env"])
    ghi_log(f"tao_canh_bao_superset.py: ma {ma}\n{ra[-1200:]}")
    luu_trang_thai("da_tao_canh_bao", True)

    ra_oracle = nap_bo("bo2-quy-tac-dq", "2026-12-11", BANG_ORACLE, True)
    lan = chay_full("bo2")
    run = lan["run_id"]

    def pl09(ca):
        ca.them("Ghi Oracle bộ 2", ra_oracle.strip()[-700:])
        ca.them("Trạng thái DAG", mo_ta_dag(lan))
        sql = ("SELECT table_rejects AS bang, _source_system AS nguon, _error_code AS ma_loi, count(*) AS so_dong "
               f"FROM iceberg.quarantine.silver_rejects WHERE _batch_code = '{run}' GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
        cot, dong, bang = trino_bang(sql)
        ca.them("Quarantine của lô theo bảng / nguồn / mã lỗi", bang)
        t, s = lan["truoc"], lan["sau"]
        q = chenh(t, s, "quarantine.silver_rejects")
        theo_bang = {}
        sales_ma = {}
        for d in dong:
            theo_bang[(d[0], d[1])] = theo_bang.get((d[0], d[1]), 0) + int(d[3])
            if d[0] == "sales":
                sales_ma[d[2]] = sales_ma.get(d[2], 0) + int(d[3])
        ky_bang = {("customers", "csv"): 4, ("customers", "oracle"): 2, ("products", "csv"): 4, ("products", "oracle"): 2,
                   ("stores", "csv"): 2, ("stores", "oracle"): 2, ("sales", "csv"): 1200, ("sales", "oracle"): 250}  # 250 dòng vi phạm ràng buộc nguồn bị bỏ ở va_oracle_bo2
        silver_sales = chenh(t, s, "silver.sales")
        qty = chenh(t, s, "silver.sales.qty.csv") + chenh(t, s, "silver.sales.qty.oracle")
        anh_sqllab(ca, sql, "PL-09-1-quarantine.png", "Quarantine của lô bộ 2 theo bảng, nguồn, mã lỗi")
        anh_grid(ca, "silver", run, "PL-09-2-silver.png", "DAG silver vẫn success: dòng lỗi bị tách, không làm task Failed")
        dat = (lan["ket_thuc"] == "success" and q == 1466 and theo_bang == ky_bang
               and sales_ma == {"DQ-01": 300, "DQ-02": 550, "DQ-05": 600} and silver_sales == 3300 and qty == 16377)
        return dat, (f"{mo_ta_dag(lan)}; quarantine +{q} (kỳ vọng 1.466); sales theo mã {sales_ma} (kỳ vọng DQ-01 300, DQ-02 550, "
                     f"DQ-05 600); Silver sales +{silver_sales} (kỳ vọng 3.300), quantity +{qty} (kỳ vọng 16.377)."
                     + ("" if theo_bang == ky_bang else f" Lệch theo bảng: {theo_bang}"))

    chay_ca(Ca("PL-09", NHOM_PL, "Bộ 2 (dòng lỗi): tách đúng vào quarantine, pipeline vẫn chạy",
               "Dòng vi phạm luật DQ-01 (thiếu), DQ-02 (miền giá trị), DQ-03 (giá vốn > giá bán), DQ-05 (khoá ngoại) bị tách ra, dòng tốt vẫn vào.",
               "Pipeline success; quarantine +1.466 (master 16, sales 1.450: DQ-01 300, DQ-02 550, DQ-05 600); Silver sales +3.300, quantity +16.377.",
               "oracle.sql + 4 file 2026-12-11.csv bộ 2; airflow dags trigger full_pipeline_DAG"), pl09)

    def pl13(ca):
        sql = ("SELECT 'sales order_date > hom nay' AS ca_lot, count(*) AS so_dong FROM iceberg.silver.sales "
               f"WHERE _batch_code = '{run}' AND order_date > current_date "
               "UNION ALL SELECT 'products.product_name toan dau cach', count(*) FROM iceberg.silver.products "
               "WHERE product_code = 810031 AND trim(product_name) = '' "
               "UNION ALL SELECT 'stores.state toan dau cach', count(*) FROM iceberg.silver.stores "
               "WHERE store_code = 8109 AND trim(state) = ''")
        cot, dong, bang = trino_bang(sql)
        ca.them("Dòng lẽ ra phải bị chặn nhưng đã vào Silver", bang)
        anh_sqllab(ca, sql, "PL-13-ca-lot.png", "Ca lọt: ngày tương lai (DQ-04 chưa có luật) và chuỗi toàn dấu cách")
        lot = sum(int(d[1]) for d in dong)
        return lot == 0, (f"Lọt vào Silver/Gold: {', '.join(d[0] + ' = ' + d[1] for d in dong)}. DQ-04 có trong dq_rules.yaml "
                          "nhưng chưa bảng nào khai báo; products/stores chỉ TRIM (ra chuỗi rỗng, không phải NULL) nên qua DQ-01.")

    chay_ca(Ca("PL-13", NHOM_PL, "Luật DQ-04 (ngày tương lai) và chuỗi rỗng",
               "Kiểm các ca bộ 2 cố ý đưa vào mà luật hiện tại có thể bỏ sót.",
               "Theo quy tắc nghiệp vụ: 30 dòng sales order_date 2027-01-15 bị DQ-04 chặn; tên/state toàn dấu cách bị DQ-01 chặn (0 dòng lọt).",
               "Trino: silver.sales order_date > current_date; silver.products / stores trim(cột) = ''"), pl13)

    # GS-06: chuyển lịch 3 cảnh báo sang mỗi phút, chờ Superset đánh giá
    def gs06(ca):
        ss = superset()
        ids = id_canh_bao(ss)
        ca.them("Cảnh báo đã tạo (tên → id)", json.dumps(ids, ensure_ascii=False))
        tu_luc = utc_bay_gio()
        for i in ids.values():
            ma, _ = ss.goi("PUT", f"/api/v1/report/{i}", {"crontab": "* * * * *", "active": True})
            ca.them(f"PUT /api/v1/report/{i} crontab mỗi phút", f"HTTP {ma}")
        nhat_ky = {}
        for _ in range(10):  # tối đa ~5 phút
            time.sleep(30)
            for ten, i in ids.items():
                _, kq = ss.goi("GET", f"/api/v1/report/{i}/log/?q=(order_column:start_dttm,order_direction:desc,page_size:3)")
                nhat_ky[ten] = [(l.get("state"), l.get("value"), l.get("start_dttm")) for l in kq.get("result", [])]
            if all(nhat_ky.values()) and mailpit_thu(tu_luc, "Tỉ lệ dòng lỗi"):
                break
        thu = mailpit_thu(tu_luc, "Tỉ lệ dòng lỗi")
        ca.them("Nhật ký đánh giá của từng cảnh báo (state, value, giờ)", json.dumps(nhat_ky, ensure_ascii=False, indent=1))
        ca.them("Thư cảnh báo trong Mailpit", "\n".join(m["Subject"] for m in mailpit_thu(tu_luc)) or "(không có)")
        ca.anh(may_chup().chup_trang(SUPERSET + "/alert/list/", "GS-06-1-danh-sach-canh-bao.png", cho_chu="Tỉ lệ", cho_giay=3),
               "Superset → Alerts: 3 cảnh báo và trạng thái lần chạy gần nhất")
        id1 = [i for t, i in ids.items() if "Tỉ lệ" in t][0]
        ca.anh(may_chup().chup_trang(f"{SUPERSET}/alert/{id1}/log", "GS-06-2-nhat-ky-canh-bao-1.png", cho_giay=3),
               "Nhật ký cảnh báo 1 (tỉ lệ dòng lỗi): giá trị đo > 0, đã gửi thư")
        if thu:
            ca.anh(may_chup().chup_trang(f"{MAILPIT}/view/{thu[0]['ID']}", "GS-06-3-thu-canh-bao.png", cho_giay=2, ca_trang=True),
                   "Thư cảnh báo tỉ lệ dòng lỗi trong Mailpit (bảng chi tiết lô vi phạm)")
        # Trả lịch về 08:00 và tắt để không đánh giá liên tục; xoá hẳn ở giai đoạn don-dep
        for i in ids.values():
            ss.goi("PUT", f"/api/v1/report/{i}", {"crontab": "0 8 * * *", "active": False})
        return (bool(thu),
                f"Cảnh báo 1 (tỉ lệ dòng lỗi): {'ĐÃ gửi thư' if thu else 'KHÔNG gửi thư'} ({len(thu)} thư); "
                + "; ".join(f"{t[:40]}: {[s for s, _, _ in v][:1]}" for t, v in nhat_ky.items()))

    chay_ca(Ca("GS-06", NHOM_GS, "Cảnh báo Superset bắt sự cố pipeline vẫn báo xanh",
               "Pipeline không báo lỗi khi dòng hỏng chỉ bị tách. Cảnh báo SQL trên audit phải phát hiện tỉ lệ dòng lỗi cao.",
               "Sau bộ 2 (lô sales ~30% dòng lỗi): cảnh báo 1 chạy, giá trị > 0, gửi thư vào Mailpit; cảnh báo 2, 3 có nhật ký đánh giá.",
               "python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env; tạm đặt crontab '* * * * *' qua REST API"), gs06)
    gd_bo2_truy_vet()


def gd_bo2_truy_vet():
    """GS-07 tách thành giai đoạn riêng (bo2-truy-vet) để chạy lại được mà không nạp lại bộ 2."""
    run = trang_thai()["bo2"]["run_id"]

    def gs07(ca):
        sql = ("SELECT table_rejects AS bang, _error_code AS ma, _error_reason AS ly_do, _source_key AS khoa, "
               "_raw_payload AS du_lieu_goc FROM iceberg.quarantine.silver_rejects "
               f"WHERE _batch_code = '{run}' AND table_rejects = 'sales' AND _error_code = 'DQ-05' LIMIT 5")
        cot, dong, bang = trino_bang(sql)
        ca.them("Mẫu dòng bị tách (đủ lý do, khoá, dữ liệu gốc để sửa nguồn)", bang[:2500])
        sql2 = ("SELECT layer, table_name, rule_code, status, rows_failed FROM iceberg.audit.dq_check_results "
                f"WHERE batch_code = '{run}' ORDER BY 1, 2, 3")
        cot2, dong2, bang2 = trino_bang(sql2)
        ca.them("Kết quả kiểm tra của lô", bang2)
        anh_sqllab(ca, sql, "GS-07-1-truy-vet-quarantine.png", "Truy vết: lý do, khoá nguồn, dữ liệu gốc của dòng bị tách")
        anh_sqllab(ca, sql2, "GS-07-2-dq-cua-lo.png", "dq_check_results của lô bộ 2")
        du_thong_tin = dong and all(d[2] and d[3] and d[4] for d in dong)
        return bool(du_thong_tin), (f"{len(dong)} dòng mẫu DQ-05 đều có lý do, khoá nguồn, dữ liệu gốc; "
                                    f"{len(dong2)} kết quả kiểm tra của lô, FAIL: {sum(1 for d in dong2 if d[3] == 'FAIL')}.")

    chay_ca(Ca("GS-07", NHOM_GS, "Truy vết dòng lỗi theo lô bằng SQL",
               "Khi nhận cảnh báo, vận hành phải tìm được dòng nào lỗi, vì sao, ở nguồn nào để báo bên gửi dữ liệu.",
               "Mỗi dòng quarantine có _error_code, _error_reason, _source_key, _raw_payload; lọc được theo _batch_code.",
               "SELECT ... FROM iceberg.quarantine.silver_rejects / audit.dq_check_results WHERE batch = <run_id>"), gs07)


def gd_bo3():
    shutil.copy(KQ_THU / "bo3-loi-pipeline" / "csv" / "sales" / "2026-12-12.csv", GOC / "data" / "sales" / "2026-12-12.csv")
    lan = chay_full("bo3")
    run = lan["run_id"]

    def pl10(ca):
        ca.them("Trạng thái DAG và task", tom_tat_task(lan))
        _, ra = airflow("tasks", "states-for-dag-run", "bronze", run, "-o", "json")
        thu_sales = [t for t in json_trong(ra) if t["task_id"] == "csv.sales"]
        sql = sql_etl(run, "AND status = 'FAILED'")
        cot, dong, bang = trino_bang(sql)
        _, loi, bang_loi = trino_bang("SELECT try_number, substr(error_message, 1, 160) AS loi FROM iceberg.audit.etl_run_log "
                                      f"WHERE batch_code = '{run}' AND status = 'FAILED'")
        ca.them("etl_run_log FAILED", bang)
        ca.them("Thông báo lỗi", bang_loi)
        anh_grid(ca, "full_pipeline_DAG", run, "PL-10-1-full.png", "full_pipeline_DAG: run_bronze failed → run_silver, run_gold upstream_failed")
        anh_grid(ca, "bronze", run, "PL-10-2-bronze.png", "DAG bronze: csv.sales failed, các task nạp khác skipped")
        f, b = lan["dag"]["full_pipeline_DAG"]["task"], lan["dag"]["bronze"]["task"]
        dat = (lan["ket_thuc"] == "failed" and b.get("csv.sales") == "failed"
               and f.get("run_silver") == "upstream_failed" and f.get("run_gold") == "upstream_failed"
               and len(dong) == 2 and chenh(lan["truoc"], lan["sau"], "bronze.sales") == 0)
        return dat, (f"{mo_ta_dag(lan)}; csv.sales = {b.get('csv.sales')} (try_number {thu_sales[0].get('try_number') if thu_sales else '?'}); "
                     f"run_silver = {f.get('run_silver')}, run_gold = {f.get('run_gold')}; etl_run_log FAILED: {len(dong)} dòng; "
                     f"Bronze sales thêm {chenh(lan['truoc'], lan['sau'], 'bronze.sales')} dòng.")

    chay_ca(Ca("PL-10", NHOM_PL, "Bộ 3 (file thiếu cột): pipeline dừng đúng chỗ",
               "File nguồn sai cấu trúc phải làm Bronze lỗi (sau 1 lần thử lại) và chặn Silver/Gold, không ghi nửa chừng.",
               "bronze › csv.sales failed (try 2); run_silver, run_gold upstream_failed; 2 dòng etl_run_log FAILED; Bronze sales +0.",
               "chép bo3-loi-pipeline/csv/sales/2026-12-12.csv; airflow dags trigger full_pipeline_DAG"), pl10)

    def gs04(ca):
        thu = mailpit_thu(lan["tu_luc"], "[LỖI KỸ THUẬT] bronze › csv.sales")
        ca.them("Thư trong Mailpit từ lúc trigger", "\n".join(m["Subject"] for m in mailpit_thu(lan["tu_luc"])) or "(không có)")
        if not thu:
            return False, "Không thấy thư [LỖI KỸ THUẬT] bronze › csv.sales"
        nd = mailpit_noi_dung(thu[0]["ID"])
        van_ban = nd.get("Text", "")
        ca.them("Nội dung thư (văn bản)", van_ban[:2500])
        can_co = {"lần thử 2/2": re.search(r"2\s*/\s*2", van_ban), "bảng đích": "lakehouse.bronze.sales" in van_ban,
                  "người phụ trách": "Owner" in van_ban or "Data Engineer" in van_ban,
                  "SQL kiểm tra": "SELECT" in van_ban, "link log Airflow 8083": "localhost:8083" in (nd.get("HTML", "") + van_ban)}
        ca.anh(may_chup().chup_trang(f"{MAILPIT}/view/{thu[0]['ID']}", "GS-04-1-thu-loi.png", cho_giay=2, ca_trang=True),
               "Thư [Lakehouse][LỖI KỸ THUẬT] bronze › csv.sales")
        link = re.findall(r'href="(http://localhost:8083[^"]+)"', nd.get("HTML", ""))
        link_log = [l for l in link if "log" in l.lower()] or link
        if link_log:
            ca.them("Link trong thư", link_log[0].replace("&amp;", "&"))
            ca.anh(may_chup().chup_trang(link_log[0].replace("&amp;", "&"), "GS-04-2-mo-link-log.png", cho_chu="quantity", cho_giay=4),
                   "Bấm link trong thư: mở đúng log task csv.sales trên Airflow (lỗi thiếu cột quantity)")
        thieu = [k for k, v in can_co.items() if not v]
        return (len(thu) == 1 and not thieu,
                f"{len(thu)} thư lỗi kỹ thuật (lần thử 1 không gửi); thiếu thông tin: {thieu or 'không'}; link: {link_log[:1]}")

    chay_ca(Ca("GS-04", NHOM_GS, "Thư lỗi kỹ thuật đủ thông tin, link mở đúng log",
               "Người trực nhận thư phải biết ngay task nào, bảng nào, lỗi gì, ai xử lý, bấm link xem log.",
               "Đúng 1 thư (lần thử cuối) có lần thử 2/2, bảng lakehouse.bronze.sales, người phụ trách, SQL kiểm tra, link log http://localhost:8083.",
               "Mailpit API /api/v1/messages; mở link trong thư bằng trình duyệt"), gs04)

    def gs05(ca):
        thu = mailpit_thu(lan["tu_luc"], "[DỪNG] full_pipeline_DAG")
        if not thu:
            return False, "Không thấy thư [DỪNG] full_pipeline_DAG"
        van_ban = mailpit_noi_dung(thu[0]["ID"]).get("Text", "")
        ca.them("Tiêu đề", thu[0]["Subject"])
        ca.them("Nội dung", van_ban[:1500])
        ca.anh(may_chup().chup_trang(f"{MAILPIT}/view/{thu[0]['ID']}", "GS-05-thu-dung.png", cho_giay=2, ca_trang=True),
               "Thư [Lakehouse][DỪNG] full_pipeline_DAG dừng ở tầng bronze")
        dung = "tầng bronze" in thu[0]["Subject"] and "silver" in van_ban and "gold" in van_ban
        return len(thu) == 1 and dung, f"{len(thu)} thư: '{thu[0]['Subject']}'; nêu tầng không chạy (silver, gold): {dung}"

    chay_ca(Ca("GS-05", NHOM_GS, "Thư [DỪNG] của full_pipeline_DAG ghi đúng tầng",
               "Một thư tóm tắt ở cấp luồng chính để quản lý biết dữ liệu hôm nay dừng ở đâu.",
               "1 thư '[Lakehouse][DỪNG] full_pipeline_DAG dừng ở tầng bronze', nêu silver, gold không chạy.",
               "Mailpit API"), gs05)

    def vhp01(ca):
        sql = ("SELECT _source_system AS nguon, max(_file_date) AS moc_file, count(*) AS so_dong FROM iceberg.bronze.sales "
               "WHERE _source_system = 'csv' GROUP BY 1")
        cot, dong, bang = trino_bang(sql)
        ca.them("Mốc CSV sales sau lỗi", bang)
        anh_sqllab(ca, sql, "VHP-01-moc-khong-tien.png", "Mốc file CSV sales vẫn là 2026-12-11 sau lượt lỗi")
        return str(dong[0][1]).startswith("2026-12-11"), f"max(_file_date) CSV sales = {dong[0][1]} (kỳ vọng 2026-12-11)"

    chay_ca(Ca("VHP-01", NHOM_VH, "Lượt lỗi không làm mốc nạp tiến lên",
               "Nếu mốc tiến qua file lỗi, lần chạy sau sẽ bỏ sót file 12/12 sau khi sửa.",
               "max(_file_date) của Bronze sales nguồn CSV vẫn 2026-12-11.",
               "SELECT max(_file_date) FROM iceberg.bronze.sales WHERE _source_system = 'csv'"), vhp01)


def gd_khac_phuc():
    # Sửa file: thêm cột quantity (giá trị 1) đúng vị trí như file chuẩn
    file = GOC / "data" / "sales" / "2026-12-12.csv"
    dong = file.read_text(encoding="utf-8").splitlines()
    moi = []
    for i, d in enumerate(dong):
        phan = d.split(",")
        phan.insert(7, "quantity" if i == 0 else "1")
        moi.append(",".join(phan))
    file.write_text("\n".join(moi) + "\n", encoding="utf-8", newline="\n")
    lan = chay_full("khac_phuc")
    run = lan["run_id"]

    def vhp02(ca):
        ca.them("Đầu file sau khi sửa", "\n".join(moi[:3]))
        ca.them("Trạng thái DAG", tom_tat_task(lan))
        t, s = lan["truoc"], lan["sau"]
        so = {b: chenh(t, s, b) for b in ("bronze.sales", "silver.sales", "gold.fact_sales")}
        ca.them("Phần tăng", json.dumps(so))
        anh_grid(ca, "full_pipeline_DAG", run, "VHP-02-1-full-xanh.png", "Sau khi sửa file: full_pipeline_DAG success")
        sql = sql_etl(run, "AND target_table LIKE '%sales%'")
        anh_sqllab(ca, sql, "VHP-02-2-etl.png", "100 dòng của file 12/12 đi đủ Bronze → Silver → Gold")
        thu = mailpit_thu(lan["tu_luc"], "[SUCCESS] full_pipeline_DAG")
        dat = lan["ket_thuc"] == "success" and so == {"bronze.sales": 100, "silver.sales": 100, "gold.fact_sales": 100}
        return dat, f"{mo_ta_dag(lan)}; tăng {so} (kỳ vọng 100/100/100); thư SUCCESS: {len(thu)}."

    chay_ca(Ca("VHP-02", NHOM_VH, "Khắc phục: sửa file rồi chạy lại",
               "Quy trình xử lý sự cố file sai cấu trúc: bên gửi sửa file, vận hành chạy lại, dữ liệu vào đủ không trùng.",
               "full_pipeline_DAG success; bronze.sales, silver.sales, gold.fact_sales mỗi bảng +100.",
               "thêm cột quantity vào data/sales/2026-12-12.csv; airflow dags trigger full_pipeline_DAG"), vhp02)


def gd_smoke():
    airflow("dags", "unpause", "alert_smoke_test")
    try:
        for ma, che_do, ky_vong_tieu_de in (("GS-01", "success", ["[SUCCESS] alert_smoke_test"]),
                                             ("GS-02", "failed", ["[LỖI KỸ THUẬT] alert_smoke_test › probe", "[DỪNG] alert_smoke_test"]),
                                             ("GS-03", "killed", ["[LỖI KỸ THUẬT] alert_smoke_test › probe", "[DỪNG] alert_smoke_test"])):
            def kiem(ca, che_do=che_do, ky_vong_tieu_de=ky_vong_tieu_de, ma=ma):
                tu_luc = utc_bay_gio()
                run, ngay = kich_hoat("alert_smoke_test", {"mode": che_do})
                trang, giay = cho_dag("alert_smoke_test", ngay, 15)
                time.sleep(20)
                thu = mailpit_thu(tu_luc)
                ca.them("Trạng thái lượt chạy", f"{trang} sau {giay} s")
                ca.them("Thư nhận được", "\n".join(m["Subject"] for m in thu) or "(không có)")
                for i, m in enumerate(thu[:2]):
                    ca.anh(may_chup().chup_trang(f"{MAILPIT}/view/{m['ID']}", f"{ma}-{i + 1}-thu.png", cho_giay=2),
                           f"Thư '{m['Subject']}'")
                du = all(any(k in m["Subject"] for m in thu) for k in ky_vong_tieu_de)
                trang_dung = trang == ("success" if che_do == "success" else "failed")
                return du and trang_dung and len(thu) == len(ky_vong_tieu_de), \
                    f"Lượt chạy {trang}; {len(thu)} thư: {[m['Subject'] for m in thu]}"

            chay_ca(Ca(ma, NHOM_GS, f"Thư cảnh báo khi task {che_do}",
                       "Kiểm riêng đường gửi thư của Airflow (callback → SMTP → hộp thư) không cần chạy pipeline thật.",
                       "Thư: " + " + ".join(ky_vong_tieu_de) + f"; lượt chạy {'success' if che_do == 'success' else 'failed'}.",
                       f"airflow dags trigger alert_smoke_test -c '{{\"mode\": \"{che_do}\"}}'"), kiem)
    finally:
        airflow("dags", "pause", "alert_smoke_test")


def gd_giam_sat():
    tt = trang_thai()

    def pl12(ca):
        sql = ("SELECT customer_segment, count(*) AS so_khach, round(sum(lifetime_revenue_usd), 2) AS doanh_thu_usd "
               "FROM iceberg.gold.agg_customer_segment GROUP BY customer_segment ORDER BY doanh_thu_usd DESC")
        cot, dong, bang = trino_bang(sql)
        ca.them("Truy vấn mẫu trong hướng dẫn người dùng (docs/10)", bang)
        anh_sqllab(ca, sql, "PL-12-sqllab-gold.png", "Người dùng đọc Gold qua Superset SQL Lab (kết nối Trino → Iceberg)")
        return len(dong) >= 3, f"{len(dong)} phân khúc: " + ", ".join(f"{d[0]} {d[1]} khách" for d in dong)

    chay_ca(Ca("PL-12", NHOM_PL, "Người dùng đọc kết quả Gold trên Superset",
               "Đầu ra cuối của pipeline phải dùng được ở công cụ người dùng.",
               "SQL Lab chạy truy vấn mẫu trên gold.agg_customer_segment, trả các phân khúc VIP/REPEAT/ONE_TIME/REGISTERED_ONLY.",
               "Superset SQL Lab, database Trino - Iceberg"), pl12)

    def gs08(ca):
        with urllib.request.urlopen(SPARK + "/json/", timeout=30) as r:
            m = json.loads(r.read())
        bat_dau = tt.get("bat_dau", "")
        ung_dung = [a for a in m.get("completedapps", [])
                    if dt.datetime.fromtimestamp(a["starttime"] / 1000).strftime("%Y-%m-%d %H:%M:%S") >= bat_dau]
        theo_tt = {}
        for a in ung_dung:
            theo_tt[a["state"]] = theo_tt.get(a["state"], 0) + 1
        tho = [w for w in m.get("workers", []) if w["state"] != "ALIVE"]
        ca.them("Spark master /json", f"workers: {len(m.get('workers', []))} (không ALIVE: {len(tho)}), "
                                     f"cores {m.get('cores')}, ứng dụng xong từ lúc bắt đầu kiểm thử: {len(ung_dung)} {theo_tt}")
        ca.anh(may_chup().chup_trang(SPARK + "/", "GS-08-spark-master.png", cho_chu="Completed Applications", cho_giay=2, chieu_cao=1400),
               "Spark master: worker ALIVE, danh sách ứng dụng đã chạy trong kiểm thử")
        return (not tho and len(ung_dung) > 0 and "FAILED" not in theo_tt,
                f"{len(ung_dung)} ứng dụng Spark chạy xong trong kiểm thử, theo trạng thái {theo_tt}; worker không ALIVE: {len(tho)}.")

    chay_ca(Ca("GS-08", NHOM_GS, "Spark: worker sống, không ứng dụng FAILED",
               "Giám sát cụm Spark trong lúc pipeline chạy nhiều job liên tiếp.",
               "Worker ALIVE; mọi ứng dụng chạy trong kiểm thử kết thúc FINISHED (lỗi nghiệp vụ là mã thoát của driver, không phải app FAILED).",
               "GET http://localhost:8080/json/"), gs08)

    def gs09(ca):
        mau = trang_thai().get("tai_nguyen", [])
        dinh = {}
        for m in mau:
            for ten, v in m["container"].items():
                gb = doi_gb(v["ram"])
                dinh[ten] = max(dinh.get(ten, 0), gb)
        dong, vuot, oom = [], [], []
        for ten in sorted(dinh):
            _, ra = chay(["docker", "inspect", "-f", "{{.HostConfig.Memory}}|{{.State.OOMKilled}}|{{.RestartCount}}", ten])
            phan = ra.strip().split("|")
            gioi_han = int(phan[0]) / 1024 ** 3 if phan[0].isdigit() and int(phan[0]) else 0
            ty_le = dinh[ten] / gioi_han * 100 if gioi_han else 0
            if ty_le >= 90:
                vuot.append(ten)
            if len(phan) > 1 and phan[1] == "true":
                oom.append(ten)
            dong.append([ten, f"{dinh[ten]:.2f}", f"{gioi_han:.2f}", f"{ty_le:.0f}%", phan[1] if len(phan) > 1 else "?",
                         phan[2] if len(phan) > 2 else "?"])
        bang = bang_chu(["container", "RAM đỉnh (GB)", "mem_limit (GB)", "% giới hạn", "OOMKilled", "RestartCount"], dong)
        ca.them(f"RAM đỉnh từ {len(mau)} mẫu docker stats trong lúc chạy pipeline", bang)
        ve_bang_tai_nguyen(dong, len(mau))
        ca.anh("GS-09-tai-nguyen.png", f"RAM đỉnh từng container so với mem_limit ({len(mau)} mẫu, mỗi mẫu ~1 phút)")
        return (not vuot and not oom and len(mau) >= 5,
                f"{len(mau)} mẫu; container chạm ≥ 90% mem_limit: {vuot or 'không'}; OOMKilled: {oom or 'không'}; "
                f"cao nhất: {max(dong, key=lambda d: float(d[3][:-1]))[0]} {max(float(d[3][:-1]) for d in dong):.0f}%.")

    chay_ca(Ca("GS-09", NHOM_GS, "Tài nguyên khi pipeline chạy",
               "Trên máy lab RAM hạn chế, kiểm container không bị giết vì hết bộ nhớ khi Spark chạy liên tiếp.",
               "Không container nào chạm ≥ 90% mem_limit, không OOMKilled, RestartCount không tăng.",
               "docker stats --no-stream mỗi ~1 phút trong lúc chờ DAG; docker inspect"), gs09)

    def gs10(ca):
        ma, ra = chay(["docker", "exec", "minio", "sh", "-c",
                       "mc alias set kt http://localhost:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" >/dev/null && "
                       "for t in bronze/sales silver/sales gold/fact_sales; do "
                       "printf '%s: ' $t; mc find kt/lakehouse/$t --newer-than 12h --name '*.parquet' | wc -l; done"])
        ca.them("Số file parquet mới (12 giờ qua) trên MinIO", ra.strip())
        ca.anh(may_chup().chup_trang(MINIO + "/browser/lakehouse/" + quote("bronze/sales/data/", safe=""),
                                     "GS-10-minio.png", cho_giay=4), "MinIO Console: thư mục dữ liệu bronze/sales")
        so = [int(x.split(":")[1]) for x in ra.strip().split("\n") if ":" in x and x.split(":")[1].strip().isdigit()]
        return ma == 0 and len(so) == 3 and all(n > 0 for n in so), f"File parquet mới: {ra.strip()}"

    chay_ca(Ca("GS-10", NHOM_GS, "Dữ liệu của các lô nằm trên MinIO",
               "Xác nhận đường ghi thật Spark → Iceberg → MinIO (không chỉ metadata).",
               "Có file parquet mới trong bronze/sales, silver/sales, gold/fact_sales của bucket lakehouse.",
               "mc find kt/lakehouse/<bảng> --newer-than 12h --name '*.parquet'"), gs10)


def doi_gb(chu):
    so = float(re.findall(r"[\d.]+", chu)[0])
    if "GiB" in chu:
        return so
    if "MiB" in chu:
        return so / 1024
    if "KiB" in chu:
        return so / 1024 ** 2
    return so / 1024 ** 3


def ve_bang_tai_nguyen(dong, so_mau):
    """Ảnh GS-09: bảng RAM đỉnh / giới hạn, có thanh tỉ lệ trong ô (vẽ bằng HTML rồi chụp)."""
    hang = ""
    for d in sorted(dong, key=lambda d: -float(d[3][:-1])):
        pt = float(d[3][:-1])
        mau = "#c0392b" if pt >= 90 else ("#e69f00" if pt >= 70 else "#2e7d32")
        hang += (f"<tr><td>{d[0]}</td><td class=s>{d[1]}</td><td class=s>{d[2]}</td><td><div class=nen>"
                 f"<div style='width:{min(pt, 100)}%;background:{mau}' class=thanh></div></div></td>"
                 f"<td class=s>{d[3]}</td><td class=s>{d[4]}</td></tr>")
    trang = may_chup().trang
    trang.set_content(f"""<html><head><meta charset=utf-8><style>
      body{{font-family:Segoe UI,Arial;margin:16px}} table{{border-collapse:collapse;font-size:14px}}
      td,th{{border:1px solid #ccc;padding:5px 10px}} th{{background:#eee}} .s{{text-align:right}}
      .nen{{width:260px;height:14px;background:#eee}} .thanh{{height:14px}}</style></head><body>
      <div id=k><b>RAM đỉnh từng container trong lúc chạy pipeline ({so_mau} mẫu docker stats)</b><br><br>
      <table><tr><th>Container</th><th>RAM đỉnh (GB)</th><th>mem_limit (GB)</th><th>Tỉ lệ</th><th>%</th><th>OOMKilled</th></tr>
      {hang}</table></div></body></html>""")
    trang.locator("#k").screenshot(path=str(THU_MUC_ANH / "GS-09-tai-nguyen.png"))


def gd_don_dep():
    tt = trang_thai()
    moc = tt["moc"]

    def vhp03(ca):
        truoc_khi_lui = do_so_lieu(kem_snapshot=True)
        cau = []
        for b in BANG_DU_LIEU:
            if truoc_khi_lui["snapshot"].get(b) == moc["snapshot"].get(b):
                continue
            if moc["snapshot"].get(b):
                cau.append(f"CALL lakehouse.system.rollback_to_snapshot('{b}', {moc['snapshot'][b]})")
            elif moc.get(b) == 0:
                # Bảng rỗng, chưa có snapshot lúc ghi mốc -> không lùi được, xoá hết dòng thêm trong kiểm thử
                cau.append(f"DELETE FROM lakehouse.{b}")
        ca.them("Lệnh lùi snapshot", "\n".join(cau) or "(không bảng nào đổi)")
        if cau:
            ma, ra = spark_sql(cau)
            ca.them("Kết quả Spark", f"mã thoát {ma}\n{ra[-2500:]}")
        sau = do_so_lieu(kem_snapshot=True)
        dong = [[b, str(truoc_khi_lui.get(b)), str(sau.get(b)), str(moc.get(b)),
                 "khớp" if sau.get(b) == moc.get(b) and (not moc["snapshot"].get(b)
                                                         or sau["snapshot"].get(b) == moc["snapshot"].get(b)) else "LỆCH"]
                for b in BANG_DU_LIEU]
        bang = bang_chu(["bảng", "trước khi lùi", "sau khi lùi", "mốc ban đầu", "số dòng + snapshot"], dong)
        ca.them("So với mốc", bang)
        anh_lenh(ca, "VHP-03 – Lùi lakehouse về snapshot trước kiểm thử", "spark-submit chay_spark_sql.py (CALL rollback_to_snapshot × "
                 f"{len(cau)})", bang, "VHP-03-lui-snapshot.png")
        lech = [d[0] for d in dong if d[4] != "khớp"]
        luu_trang_thai("sau_lui", sau)
        return not lech, f"Lùi {len(cau)} bảng; bảng lệch mốc (số dòng hoặc snapshot): {lech or 'không'}."

    chay_ca(Ca("VHP-03", NHOM_VH, "Lùi lakehouse về snapshot trước kiểm thử",
               "Diễn tập runbook docs/07 §3.2: khi lô sai đã ghi, trả bảng về đúng trạng thái trước lô bằng snapshot Iceberg.",
               "Mọi bảng bronze/silver/gold/quarantine có snapshot hiện hành và số dòng bằng mốc ghi trước kiểm thử.",
               "CALL lakehouse.system.rollback_to_snapshot('<tầng>.<bảng>', <snapshot mốc>)"), vhp03)

    def vhp04(ca):
        tam = THU_MUC / "_tam_khoi_phuc.sql"
        tam.write_text(KHOI_PHUC_ORACLE_BO1, encoding="utf-8")
        try:
            ma0, ra0 = oracle(tam)
        finally:
            tam.unlink(missing_ok=True)
        ca.them("Trả 25 khách + 10 sản phẩm bị UPDATE tại chỗ về bản gốc", f"mã thoát {ma0}\n{ra0.strip()[-600:]}")
        if ma0 != 0:
            raise RuntimeError("Khoi phuc Oracle loi, KHONG chay 99-don-dep.sql de khong xoa mat dong that")
        ma, ra = oracle(DU_LIEU_THU / "99-don-dep.sql")
        ca.them("99-don-dep.sql", f"mã thoát {ma}\n{ra.strip()[-1500:]}")
        da_xoa = []
        for f in [GOC / "data" / b / "2026-12-10.csv" for b in BANG_ORACLE] + \
                 [GOC / "data" / b / "2026-12-11.csv" for b in BANG_ORACLE] + [GOC / "data" / "sales" / "2026-12-12.csv"]:
            if f.exists():
                f.unlink()
                da_xoa.append(str(f.relative_to(GOC)))
        ca.them("File CSV thử đã xoá", "\n".join(da_xoa) or "(không có)")
        # Xoá 3 cảnh báo Superset (alert -> chart -> dataset), trả về như trước kiểm thử
        if tt.get("da_tao_canh_bao"):
            from tao_canh_bao_superset import CANH_BAO, xoa_cu
            ss = superset()
            for cb in CANH_BAO:
                xoa_cu(ss, cb, "canh_bao_" + Path(cb["file"]).stem)
            ca.them("Cảnh báo Superset còn lại", json.dumps(id_canh_bao(ss), ensure_ascii=False))
        # Trả .env và tạo lại container Airflow
        if SAO_LUU_ENV.exists():
            shutil.copy(SAO_LUU_ENV, GOC / ".env")
            m2, r2 = chay(["docker", "compose", "up", "-d", "--wait"], timeout=900)
            ca.them("docker compose up -d (khôi phục .env)", f"mã {m2}")
        _, host = airflow("config", "get-value", "smtp", "smtp_host")
        env_giong = SAO_LUU_ENV.exists() and (GOC / ".env").read_bytes() == SAO_LUU_ENV.read_bytes()
        so = do_so_lieu()
        dong = [[f"oracle.{b}", str(moc.get(f"oracle.{b}")), str(so.get(f"oracle.{b}"))] for b in BANG_ORACLE]
        bang = bang_chu(["bảng nguồn", "mốc", "sau dọn"], dong)
        _, bt, _ = trino_bang("SELECT count(*) AS bang_bt1210_con_lai FROM oracle.information_schema.tables "
                              "WHERE table_schema = 'lakehouse' AND table_name LIKE 'bt1210%'")
        _, moi, bang_moi = trino_bang(" UNION ALL ".join(
            f"SELECT '{b}' AS bang, count(*) AS dong_tu_10_12 FROM oracle.lakehouse.{b} "
            "WHERE updated_at >= TIMESTAMP '2026-12-10 00:00:00'" for b in BANG_ORACLE))
        ca.them("Oracle còn dòng updated_at từ 10/12 (phải = 0)", bang_moi)
        ca.them("Oracle so với mốc", bang + f"\nbảng BT1210_* còn lại: {bt[0][0]}")
        anh_lenh(ca, "VHP-04 – Dọn nguồn và trả cấu hình", "sqlplus < 99-don-dep.sql; xoá CSV thử; khôi phục .env",
                 ra.strip()[-900:] + "\n\n" + bang + f"\n\nCSV đã xoá: {len(da_xoa)}\n.env giống bản sao lưu: {env_giong}"
                 f"\nsmtp_host Airflow: {host.strip().split(chr(10))[-1]}", "VHP-04-don-dep.png")
        oracle_khop = all(d[1] == d[2] for d in dong) and bt[0][0] == "0" and all(d[1] == "0" for d in moi)
        return (ma == 0 and oracle_khop and env_giong,
                f"Oracle về đúng số dòng mốc: {oracle_khop}; xoá {len(da_xoa)} file CSV thử; .env khôi phục: {env_giong}; "
                f"smtp_host = {host.strip().split(chr(10))[-1]}.")

    chay_ca(Ca("VHP-04", NHOM_VH, "Dọn nguồn, file thử, cảnh báo và trả cấu hình",
               "Sau kiểm thử hệ thống phải về đúng như trước (nguồn Oracle, thư mục data/, Superset, .env).",
               "Oracle mỗi bảng bằng số dòng mốc; không còn file CSV thử; 3 cảnh báo thử đã xoá; .env giống bản sao lưu.",
               "sqlplus < 99-don-dep.sql; xoá data/*/2026-12-1[0-2].csv; khôi phục .env; docker compose up -d"), vhp04)
    luu_trang_thai("ket_thuc", bay_gio())


# =====================================================================
# 7. Chạy
# =====================================================================
GIAI_DOAN = {"chuan-bi": gd_chuan_bi, "moc": gd_moc, "bo1": gd_bo1, "chay-lai": gd_chay_lai, "backfill": gd_backfill,
             "bo2": gd_bo2, "bo2-truy-vet": gd_bo2_truy_vet, "bo3": gd_bo3, "khac-phuc": gd_khac_phuc, "smoke": gd_smoke, "giam-sat": gd_giam_sat,
             "don-dep": gd_don_dep}


def main():
    p = argparse.ArgumentParser(description="Kiem thu pipeline + giam sat van hanh")
    p.add_argument("--giai-doan", required=True, nargs="+", choices=list(GIAI_DOAN))
    tham_so = p.parse_args()
    try:
        for ten in tham_so.giai_doan:
            ghi_log(f"########## GIAI DOAN {ten}")
            GIAI_DOAN[ten]()
    finally:
        if _MAY is not None:
            _MAY.dong()


if __name__ == "__main__":
    main()
