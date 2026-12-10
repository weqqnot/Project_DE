"""Email thông báo của Airflow. Gửi tới AIRFLOW_ALERT_EMAIL_TO (.env); mặc định vào Mailpit http://localhost:8025.

Có 3 loại thư, mỗi loại 1 hàm callback:

    Hàm                   Gắn vào                         Khi nào                       Nội dung
    notify_dag_success    full_pipeline_DAG (cấp DAG)     cả lượt chạy thành công       DAG, Status, Run ID, Batch
    notify_dag_failure    full_pipeline_DAG (cấp DAG)     lượt chạy dừng giữa chừng     dừng ở tầng nào, tầng nào không chạy, ai phụ trách
    notify_task_failure   mọi task của DAG con (cấp task) 1 task hỏng hẳn (hết lượt     loại lỗi, mức độ, người phụ trách, trạng thái dữ liệu,
                          qua default_args, dag_common.py) thử lại / lỗi DQ)             link log của đúng task, SQL kiểm tra

Một lần lỗi -> 2 thư: 1 thư chi tiết của task hỏng (vd [Lakehouse][LỖI DQ] gold › gold_fact_sales)
                     + 1 thư ngắn của full_pipeline_DAG ([Lakehouse][DỪNG] ...).
DAG con (bronze, silver, gold) không gửi thư thành công: chỉ full_pipeline_DAG gửi.

Loại lỗi đọc từ mã thoát của job Spark (xem spark_job_operator.py):
    3      -> LỖI DQ: kiểm tra cả bảng không đạt. Job chỉ thoát mã 3 SAU KHI đã trả bảng về snapshot trước khi chạy,
              nên thư được phép ghi "rollback thành công".
    khác   -> LỖI KỸ THUẬT (mất kết nối, hết bộ nhớ, file sai cấu trúc...), đã thử lại theo retries.
              Ở Silver / Gold, lỗi xảy ra ngay lúc trả bảng về cũng thoát mã 1 -> thư nhắc kiểm tra trạng thái dữ liệu.
    timeout-> QUÁ THỜI GIAN: Airflow ngắt task giữa chừng.

Đổi người phụ trách: sửa RESPONSIBLE / COORDINATOR bên dưới.
"""

import os
from dataclasses import dataclass
from html import escape
from urllib.parse import quote

import pendulum
from airflow.exceptions import AirflowTaskTimeout
from airflow.models.dagrun import DagRun
from airflow.utils.email import send_email
from airflow.utils.state import TaskInstanceState
from airflow.utils.types import DagRunType

from spark_job_operator import DQ_FAILED_EXIT_CODE, _exit_code

TIMEZONE = "Asia/Ho_Chi_Minh"
LAYERS = ("bronze", "silver", "gold")
INCIDENT_STATUS = "Pending Investigation (người nhận cập nhật trạng thái ở kênh xử lý sự cố)"


# =====================================================================
# 1. Người phụ trách theo tầng
# =====================================================================

@dataclass(frozen=True)
class Responsible:
    owner: str    # người tiếp nhận và xử lý lỗi
    contact: str  # người phối hợp


COORDINATOR = "Data Engineering Lead"
RESPONSIBLE = {
    "bronze": Responsible("Data Engineer - Ingestion", "DataOps / Source Owner (Oracle DBA, bên gửi file CSV)"),
    "silver": Responsible("Data Engineer - Silver", "Data Owner / Source Owner"),
    "gold": Responsible("Data Engineer - Gold", "Data Owner / Data Analyst"),
}
DEFAULT_RESPONSIBLE = Responsible("Data Engineering Team", "DataOps")


# =====================================================================
# 2. Thư thành công (chỉ full_pipeline_DAG)
# =====================================================================

def notify_dag_success(context) -> None:
    """Vd tiêu đề: [Lakehouse][SUCCESS] full_pipeline_DAG. Nội dung: DAG, Status, Run ID, Batch."""
    run = context["dag_run"]
    _send(f"[Lakehouse][SUCCESS] {run.dag_id}", _section("Lượt chạy", _run_info(run, "SUCCESS", with_times=False)))


# =====================================================================
# 3. Thư lỗi chi tiết của 1 task
# =====================================================================

@dataclass(frozen=True)
class ErrorKind:
    label: str       # trong tiêu đề, vd "LỖI DQ"
    meaning: str     # giải thích ngắn
    severity: str


DQ_ERROR = ErrorKind("LỖI DQ", "Kiểm tra chất lượng sau khi ghi không đạt (job thoát mã 3), không thử lại vì chạy lại vẫn lỗi y hệt", "HIGH")
TECH_ERROR = ErrorKind("LỖI KỸ THUẬT", "Job lỗi (mất kết nối, hết bộ nhớ, file nguồn sai cấu trúc...), đã tự thử lại theo retries", "HIGH")
TIMEOUT_ERROR = ErrorKind("QUÁ THỜI GIAN", "Task chạy quá execution_timeout, Airflow đã ngắt giữa chừng", "HIGH")


def notify_task_failure(context) -> None:
    """Callback cấp task: chỉ chạy khi task hỏng hẳn (hết lượt thử lại, hoặc lỗi DQ không thử lại).

    Vd tiêu đề: [Lakehouse][LỖI KỸ THUẬT] bronze › csv.sales: lakehouse.bronze.sales (nguồn csv)
    """
    run, ti = context["dag_run"], context["task_instance"]
    exception = context.get("exception")
    kind = _classify(exception)
    layer = _layer_of(run.dag_id, ti.task_id)
    who = RESPONSIBLE.get(layer, DEFAULT_RESPONSIBLE)
    target = _job_target(context.get("task"))

    attempts = getattr(ti, "prev_attempted_tries", ti.try_number)
    task_rows = [
        ("Task", ti.task_id),
        ("Bảng xử lý", target or "—"),
        ("Loại lỗi", f"{kind.label}: {kind.meaning}"),
        ("Lần thử", f"{attempts}/{ti.max_tries + 1}"),
        ("Lỗi", _short_error(exception)),
        ("Log của task", _link(ti.log_url)),
    ]
    body = (
        _section("Lượt chạy", _run_info(run, "FAILED"))
        + _section("Task lỗi", task_rows)
        + _section("Trạng thái dữ liệu", _data_state(kind, layer))
        + _section("Phụ trách xử lý", [
            ("Mức độ", kind.severity),
            ("Owner", who.owner),
            ("Người phối hợp", who.contact),
            ("Người điều phối", COORDINATOR),
            ("Trạng thái", INCIDENT_STATUS),
        ])
        + _section("Việc cần làm", _next_steps(kind), numbered=True)
        + _sql_block(_check_sql(kind, run.run_id, target))
    )
    subject = f"[Lakehouse][{kind.label}] {run.dag_id} › {ti.task_id}" + (f": {target}" if target else "")
    _send(subject, body)


def _classify(exception) -> ErrorKind:
    """Mã thoát 3 (lấy từ lỗi hoặc lỗi gốc __cause__) -> DQ; Airflow ngắt vì quá giờ -> timeout; còn lại -> kỹ thuật."""
    if isinstance(exception, AirflowTaskTimeout):
        return TIMEOUT_ERROR
    for error in (exception, getattr(exception, "__cause__", None)):
        if error is not None and _exit_code(error) == DQ_FAILED_EXIT_CODE:
            return DQ_ERROR
    return TECH_ERROR


def _data_state(kind: ErrorKind, layer: str) -> list[tuple[str, str]]:
    """Dữ liệu đang ở trạng thái nào sau lỗi. Chỉ ghi "rollback thành công" khi chắc chắn (lỗi DQ, mã thoát 3)."""
    if kind is DQ_ERROR:
        return [
            ("Rollback", "THÀNH CÔNG: bảng đã được trả về snapshot trước khi chạy (job chỉ thoát mã 3 sau khi rollback xong)"),
            ("Dữ liệu", "Giữ nguyên như trước lượt chạy: người dùng không thấy dữ liệu của lô lỗi"),
            ("Snapshot", "Snapshot hiện tại = snapshot trước khi chạy; xem bằng câu SQL $history bên dưới"),
        ] + ([("Quarantine", "Chưa ghi dòng lỗi của lô này (ghi sau cùng, chỉ khi kiểm tra đạt)")] if layer == "silver" else [])
    if layer == "bronze":
        return [
            ("Bảng của task lỗi", "Không thêm dòng nào (Iceberg chỉ ghi khi commit xong), mốc nạp giữ nguyên"),
            ("Bảng khác", "Bảng đã nạp xong trước đó vẫn giữ, lần chạy sau không nạp trùng"),
            ("Tầng sau", "Silver / Gold không chạy: dữ liệu báo cáo giữ như lượt trước"),
        ]
    if layer in ("silver", "gold"):
        return [
            ("Rollback", "CHƯA XÁC NHẬN: job tự trả bảng về snapshot trước khi chạy khi ghi lỗi, nhưng nếu chính bước "
                         "trả về bị lỗi thì job cũng thoát như lỗi kỹ thuật"),
            ("Cần kiểm tra", "Log có dòng 'ghi lỗi, trả bảng về như trước khi chạy' và không có lỗi ngay sau đó; "
                             "snapshot hiện tại trong $history là snapshot trước lượt chạy. Nếu không: coi dữ liệu là KHÔNG AN TOÀN, "
                             "lùi snapshot theo docs/platform/runbook-xu-ly-lai.md"),
        ]
    return [("Dữ liệu", "Task không ghi lakehouse")]


def _next_steps(kind: ErrorKind) -> list[str]:
    if kind is DQ_ERROR:
        return [
            "Xem kiểm tra nào FAIL (SQL bên dưới); cột details cho biết lệch ở nhóm / khóa nào.",
            "Tìm nguyên nhân ở dữ liệu nguồn hoặc logic biến đổi; báo người phối hợp nếu do nguồn.",
            "Sửa xong thì trigger lại full_pipeline_DAG (không cần xử lý lại khoảng ngày).",
            "Hướng dẫn: docs/07-xu-ly-su-co.md, docs/platform/runbook-xu-ly-lai.md",
        ]
    return [
        "Mở 'Log của task', tìm dòng ERROR / Traceback đầu tiên.",
        "Kiểm tra trạng thái dữ liệu (mục trên) trước khi chạy lại.",
        "Sửa nguyên nhân rồi Clear task, hoặc trigger lại full_pipeline_DAG.",
        "Hướng dẫn: docs/07-xu-ly-su-co.md",
    ]


def _check_sql(kind: ErrorKind, batch: str, target: str | None) -> str:
    """Câu SQL kiểm tra nhanh trên Superset SQL Lab (catalog iceberg của Trino)."""
    batch = batch.replace("'", "''")
    if kind is DQ_ERROR:
        sql = ("SELECT table_name, rule_code, check_name, expected_value, actual_value, details\n"
               "FROM iceberg.audit.dq_check_results\n"
               f"WHERE batch_code = '{batch}' AND status = 'FAIL'")
    else:
        sql = ("SELECT target_table, source_system, task_id, try_number, status, error_message\n"
               "FROM iceberg.audit.etl_run_log\n"
               f"WHERE batch_code = '{batch}' AND status = 'FAILED'")
    table = (target or "").split(" ")[0]  # vd "lakehouse.gold.fact_sales"
    if table.startswith("lakehouse.") and table.count(".") == 2:
        _, schema, name = table.split(".")
        sql += (";\n\n-- Snapshot gần nhất của bảng (dòng đầu = snapshot đang dùng)\n"
                f'SELECT snapshot_id, made_current_at FROM iceberg.{schema}."{name}$history"\n'
                "ORDER BY made_current_at DESC LIMIT 3")
    return sql


# =====================================================================
# 4. Thư dừng của full_pipeline_DAG
# =====================================================================

def notify_dag_failure(context) -> None:
    """Thư ngắn: lượt chạy dừng ở tầng nào. Chi tiết lỗi nằm ở thư của task hỏng (notify_task_failure).

    Vd tiêu đề: [Lakehouse][DỪNG] full_pipeline_DAG dừng ở tầng bronze
    """
    run = context["dag_run"]
    failed = [ti.task_id.removeprefix("run_") for ti in run.get_task_instances(state=TaskInstanceState.FAILED)]
    not_run = [ti.task_id.removeprefix("run_")
               for ti in run.get_task_instances(state=TaskInstanceState.UPSTREAM_FAILED)
               if ti.task_id.startswith("run_")]

    batch = _batch_of(run)
    if failed:
        layer = failed[0]
        who = RESPONSIBLE.get(layer, DEFAULT_RESPONSIBLE)
        stop_rows = [
            ("Dừng ở tầng", ", ".join(failed)),
            ("Tầng không chạy", ", ".join(not_run) or "—"),
            ("Chi tiết lỗi", "Thư riêng có tiêu đề [Lakehouse][LỖI ...] của DAG " + layer),
            ("DAG con", _link(f"{_base_url()}/dags/{layer}/grid?dag_run_id={quote(batch)}")),
        ]
    else:  # không có task lỗi: thường do quá dagrun_timeout
        layer, who = "", DEFAULT_RESPONSIBLE
        stop_rows = [("Lý do", f"{context.get('reason') or 'không rõ'} (thường do quá dagrun_timeout)")]

    body = (
        _section("Lượt chạy", _run_info(run, "FAILED"))
        + _section("Lượt chạy dừng", stop_rows)
        + _section("Phụ trách xử lý", [
            ("Mức độ", "HIGH"),
            ("Owner", who.owner),
            ("Người phối hợp", who.contact),
            ("Người điều phối", COORDINATOR),
            ("Trạng thái", INCIDENT_STATUS),
        ])
    )
    _send(f"[Lakehouse][DỪNG] {run.dag_id}" + (f" dừng ở tầng {layer}" if layer else ""), body)


# =====================================================================
# 5. Hàm phụ
# =====================================================================

def _batch_of(run) -> str:
    """Mã lô ghi trong audit (etl_run_log.batch_code, cột _batch_code của các bảng).

    Job Spark nhận --batch-code = run_id của DAG CON. full_pipeline_DAG kích hoạt DAG con bằng
    TriggerDagRunOperator cùng logical_date, không đặt run_id, nên run_id DAG con = manual__<logical_date>.
    Vd full_pipeline_DAG run manual__bo1_day_du, logical_date 2026-12-10 06:42:50 -> manual__2026-12-10T06:42:50+00:00
    """
    if run.dag_id == "full_pipeline_DAG":
        return DagRun.generate_run_id(DagRunType.MANUAL, run.logical_date)
    return run.run_id


def _run_info(run, status: str, with_times: bool = True) -> list[tuple[str, str]]:
    """DAG, Status, Run ID, Batch (+ giờ bắt đầu / kết thúc theo giờ VN cho thư lỗi)."""
    rows = [("DAG", run.dag_id), ("Status", status), ("Run ID", run.run_id), ("Batch", _batch_of(run))]
    if with_times and run.start_date:
        rows.append(("Bắt đầu", _vn_time(run.start_date)))
    if with_times and run.end_date:
        rows.append(("Kết thúc", _vn_time(run.end_date)))
    return rows


def _layer_of(dag_id: str, task_id: str) -> str:
    """Tầng của task: DAG bronze / silver / gold, hoặc tiền tố task trong DAG *_pipeline (vd silver_customers)."""
    if dag_id in LAYERS:
        return dag_id
    prefix = task_id.split("_")[0]
    return prefix if prefix in LAYERS else ""


def _job_target(task) -> str | None:
    """Bảng mà job Spark xử lý, đọc từ tham số --tables / --source của task.

    Vd bronze_ingestor --source csv --tables sales -> 'lakehouse.bronze.sales (nguồn csv)'
        gold_runner --tables fact_sales            -> 'lakehouse.gold.fact_sales'
    """
    args = [str(a) for a in getattr(task, "application_args", None) or []]
    if "--tables" not in args:
        return None
    table = args[args.index("--tables") + 1]
    app = str(getattr(task, "application", ""))
    layer = "bronze" if "ingestion" in app else "silver" if "transform" in app else "gold"
    source = f" (nguồn {args[args.index('--source') + 1]})" if "--source" in args else ""
    return f"lakehouse.{layer}.{table}{source}"


def _short_error(exception) -> str:
    """Lỗi ngắn gọn. Lỗi spark-submit chứa cả câu lệnh dài -> chỉ giữ mã thoát."""
    if exception is None:
        return "Không có thông tin lỗi (task bị ngắt từ bên ngoài, vd container bị dừng)"
    for error in (exception, exception.__cause__):  # lỗi DQ: mã thoát nằm ở lỗi gốc __cause__
        code = _exit_code(error) if error is not None else None
        if code is not None:
            return f"spark-submit thoát mã {code}: xem chi tiết trong log của task"
    text = f"{type(exception).__name__}: {exception}"
    return text if len(text) <= 500 else text[:500] + " ..."


def _vn_time(value) -> str:
    return pendulum.instance(value).in_timezone(TIMEZONE).format("HH:mm:ss DD/MM/YYYY") + " (giờ VN)"


def _base_url() -> str:
    from airflow.configuration import conf
    return conf.get("webserver", "base_url").rstrip("/")


def _link(url: str) -> "_Html":
    return _Html(f'<a href="{escape(url, quote=True)}">{escape(url)}</a>')


class _Html(str):
    """Chuỗi HTML đã an toàn, _section không escape lại."""


def _section(title: str, rows, numbered: bool = False) -> str:
    """Một khối tiêu đề + bảng 2 cột (hoặc danh sách đánh số). Mọi giá trị đều được escape trừ _Html."""
    def cell(value) -> str:
        return value if isinstance(value, _Html) else escape(str(value))

    if numbered:
        items = "".join(f"<li>{cell(r)}</li>" for r in rows)
        return f"<h3>{escape(title)}</h3><ol>{items}</ol>"
    trs = "".join(
        f'<tr><td style="padding:2px 12px 2px 0;color:#555;white-space:nowrap">{escape(k)}</td><td>{cell(v)}</td></tr>'
        for k, v in rows
    )
    return f"<h3>{escape(title)}</h3><table>{trs}</table>"


def _sql_block(sql: str) -> str:
    return ("<h3>Kiểm tra nhanh (Superset SQL Lab)</h3>"
            f'<pre style="background:#f4f4f4;padding:8px">{escape(sql)}</pre>')


def _send(subject: str, html: str) -> None:
    send_email(to=[os.environ["AIRFLOW_ALERT_EMAIL_TO"]], subject=subject,
               html_content=f'<div style="font-family:Arial,sans-serif;font-size:14px">{html}</div>')
