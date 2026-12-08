"""Thu thập trạng thái (Healthy/Unhealthy) và tài nguyên (CPU, RAM, Disk) của các container Docker.

Đặc điểm thiết kế để chạy được trên mọi máy local:
    - Đọc trạng thái và thống kê trực tiếp từ Docker Engine API.
    - Tự động tạo bảng `ops.docker_container_metrics` nếu chưa có.
    - Đẩy dữ liệu vào PostgreSQL thông qua `docker exec -i postgres psql` (không cần cài thêm thư viện).

Cách chạy (tại thư mục gốc dự án):
    python monitoring/collect_docker.py
"""

import os
import subprocess
from datetime import datetime, timezone

import docker

COMPOSE_PROJECT = os.environ.get("DOCKER_COMPOSE_PROJECT", "lakehouse")
NON_SERVICE_CONTAINERS = {
    "airflow-init",
    "airflow-log-cleanup",
    "minio-init",
    "superset-init",
}


def _parse_health(state: dict) -> str:
    """Đọc trạng thái Healthcheck do Docker Engine trả về."""
    status = (state.get("Status") or "").lower()
    if status in ("exited", "dead"):
        return "UNHEALTHY"
    if status != "running":
        return "UNKNOWN"

    health = state.get("Health")
    if not health:
        return "UNKNOWN"

    health_status = (health.get("Status") or "").upper()
    if health_status in ("HEALTHY", "UNHEALTHY", "STARTING"):
        return health_status
    return "UNKNOWN"


def _stats_to_metrics(stats: dict) -> tuple[float, float, float, float]:
    """Chuyển số liệu thô Docker Engine thành CPU %, RAM MB/%, RAM limit MB."""
    cpu_stats = stats.get("cpu_stats") or {}
    precpu_stats = stats.get("precpu_stats") or {}
    cpu_usage = cpu_stats.get("cpu_usage") or {}
    previous_cpu_usage = precpu_stats.get("cpu_usage") or {}
    cpu_delta = cpu_usage.get("total_usage", 0) - previous_cpu_usage.get("total_usage", 0)
    system_delta = cpu_stats.get("system_cpu_usage", 0) - precpu_stats.get("system_cpu_usage", 0)
    online_cpus = cpu_stats.get("online_cpus") or len(cpu_usage.get("percpu_usage") or []) or 1
    cpu_pct = round(cpu_delta / system_delta * online_cpus * 100, 2) if system_delta > 0 else 0.0

    memory_stats = stats.get("memory_stats") or {}
    memory_usage = memory_stats.get("usage", 0)
    memory_cache = (memory_stats.get("stats") or {}).get(
        "inactive_file",
        (memory_stats.get("stats") or {}).get("cache", 0),
    )
    memory_used = max(memory_usage - memory_cache, 0)
    memory_limit = memory_stats.get("limit", 0)
    mem_used_mb = round(memory_used / (1024 * 1024), 2)
    mem_limit_mb = round(memory_limit / (1024 * 1024), 2)
    mem_pct = round(memory_used / memory_limit * 100, 2) if memory_limit > 0 else 0.0
    return cpu_pct, mem_used_mb, mem_limit_mb, mem_pct


def _sql_str(val: str | None) -> str:
    """Escape dấu nháy đơn để chèn chuỗi an toàn vào câu SQL."""
    if val is None:
        return "NULL"
    return "'" + str(val).replace("'", "''") + "'"


def collect_and_save() -> None:
    """Lấy metrics qua Docker Engine API rồi lưu vào `ops.docker_container_metrics`."""
    now_iso = datetime.now(timezone.utc).isoformat()

    # 1. Đọc trạng thái, healthcheck, dung lượng ghi và metrics từ Docker Engine API.
    containers: dict[str, dict] = {}
    client = docker.from_env()
    try:
        client.ping()
        project_containers = client.api.containers(
            all=True,
            size=True,
            filters={"label": f"com.docker.compose.project={COMPOSE_PROJECT}"},
        )
        for item in project_containers:
            labels = item.get("Labels") or {}
            service = labels.get("com.docker.compose.service", "")
            if not service or service in NON_SERVICE_CONTAINERS:
                continue

            container_id = item["Id"]
            details = client.api.inspect_container(container_id)
            state = details.get("State") or {}
            name = (details.get("Name") or (item.get("Names") or [service])[0]).lstrip("/")
            cpu_pct = mem_used_mb = mem_limit_mb = mem_pct = 0.0
            if state.get("Status") == "running":
                stats = client.api.stats(container_id, stream=False)
                cpu_pct, mem_used_mb, mem_limit_mb, mem_pct = _stats_to_metrics(stats)

            containers[name] = {
                "image": (details.get("Config") or {}).get("Image", ""),
                "status": state.get("Status", "unknown"),
                "health": _parse_health(state),
                "cpu_pct": cpu_pct,
                "mem_used_mb": mem_used_mb,
                "mem_limit_mb": mem_limit_mb,
                "mem_pct": mem_pct,
                "disk_size_mb": round((item.get("SizeRw") or 0) / (1024 * 1024), 2),
            }
    finally:
        client.close()

    if not containers:
        raise RuntimeError(
            f"Không tìm thấy container service nào thuộc Docker Compose project '{COMPOSE_PROJECT}'."
        )

    # 2. Tạo bảng nếu chưa có và INSERT vào PostgreSQL (DB `airflow`, schema `ops`)
    values_sql = []
    for name, info in sorted(containers.items()):
        values_sql.append(
            f"({_sql_str(now_iso)}, {_sql_str(name)}, {_sql_str(info['image'])}, "
            f"{_sql_str(info['status'])}, {_sql_str(info['health'])}, "
            f"{info['cpu_pct']}, {info['mem_used_mb']}, {info['mem_limit_mb']}, "
            f"{info['mem_pct']}, {info['disk_size_mb']})"
        )

    values_block = ",\n".join(values_sql)
    sql = f"""
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.docker_container_metrics (
    collected_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    container_name      VARCHAR(100) NOT NULL,
    image               VARCHAR(200),
    container_status    VARCHAR(100),
    health_status       VARCHAR(20)  NOT NULL,
    cpu_pct             DOUBLE PRECISION NOT NULL DEFAULT 0,
    mem_used_mb         DOUBLE PRECISION NOT NULL DEFAULT 0,
    mem_limit_mb        DOUBLE PRECISION NOT NULL DEFAULT 0,
    mem_pct             DOUBLE PRECISION NOT NULL DEFAULT 0,
    disk_size_mb        DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (collected_at, container_name)
);
GRANT USAGE ON SCHEMA ops TO airflow;
GRANT ALL PRIVILEGES ON ops.docker_container_metrics TO airflow;

INSERT INTO ops.docker_container_metrics (
    collected_at, container_name, image, container_status, health_status,
    cpu_pct, mem_used_mb, mem_limit_mb, mem_pct, disk_size_mb
) VALUES
{values_block};
"""

    proc = subprocess.run(
        ["docker", "exec", "-i", "postgres", "bash", "-c", 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d airflow'],
        input=sql,
        text=True,
        encoding="utf-8",
        capture_output=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Lỗi khi lưu vào PostgreSQL: {proc.stderr}")

    print(f"Đã thu thập & lưu trạng thái/tài nguyên của {len(containers)} container Docker vào ops.docker_container_metrics.")


if __name__ == "__main__":
    collect_and_save()
