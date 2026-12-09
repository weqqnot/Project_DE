"""Compatibility entry point cho Data Quality dashboard.

Có thể chạy riêng bằng:
    python -X utf8 -m monitoring.dq_dashboard

Hoặc chạy từ điểm setup chung:
    python -X utf8 -m monitoring.superset_dashboard_setup dq
"""

from monitoring.superset_dashboard_setup import (
    SupersetClient,
    get_superset_base_url,
    load_env,
    setup_dq_dashboard,
)


def main() -> None:
    env = load_env()
    client = SupersetClient(
        get_superset_base_url(env),
        env["SUPERSET_ADMIN_USER"],
        env["SUPERSET_ADMIN_PASSWORD"],
    )
    setup_dq_dashboard(client)


if __name__ == "__main__":
    main()
