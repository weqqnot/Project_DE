import os
from urllib.parse import quote

from superset.config import CeleryConfig

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY")

# SUPERSET_DB_PASSWORD không được chứa ký tự @ : / ? # (xem docs/02-cau-hinh-env.md)
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)

FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "ALERT_REPORTS": True,
    "ALERT_REPORT_WEBHOOK": True,
    "ALERTS_ATTACH_REPORTS": True,
}

# Broker Celery (service "redis") có mật khẩu; quote() để mật khẩu có ký tự đặc biệt vẫn ghép URL đúng
_REDIS_AUTH = f":{quote(os.environ['REDIS_PASSWORD'], safe='')}@" if os.environ.get("REDIS_PASSWORD") else ""


class ReportsCeleryConfig(CeleryConfig):
    broker_url = f"redis://{_REDIS_AUTH}redis:6379/0"
    result_backend = f"redis://{_REDIS_AUTH}redis:6379/1"


CELERY_CONFIG = ReportsCeleryConfig

SMTP_HOST = "mailpit"
SMTP_PORT = 1025
SMTP_STARTTLS = False
SMTP_SSL = False
SMTP_USER = ""
SMTP_PASSWORD = ""
SMTP_MAIL_FROM = "superset-demo@example.com"
ALERT_REPORTS_NOTIFICATION_DRY_RUN = False

WEBDRIVER_BASEURL = "http://superset:8088"
WEBDRIVER_BASEURL_USER_FRIENDLY = "http://localhost:8088"
