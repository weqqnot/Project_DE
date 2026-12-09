import os
from superset.config import CeleryConfig

from celery.schedules import crontab

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY")

# SUPERSET_DB_PASSWORD khong duoc chua ky tu @ : / ? # (Superset/Alembic tu ghep lai URI, xem README muc 2)
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)

FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "ALERT_REPORTS": True,
    "ALERT_REPORT_WEBHOOK": True,
    "ALERTS_ATTACH_REPORTS": True,
}

# Broker Celery (service "redis", image Valkey) bat buoc mat khau REDIS_PASSWORD tu .env (docker-compose.yml).
# quote(): mat khau co ky tu dac biet van ghep URL dung. Thieu bien -> ket noi khong mat khau nhu truoc.
from urllib.parse import quote

_REDIS_AUTH = f":{quote(os.environ['REDIS_PASSWORD'], safe='')}@" if os.environ.get("REDIS_PASSWORD") else ""


class ReportsCeleryConfig(CeleryConfig):
    broker_url = f"redis://{_REDIS_AUTH}redis:6379/0"
    result_backend = f"redis://{_REDIS_AUTH}redis:6379/1"


CELERY_CONFIG = ReportsCeleryConfig

# Bo dem gioi han tan suat dang nhap (flask-limiter) luu tren Valkey thay vi RAM tung tien trinh:
# het canh bao "Using the in-memory storage for tracking rate limits" va cac worker dung chung 1 bo dem.
# DB 2 (0, 1 da dung cho Celery). Rollback: xoa dong nay.
RATELIMIT_STORAGE_URI = f"redis://{_REDIS_AUTH}redis:6379/2"

# Khong cho tao ket noi Google Sheets (ket noi ra Internet, du an khong dung). Driver gsheets van nap duoc
# (google-auth trong Dockerfile) de Superset khong in canh bao khi liet ke driver. Rollback: xoa dong nay.
DBS_AVAILABLE_DENYLIST = {"gsheets": {"apsw"}}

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
