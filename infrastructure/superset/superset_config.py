import os
from superset.config import CeleryConfig

from celery.schedules import crontab

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY")

# DATABASE_PASSWORD phai la gia tri da url-encode san (xem SUPERSET_DB_PASSWORD_URLENC trong .env)
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://"
    f"{os.environ.get('DATABASE_USER')}:{os.environ.get('DATABASE_PASSWORD')}"
    f"@{os.environ.get('DATABASE_HOST')}:{os.environ.get('DATABASE_PORT')}"
    f"/{os.environ.get('DATABASE_DB')}"
)

FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "ALERT_REPORTS": True,
    "ALERT_REPORT_WEBHOOK": True,
    "ALERTS_ATTACH_REPORTS": True,
}

class ReportsCeleryConfig(CeleryConfig):
    broker_url = "redis://redis:6379/0"
    result_backend = "redis://redis:6379/1"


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
