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

<<<<<<< HEAD
# Luong 3: Celery + Redis cho Superset Alerts & Reports
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = os.environ.get("REDIS_PORT", "6379")


class CeleryConfig:
    broker_url = f"redis://{REDIS_HOST}:{REDIS_PORT}/0"
    imports = ("superset.sql_lab", "superset.tasks.scheduler")
    result_backend = f"redis://{REDIS_HOST}:{REDIS_PORT}/1"
    worker_prefetch_multiplier = 1
    task_acks_late = False
    beat_schedule = {
        "reports.scheduler": {
            "task": "reports.scheduler",
            "schedule": crontab(minute="*", hour="*"),
        },
        "reports.prune_log": {
            "task": "reports.prune_log",
            "schedule": crontab(minute=0, hour=0),
        },
    }


CELERY_CONFIG = CeleryConfig

# SMTP qua Mailpit (http://localhost:8025)
SMTP_HOST = os.environ.get("SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "1025"))
SMTP_STARTTLS = False
SMTP_SSL = False
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_MAIL_FROM = os.environ.get("SMTP_MAIL_FROM", "superset-alerts@lakehouse.local")

ALERT_REPORTS_NOTIFICATION_DRY_RUN = False
WEBDRIVER_BASEURL = "http://superset:8088/"
WEBDRIVER_BASEURL_USER_FRIENDLY = "http://localhost:8088/"
=======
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
>>>>>>> 0766ed093b406335c38e3ef3a7928a462dd7a84e
