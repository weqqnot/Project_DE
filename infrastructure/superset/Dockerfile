ARG SUPERSET_IMAGE=apache/superset:3.1.0
FROM ${SUPERSET_IMAGE}

# Driver Trino cho SQL Lab. Pin dung phien ban dang chay on dinh (12/2026) de moi lan build ra cung mot image;
# truoc day khong pin nen pip tu lay ban moi nhat.
USER root
# google-auth: goi shillelagh co san trong image dang ky dialect gsheets nhung thieu phu thuoc nay -> moi lan Superset
# liet ke driver (trang Database, SQL Lab) in "Unable to load SQLAlchemy dialect ...: No module named 'google'".
# Pin 2.45.0: ban moi nhat chua in FutureWarning "Python 3.9 past its end of life" (2.47+ in canh bao nay).
# Loai ket noi Google Sheets van bi chan trong superset_config.py (DBS_AVAILABLE_DENYLIST).
# Rollback: bo "google-auth==2.45.0" khoi dong duoi, build lai.
RUN pip install --no-cache-dir "trino==0.340.0" "sqlalchemy-trino==0.5.0" "google-auth==2.45.0"
# run-server.sh cua image goi gunicorn KHONG co exec -> PID 1 la bash, bo qua SIGTERM -> moi lan dung bi SIGKILL
# (exit 137, request dang xu ly bi cat). Them exec de gunicorn la PID 1 va tat em. grep: neu image doi script thi build bao loi.
# Rollback: xoa lenh RUN nay.
RUN sed -i 's/^gunicorn /exec gunicorn /' /usr/bin/run-server.sh \
 && grep -q '^exec gunicorn ' /usr/bin/run-server.sh
USER superset
