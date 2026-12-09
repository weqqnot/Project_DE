ARG SUPERSET_IMAGE=apache/superset:3.1.0
FROM ${SUPERSET_IMAGE}

USER root
# Driver Trino cho SQL Lab (image gốc không có), pin phiên bản để build ổn định
RUN pip install --no-cache-dir "trino==0.340.0" "sqlalchemy-trino==0.5.0"
# Thêm exec trước gunicorn để nó là PID 1 và tắt êm khi nhận SIGTERM; grep để build báo lỗi nếu image đổi script
RUN sed -i 's/^gunicorn /exec gunicorn /' /usr/bin/run-server.sh \
 && grep -q '^exec gunicorn ' /usr/bin/run-server.sh
USER superset
