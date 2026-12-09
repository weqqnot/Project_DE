ARG SUPERSET_IMAGE=apache/superset:3.1.0
FROM ${SUPERSET_IMAGE}

USER root
RUN pip install --no-cache-dir "trino==0.340.0" "sqlalchemy-trino==0.5.0" "google-auth==2.45.0"
RUN sed -i 's/^gunicorn /exec gunicorn /' /usr/bin/run-server.sh \
 && grep -q '^exec gunicorn ' /usr/bin/run-server.sh
USER superset
