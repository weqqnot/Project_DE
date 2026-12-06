ARG SUPERSET_IMAGE=apache/superset:3.1.0
FROM ${SUPERSET_IMAGE}

# Driver Trino cho SQL Lab. Pin dung phien ban dang chay on dinh (12/2026) de moi lan build ra cung mot image;
# truoc day khong pin nen pip tu lay ban moi nhat.
USER root
RUN pip install --no-cache-dir "trino==0.340.0" "sqlalchemy-trino==0.5.0"
USER superset
