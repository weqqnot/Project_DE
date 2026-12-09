# Image Oracle nguon = gvenzl/oracle-xe:21-slim + tra lai quyen chuan cua bo cai Oracle cho oradism.
# Bo cai Oracle (root.sh) dat oradism la setuid ROOT de VKTM/LGWR nang duoc do uu tien; image gvenzl
# bo qua root.sh nen oradism thuoc user oracle -> alert log co "ORA-00800 [Set Priority Failed]"
# va trace ghi "Verify: SETUID is set on ORADISM". Can kem cap_add SYS_NICE trong docker-compose.yml.
# Rollback: trong docker-compose.yml dung lai `image: gvenzl/oracle-xe:21-slim`, bo `build`.
FROM gvenzl/oracle-xe:21-slim
USER root
RUN chown root:oinstall "${ORACLE_HOME}/bin/oradism" \
 && chmod 4750 "${ORACLE_HOME}/bin/oradism"
USER oracle
