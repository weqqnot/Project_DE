#!/bin/sh
set -eu
umask 077

cd /work
mkdir -p files

if [ ! -e files/shared_secret ]; then
    openssl rand -hex 64 > files/shared_secret
fi

if [ ! -e files/tls/trino.pem ]; then
    mkdir -p files/tls
    cd files/tls

    openssl req -x509 -newkey rsa:2048 -noenc -sha256 -days 366 \
        -subj '/CN=Project DE Trino Lab CA' \
        -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' \
        -addext 'keyUsage=critical,keyCertSign,cRLSign' \
        -keyout ca.key -out ca.crt

    openssl req -new -newkey rsa:2048 -noenc -subj '/CN=localhost' \
        -keyout trino.key -out trino.csr

    printf '%s\n' \
        'basicConstraints=critical,CA:FALSE' \
        'keyUsage=critical,digitalSignature,keyEncipherment' \
        'extendedKeyUsage=serverAuth' \
        'subjectAltName=DNS:localhost,DNS:trino' > server.ext

    openssl x509 -req -in trino.csr -CA ca.crt -CAkey ca.key \
        -sha256 -days 365 -extfile server.ext -out trino.crt

    cat trino.crt trino.key > trino.pem
    rm -f ca.key trino.key trino.csr trino.crt server.ext ca.srl

    cd /work
fi

mkdir -p public
chmod 755 public
cp files/tls/ca.crt public/ca.crt
chmod 644 public/ca.crt

password_file=files/password.db
touch "$password_file"

for username in hocvien superset_service airflow_service; do
    case "$username" in
        hocvien)          password="$TRINO_HOCVIEN_PASSWORD" ;;
        superset_service) password="$TRINO_SUPERSET_PASSWORD" ;;
        airflow_service)  password="$TRINO_AIRFLOW_PASSWORD" ;;
    esac

    if grep -q "^$username:" "$password_file"; then
        echo "Tai khoan Trino $username da co, bo qua"
    else
        echo "$password" | htpasswd -i -B -C 10 "$password_file" "$username"
        echo "Da tao tai khoan Trino $username"
    fi
done

chown -R 1000:1000 files

echo "Xac thuc Trino da san sang"
