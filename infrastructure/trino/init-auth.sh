#!/bin/sh
set -eu
umask 077

# /work is the local, Git-ignored .auth directory.
cd /work
mkdir -p files

if [ ! -e trino.env ]; then
    shared_secret=$(openssl rand -hex 64)
    printf 'TRINO_INTERNAL_SHARED_SECRET=%s\n' "$shared_secret" > trino.env
fi

if [ ! -d files/tls ]; then
    # Keep the CA signing key and intermediate files out of the host mount.
    work_dir=$(mktemp -d)
    staged_tls=$(mktemp -d files/.tls.XXXXXX)
    trap 'rm -rf "$work_dir" "$staged_tls"' EXIT

    openssl req -x509 -newkey rsa:2048 -noenc -sha256 -days 366 \
        -subj '/CN=Project DE Trino Lab CA' \
        -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' \
        -addext 'keyUsage=critical,keyCertSign,cRLSign' \
        -keyout "$work_dir/ca.key" -out "$staged_tls/ca.crt"
    openssl req -new -newkey rsa:2048 -noenc -subj '/CN=localhost' \
        -keyout "$work_dir/trino.key" -out "$work_dir/trino.csr"
    cat > "$work_dir/server.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,DNS:trino
EOF
    openssl x509 -req -in "$work_dir/trino.csr" -CA "$staged_tls/ca.crt" \
        -CAkey "$work_dir/ca.key" -sha256 -days 365 -extfile "$work_dir/server.ext" \
        -out "$work_dir/trino.crt"
    cat "$work_dir/trino.crt" "$work_dir/trino.key" > "$staged_tls/trino.pem"
    mv -T "$staged_tls" files/tls
fi

# Publish only the public CA certificate for clients in other containers (Airflow mounts .auth/public).
mkdir -p public
# umask 077 o tren lam public/ thanh 700 -> Airflow (uid 50000) khong doc duoc CA.
# public/ chi chua CA cong khai nen mo 755; khoa rieng van nam trong files/ (700).
chmod 755 public
cp files/tls/ca.crt public/ca.crt
chmod 644 public/ca.crt

# Create the file if needed and preserve any existing password hashes.
password_file=files/password.db
touch "$password_file"

for username in "$@"; do
    if cut -d: -f1 "$password_file" | grep -Fxq -- "$username"; then
        printf 'Existing Trino account: %s\n' "$username"
        continue
    fi

    printf 'Choose a password for Trino account %s.\n' "$username"
    htpasswd -B -C 10 "$password_file" "$username"
done

printf '%s\n' 'Trino authentication files are ready.'
