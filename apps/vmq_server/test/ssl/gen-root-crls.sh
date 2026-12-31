#!/bin/sh
# Regenerate only the root CRL fixtures, without modifying the existing CA DB.
# Uses test-only keys already checked into this directory.
set -eu
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -f "$work/index.txt" "$work/index.txt.attr" "$work/index.txt.old" "$work/ca.cnf"; rmdir "$work"' EXIT
touch "$work/index.txt"
cat > "$work/ca.cnf" <<EOF
[ ca ]
default_ca = root
[ root ]
database = $work/index.txt
certificate = test-root-ca.crt
private_key = test-root-ca.key
default_md = sha256
default_crl_days = 30000
EOF
openssl ca -batch -config "$work/ca.cnf" -gencrl -out root-clean-crl.pem
openssl ca -batch -config "$work/ca.cnf" -revoke test-signing-ca.crt
openssl ca -batch -config "$work/ca.cnf" -gencrl -out root-revoked-crl.pem
