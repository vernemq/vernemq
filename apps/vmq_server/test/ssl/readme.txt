This directory contains certificates and keys required for SSL testing.
The CA key has password "password".

root-clean-crl.pem is an empty CRL issued by test-root-ca.crt.
root-revoked-crl.pem revokes test-signing-ca.crt, but not its client certificates.
Regenerate these two fixtures with: sh gen-root-crls.sh
The script uses a temporary CA database and leaves the existing CA databases alone.
The chain CRL tests bundle one root CRL with crl.pem (issued by the intermediate).
