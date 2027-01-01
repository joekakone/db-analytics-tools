#!/bin/sh
# Install the Microsoft ODBC Driver 18 for SQL Server (and mssql-tools18) on Alpine Linux.
# The packages are downloaded from Microsoft and installed only if their GPG signature is valid.
# Source: https://learn.microsoft.com/en-us/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server
set -eu

VERSION="18.6.2.1-1"
ODBC_URL="https://download.microsoft.com/download/0b3d5518-b4a7-4a2b-afc7-7ee9e967f93c"
TOOLS_URL="https://download.microsoft.com/download/cad0d30f-b9b1-4765-a011-81d8a66c8b8d"

case "$(uname -m)" in
    x86_64) architecture="amd64" ;;
    aarch64 | arm64) architecture="arm64" ;;
    *)
        echo "Alpine architecture $(uname -m) is not supported by the Microsoft ODBC driver." >&2
        exit 1
        ;;
esac

workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT
cd "$workdir"

odbc="msodbcsql18_${VERSION}_${architecture}"
tools="mssql-tools18_${VERSION}_${architecture}"

# Download the packages and their signatures
curl -fsSLO "${ODBC_URL}/${odbc}.apk"
curl -fsSLO "${ODBC_URL}/${odbc}.sig"
curl -fsSLO "${TOOLS_URL}/${tools}.apk"
curl -fsSLO "${TOOLS_URL}/${tools}.sig"

# Verify the signatures with Microsoft's key: the script stops here if either check fails
export GNUPGHOME="$workdir/gnupg"
mkdir -m 700 "$GNUPGHOME"
curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --batch --import -
gpg --batch --verify "${odbc}.sig" "${odbc}.apk"
gpg --batch --verify "${tools}.sig" "${tools}.apk"

# The packages are not signed with an Alpine key: --allow-untrusted is safe only after the GPG checks above
apk add --no-cache --allow-untrusted "${odbc}.apk" "${tools}.apk"
