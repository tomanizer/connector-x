#!/usr/bin/env bash
# Only for an approved, disposable GitHub Linux runner. Never archive these files.
set -euo pipefail
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
test "${RUNNER_OS:-}" = Linux
test "${RUNNER_ARCH:-}" = X64
df -h /
test "$(df -Pk / | awk 'NR==2 {print $4}')" -ge 16000000
image="icr.io/db2_community/db2@sha256:c59268135d4d120f4a39f0a577f48f0acd199d8dbe89c95c45b290ac41f0fd8b"
docker pull --platform linux/amd64 "$image"
docker tag "$image" icr.io/db2_community/db2:latest
docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' "$image"

# The standalone CLI archive only supplies libdb2.so. Use the matching
# full client and its resources in the original installation layout.
root=/opt/ibm/db2/V12.1
test ! -e "$root"
cid=$(docker create "$image")
trap 'docker rm -v "$cid" >/dev/null' EXIT
sudo mkdir -p /opt/ibm/db2
sudo docker cp "$cid:$root" /opt/ibm/db2/
# This is a full installation. Preserve the matching registry and
# initialise a client instance, distinct from the database container.
test ! -e /var/db2
sudo docker cp "$cid:/var/db2" /var/db2
sudo useradd --create-home --shell /bin/bash cxcli
sudo "$root/instance/db2icrt" -s client cxcli
echo "DB2INSTANCE=cxcli" >> "$GITHUB_ENV"
sudo -iu cxcli bash -c '. "$HOME/sqllib/db2profile" && db2level'
driver="$root/lib64/libdb2o.so"
test -f "$driver"
echo "92e8af9ed3aebee30fff4e048ad61931bc1eb9b37f54a67c669868b7cf6d0255  $driver" | sha256sum --check
sha256sum "$driver"
export LD_LIBRARY_PATH="$root/lib64:$root/lib64/icc${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
echo "LD_LIBRARY_PATH=$LD_LIBRARY_PATH" >> "$GITHUB_ENV"
ldd "$driver" | tee "$RUNNER_TEMP/cli-libraries"
if grep -q 'not found' "$RUNNER_TEMP/cli-libraries"; then exit 1; fi
printf '[IBM DB2 ODBC DRIVER]\nDescription=IBM Db2 CLI\nDriver=%s\nDontDlClose=1\n' "$driver" | sudo tee -a /etc/odbcinst.ini
odbcinst -q -d -n "IBM DB2 ODBC DRIVER"
odbcinst -j | grep -E 'SQLLEN Size.*8$'
