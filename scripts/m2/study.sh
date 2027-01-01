#!/usr/bin/env bash
# Disposable Ubuntu amd64 runner. No system or editable Python package.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
cd "$root"
out=$(mktemp -d)
export CARGO_TARGET_DIR="$out/target" CARGO_PROFILE_RELEASE_LTO=false
export CARGO_PROFILE_RELEASE_OPT_LEVEL=2 CARGO_INCREMENTAL=0
uv venv --python 3.11 "$out/build"
uv venv --python 3.11 "$out/run"
uv pip install --python "$out/build/bin/python" --only-binary :all: maturin==1.16.0
uv pip install --python "$out/run/bin/python" --only-binary :all: --no-deps -r scripts/m2/requirements.txt
py="$out/run/bin/python"
"$py" scripts/m2/test_compare.py
"$py" scripts/odbc_runtime_smoke.py
mkdir "$out/inputs"
{
    rustc -Vv
    dpkg-query -W unixodbc-dev odbc-postgresql
    lscpu | grep -E '^(Architecture|CPU\(s\)|Model name):'
    docker version --format '{{.Server.Version}}'
    sha256sum scripts/m2/{requirements.txt,compare.py,study.sh}
} > "$out/inputs/build.txt"
for variant in fork prepare upstream; do
    case "$variant" in
        fork) sha=52d98e9f339f20f10a5ad3c160e9504085c41c66 ;;
        prepare) sha=38f266178142d57ecdfcaf812c8d5cc48c5890b6 ;;
        upstream) sha=9d670fad3a41220224a6bfdc59f194c8a8b0a364 ;;
    esac
    git worktree add --detach "$out/$variant" "$sha"
    (
        cd "$out/$variant"
        printf '%s %s\n' "$variant" "$(git rev-parse HEAD)"
        sha256sum Cargo.lock connectorx-python/Cargo.lock
    ) >>"$out/inputs/build.txt"
    (
        cd "$out/$variant/connectorx-python"
        "$out/build/bin/maturin" build --locked --release --compatibility linux \
            -i "$py" --out "$out/$variant-wheel"
    )
    (
        cd "$out/$variant-wheel"
        sha256sum *.whl >> "$out/inputs/build.txt"
        unzip -Z1 ./*.whl > "$out/inputs/$variant-files.txt"
        unzip -p ./*.whl '*.dist-info/METADATA' | grep -E '^(Name|Version|License|Requires-Python):' >> "$out/inputs/build.txt"
        if grep -Ei '(libdb2|libsyb|libtds|\.pem$|\.env$|\.key$|\.dylib$|\.dll$)' "$out/inputs/$variant-files.txt"; then
            exit 1
        fi
        uv pip install --no-deps --no-index --target "$out/$variant-site" ./*.whl
        readelf -d "$out/$variant-site"/connectorx/*.so | grep NEEDED >> "$out/inputs/build.txt"
    )
done
cd "$out"
"$py" -I "$root/scripts/m2/compare.py" "$out/report"
cp -R inputs report/
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    echo "report=$out/report" >> "$GITHUB_OUTPUT"
fi
echo "Sanitized study at $out/report"
