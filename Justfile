set dotenv-load := true

# Build the connectorx crate in release mode with all features
build-release:
    cargo build --release --features all

# Build the connectorx crate in debug mode with all features
build-debug:
    cargo build --features all

# Build the C++ bindings (connectorx-cpp) in debug mode
build-cpp +ARGS="":
    cd connectorx-cpp && cargo build {{ARGS}}

# Build the C++ bindings (connectorx-cpp) in release mode
build-cpp-release +ARGS="":
    cd connectorx-cpp && cargo build --release {{ARGS}}

# Run all Rust tests with all features (needs the databases from .env)
test +ARGS="":
    cargo test --features all {{ARGS}} -- --nocapture

# Run the Rust unit and per-source integration tests as CI does (needs Docker)
test-ci:
    cargo test --lib --features all
    cargo test --lib --features src_mssql_tiberius,src_mssql_tds -- sources::mssql
    cargo test --features src_postgres --features dst_arrow --test test_postgres
    cargo test --features src_postgres --features src_dummy --features dst_polars --test test_polars
    cargo test --features src_mssql_tiberius --features dst_arrow --test test_mssql
    cargo test --features src_mssql_tiberius --features dst_arrow --test test_mssql_types
    cargo test --features src_mssql_tds --features dst_arrow --test test_mssql
    cargo test --features src_mssql_tds --features dst_arrow --test test_mssql_types
    cargo test --features src_mssql_tiberius,src_mssql_tds,dst_arrow --test test_mssql_runtime_switch
    cargo test --features src_postgres --features src_dummy --features dst_arrow --test test_arrow
    cargo test --features src_dummy --features dst_arrow --test test_arrow_stream
    cargo test --features src_csv --features dst_arrow --test test_csv
    cargo test --features src_mysql --features dst_arrow --test test_mysql
    cargo test --features src_clickhouse --features dst_arrow --test test_clickhouse
    cargo test --features src_trino --features dst_arrow --test test_trino

# Coverage is split into a unit and an integration report so each shows up
# separately in Codecov. Both stay under cargo-llvm-cov's instrumented build
# the whole time (only --profraw-only is cleaned between runs, never the
# compiled artifacts), so this is still a single compile overall.
# Rust unit-test coverage to lcov-unit.info (CI; no databases needed)
coverage-unit:
    cargo llvm-cov clean --workspace --profraw-only
    cargo llvm-cov --no-report --lib --features all
    cargo llvm-cov --no-report --lib --features src_mssql_tiberius,src_mssql_tds -- sources::mssql
    cargo llvm-cov --no-report --lib --features src_mssql_tiberius -- sources::mssql
    cargo llvm-cov report --lcov --output-path lcov-unit.info

# Removes any testcontainers-managed container/image left behind by the
# just-finished test invocation, so disk usage stays at "one DB's footprint"
# instead of stacking across postgres/polars/mssql within the same job.
# Remove containers and images left behind by testcontainers
_reap-test-containers:
    docker rm -f $(docker ps -aq --filter "label=org.testcontainers.managed-by=testcontainers") 2>/dev/null || true
    docker image prune -af

# Rust integration-test coverage to lcov-integration.info (CI; needs Docker)
coverage-integration:
    cargo llvm-cov clean --workspace --profraw-only
    cargo llvm-cov --no-report --features src_postgres --features dst_arrow --test test_postgres
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_postgres --features src_dummy --features dst_polars --test test_polars
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_mssql_tiberius --features dst_arrow --test test_mssql
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_mssql_tiberius --features dst_arrow --test test_mssql_types
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_mssql_tds --features dst_arrow --test test_mssql
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_mssql_tds --features dst_arrow --test test_mssql_types
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_mssql_tiberius,src_mssql_tds,dst_arrow --test test_mssql_runtime_switch
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_postgres --features src_dummy --features dst_arrow --test test_arrow
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_dummy --features dst_arrow --test test_arrow_stream
    cargo llvm-cov --no-report --features src_csv --features dst_arrow --test test_csv
    cargo llvm-cov --no-report --features src_mysql --features dst_arrow --test test_mysql
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_clickhouse --features dst_arrow --test test_clickhouse
    just _reap-test-containers
    cargo llvm-cov --no-report --features src_trino --features dst_arrow --test test_trino
    just _reap-test-containers
    cargo llvm-cov report --lcov --output-path lcov-integration.info

# Check that each source/destination feature compiles on its own without warnings (CI)
test-feature-gate:
    cargo clippy --features src_postgres -- -D warnings
    cargo clippy --features src_mysql -- -D warnings
    cargo clippy --features src_mssql_tiberius -- -D warnings
    cargo clippy --features src_mssql_tds -- -D warnings
    cargo clippy --features src_sqlite -- -D warnings
    cargo clippy --features src_oracle -- -D warnings
    cargo clippy --features src_trino -- -D warnings
    cargo clippy --features src_clickhouse -- -D warnings
    cargo clippy --features dst_arrow -- -D warnings
    cargo c --features all --test test_mssql

# Remove Rust build artifacts and the built Python extension
cleanup:
    cargo clean
    cd connectorx-python && cargo clean
    rm connectorx-python/connectorx/connectorx*.so

# Install the Python dev dependencies with uv
bootstrap-python:
    cd connectorx-python && uv sync

# Build the federated-query rewriter jar (needs ACCIO_PATH and Maven)
setup-java:
    cd $ACCIO_PATH/rewriter && mvn package -Dmaven.test.skip=true
    cp -f $ACCIO_PATH/rewriter/target/accio-rewriter-1.0-SNAPSHOT-jar-with-dependencies.jar connectorx-python/connectorx/dependencies/federated-rewriter.jar

# Build the Python extension in release mode into the uv environment
setup-python:
    cd connectorx-python && uv run maturin develop --uv --release --locked

# Build the Python extension, then run the Python tests (pytest options allowed)
test-python +opts="": setup-python
    cd connectorx-python && uv run pytest connectorx/tests -v -s {{opts}}

# Run the Python tests without rebuilding the extension
test-python-s +opts="":
    cd connectorx-python && uv run pytest connectorx/tests -v -s {{opts}}

# Load test data into the Postgres, SQLite and MySQL databases from .env
seed-db:
    #!/bin/bash
    psql $POSTGRES_URL -f scripts/postgres.sql
    sqlite3 ${SQLITE_URL#sqlite://} < scripts/sqlite.sql
    mysql --protocol tcp -h$MYSQL_HOST -P$MYSQL_PORT -u$MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DB < scripts/mysql.sql

# Load test data into the databases CI does not use (MSSQL, Redshift, Oracle, MariaDB, Trino, ClickHouse)
seed-db-more:
    mssql-cli -S$MSSQL_HOST -U$MSSQL_USER -P$MSSQL_PASSWORD -d$MSSQL_DB -i scripts/mssql.sql
    psql $REDSHIFT_URL -f scripts/redshift.sql
    ORACLE_URL_SCRIPT=`echo ${ORACLE_URL#oracle://} | sed "s/:/\//"`
    cat scripts/oracle.sql | sqlplus $ORACLE_URL_SCRIPT
    mysql --protocol tcp -h$MARIADB_HOST -P$MARIADB_PORT -u$MARIADB_USER -p$MARIADB_PASSWORD $MARIADB_DB < scripts/mysql.sql
    trino $TRINO_URL --catalog=$TRINO_CATALOG < scripts/trino.sql
    clickhouse-client -h $CLICKHOUSE_HOST --port $CLICKHOUSE_PORT -u $CLICKHOUSE_USER --password $CLICKHOUSE_PASSWORD -d $CLICKHOUSE_DB < scripts/clickhouse.sql

# benches

# Build the Python extension, then run benchmarks/tpch-<name>.py
python-tpch name +ARGS="": setup-python
    #!/bin/bash
    export PYTHONPATH=$PWD/connectorx-python
    cd connectorx-python && \
    uv run python ../benchmarks/tpch-{{name}}.py {{ARGS}}

# Run benchmarks/tpch-<name>.py without rebuilding the extension
python-tpch-ext name +ARGS="":
    cd connectorx-python && uv run python ../benchmarks/tpch-{{name}}.py {{ARGS}}

# Build the Python extension, then run benchmarks/ddos-<name>.py
python-ddos name +ARGS="": setup-python
    #!/bin/bash
    export PYTHONPATH=$PWD/connectorx-python
    cd connectorx-python && \
    uv run python ../benchmarks/ddos-{{name}}.py {{ARGS}}

# Run benchmarks/ddos-<name>.py without rebuilding the extension
python-ddos-ext name +ARGS="":
    cd connectorx-python && uv run python ../benchmarks/ddos-{{name}}.py {{ARGS}}


# Open an IPython shell in the Python dev environment
python-shell:
    cd connectorx-python && \
    uv run ipython

# Build the Python extension and write benchmark results to benchmark.json
benchmark-report: setup-python
    cd connectorx-python && \
    uv run pytest connectorx/tests/benchmarks.py --benchmark-json ../benchmark.json

# releases

# Build a release Python wheel
build-python-wheel:
    cd connectorx-python && maturin build --release -i python

# Build a release Python wheel with federated queries enabled
build-python-wheel-fed:
    # need to get the j4rs dependency first
    cd connectorx-python && maturin build --release -i python
    # copy files
    cp -rf connectorx-python/target/release/jassets connectorx-python/connectorx/dependencies
    # build final wheel
    cd connectorx-python && maturin build --release -i python


odbc-driver-comparison +ARGS="":
    python3 scripts/odbc_driver_comparison.py {{ARGS}}

odbc-driver-comparison-container +ARGS="":
    #!/usr/bin/env bash
    set -euo pipefail
    HOST_UID="$(id -u)" HOST_GID="$(id -g)" \
        docker compose -f docker-compose.odbc-driver-comparison.yml run --rm --build benchmark benchmark {{ARGS}}

odbc-driver-comparison-container-smoke:
    #!/usr/bin/env bash
    set -euo pipefail
    HOST_UID="$(id -u)" HOST_GID="$(id -g)" \
        docker compose -f docker-compose.odbc-driver-comparison.yml run --rm --build benchmark smoke

bench-sybase-odbc:
    cargo bench -p connectorx --features "src_sybase dst_arrow" --bench sybase_odbc

bench-db2-odbc:
    cargo bench -p connectorx --features "src_db2 dst_arrow" --bench db2_odbc

bench-odbc:
    cargo bench -p connectorx --no-default-features --features "src_odbc dst_arrow fptr" --bench odbc

test-odbc-live target="all":
    #!/usr/bin/env bash
    set -euo pipefail
    run_cargo_test() {
        local features="$1"
        local test_name="$2"
        local coverage_msg="$3"
        shift 3
        echo "ODBC_COVERAGE: $coverage_msg"
        cargo test -p connectorx --no-default-features --features "$features" --test "$test_name" -- --nocapture "$@"
    }
    run_postgres() {
        CONNECTORX_ODBC_TESTCONTAINER=1 \
            run_cargo_test "src_odbc dst_arrow fptr" "test_odbc" "running generic ODBC PostgreSQL testcontainer coverage" --test-threads=1
    }
    run_sybase() {
        if [ -z "${SYBASE_ODBC_CONN:-}" ] && [ -z "${SYBASE_URL:-}" ]; then
            echo "CONNECTORX_SKIP: skipping Sybase live tests: set SYBASE_ODBC_CONN and/or SYBASE_URL"
            return
        fi
        run_cargo_test "src_sybase dst_arrow fptr" "test_sybase" "running secret/local Sybase ODBC coverage"
    }
    run_db2() {
        if [ -z "${DB2_ODBC_CONN:-}" ] && [ -z "${DB2_URL:-}" ]; then
            echo "CONNECTORX_SKIP: skipping Db2 live tests: set DB2_ODBC_CONN and/or DB2_URL"
            return
        fi
        run_cargo_test "src_db2 dst_arrow fptr" "test_db2" "running secret/local Db2 ODBC coverage"
    }
    run_odbc() {
        if [ -z "${ODBC_TEST_QUERY:-}" ] || { [ -z "${ODBC_CONN:-}" ] && [ -z "${ODBC_URL:-}" ]; }; then
            echo "CONNECTORX_SKIP: skipping generic ODBC live tests: set ODBC_TEST_QUERY plus ODBC_CONN and/or ODBC_URL"
            return
        fi
        run_cargo_test "src_odbc dst_arrow fptr" "test_odbc" "running secret/local generic ODBC coverage"
    }
    case "{{target}}" in
        all)
            run_postgres
            run_sybase
            run_db2
            run_odbc
            ;;
        postgres) run_postgres ;;
        sybase) run_sybase ;;
        db2) run_db2 ;;
        odbc) run_odbc ;;
        *)
            echo "unknown ODBC live target '{{target}}'; use all, postgres, sybase, db2, or odbc" >&2
            exit 2
            ;;
    esac

start-db2-docker:
    #!/usr/bin/env bash
    set -euo pipefail
    container="${DB2_CONTAINER:-connectorx-db2}"
    port="${DB2_PORT:-50000}"
    db="${DB2_DB:-testdb}"
    export DB2INST1_PASSWORD="${DB2_PASSWORD:?Set DB2_PASSWORD privately}"
    [[ "$DB2INST1_PASSWORD" =~ ^[a-zA-Z0-9._~-]+$ ]] || { echo "Use a URL-safe fixture password" >&2; exit 1; }
    data_volume="${DB2_DATA_VOLUME:-connectorx-db2-data}"
    image="${DB2_IMAGE:-icr.io/db2_community/db2:latest}"
    platform="${DB2_DOCKER_PLATFORM:-linux/amd64}"
    if [ -n "${DB2_DATA_DIR:-}" ]; then
        mkdir -p "$DB2_DATA_DIR"
        data_mount="$DB2_DATA_DIR:/database"
    else
        docker volume create "$data_volume" >/dev/null
        data_mount="$data_volume:/database"
    fi
    if docker ps -a --format '{{ "{{" }}.Names{{ "}}" }}' | grep -qx "$container"; then
        docker start "$container"
    else
        docker run -d \
            --name "$container" \
            --platform "$platform" \
            --privileged=true \
            -p "$port:50000" \
            -e LICENSE=accept \
            -e DB2INST1_PASSWORD \
            -e DBNAME="$db" \
            -v "$data_mount" \
            "$image"
    fi
    echo "Db2 container started. Configure the client privately."

logs-db2-docker:
    docker logs -f ${DB2_CONTAINER:-connectorx-db2}

seed-db2-docker:
    #!/usr/bin/env bash
    set -euo pipefail
    container="${DB2_CONTAINER:-connectorx-db2}"
    db="${DB2_DB:-testdb}"
    docker cp scripts/db2.sql "$container:/tmp/connectorx-db2.sql"
    docker exec "$container" bash -lc "su - db2inst1 -c 'db2 connect to $db && db2 -td@ -vf /tmp/connectorx-db2.sql'"

check-db2-linux-odbc:
    #!/usr/bin/env bash
    set -euo pipefail
    host="${DB2_HOST:-host.docker.internal}"
    port="${DB2_PORT:-50000}"
    db="${DB2_DB:-testdb}"
    export DB2INST1_PASSWORD="${DB2_PASSWORD:?Set DB2_PASSWORD privately}"
    [[ "$DB2INST1_PASSWORD" =~ ^[a-zA-Z0-9._~-]+$ ]] || { echo "Use a URL-safe fixture password" >&2; exit 1; }
    docker run --rm --platform linux/amd64 -e DB2INST1_PASSWORD -e DEBIAN_FRONTEND=noninteractive debian:bookworm-slim bash -lc "
        set -euo pipefail
        apt-get update >/dev/null
        apt-get install -y --no-install-recommends ca-certificates curl tar gzip unixodbc libxml2 libstdc++6 libaio1 >/dev/null
        mkdir -p /opt/ibm/db2
        curl -fsSL https://public.dhe.ibm.com/ibmdl/export/pub/software/data/db2/drivers/odbc_cli/linuxx64_odbc_cli.tar.gz -o /tmp/linuxx64_odbc_cli.tar.gz
        tar -xzf /tmp/linuxx64_odbc_cli.tar.gz -C /opt/ibm/db2
        export LD_LIBRARY_PATH=/opt/ibm/db2/clidriver/lib:\${LD_LIBRARY_PATH:-}
        printf 'select count(*) from cx_db2_test;\n' | isql -v -k \"Driver=/opt/ibm/db2/clidriver/lib/libdb2.so;Hostname=$host;Port=$port;Protocol=TCPIP;Database=$db;UID=db2inst1;PWD=\$DB2INST1_PASSWORD;\"
    "

test-db2-docker:
    #!/usr/bin/env bash
    set -euo pipefail
    container="${DB2_CONTAINER:-connectorx-db2}"
    db="${DB2_DB:-testdb}"
    export DB2INST1_PASSWORD="${DB2_PASSWORD:?Set DB2_PASSWORD privately}"
    [[ "$DB2INST1_PASSWORD" =~ ^[a-zA-Z0-9._~-]+$ ]] || { echo "Use a URL-safe fixture password" >&2; exit 1; }
    src_dir="${DB2_TEST_SRC_DIR:-/tmp/connectorx-src}"
    git ls-files -z --cached --others --exclude-standard \
        | COPYFILE_DISABLE=1 tar --no-xattrs --no-mac-metadata --format=ustar --no-recursion --null -T - -cf - \
        | docker exec -i "$container" bash -lc "rm -rf '$src_dir' && mkdir -p '$src_dir' && tar -xf - -C '$src_dir'"
    docker exec -e DB2INST1_PASSWORD "$container" bash -lc "
        set -euo pipefail
        dnf install -y gcc gcc-c++ make pkgconf-pkg-config unixODBC unixODBC-devel openssl-devel ca-certificates perl >/tmp/connectorx-dnf.log 2>&1
        if [ ! -x /root/.cargo/bin/cargo ]; then
            curl https://sh.rustup.rs -sSf | sh -s -- -y --profile minimal
        fi
        if [ -f /database/config/db2inst1/sqllib/db2profile ]; then
            . /database/config/db2inst1/sqllib/db2profile
        else
            . /opt/ibm/db2/V12.1/cfg/db2profile
        fi
        export PATH=/root/.cargo/bin:\$PATH
        export LD_LIBRARY_PATH=/opt/ibm/db2/V12.1/lib64:\${LD_LIBRARY_PATH:-}
        export CARGO_TARGET_DIR=/tmp/connectorx-db2-target
        cd '$src_dir'
        DB2_ODBC_CONN=\"Driver=/opt/ibm/db2/V12.1/lib64/libdb2o.so;Hostname=127.0.0.1;Port=50000;Protocol=TCPIP;Database=$db;UID=db2inst1;PWD=\$DB2INST1_PASSWORD;\" \
        DB2_URL=\"db2://db2inst1:\$DB2INST1_PASSWORD@127.0.0.1:50000/$db?driver=%2Fopt%2Fibm%2Fdb2%2FV12.1%2Flib64%2Flibdb2o.so\" \
        cargo test -p connectorx --features 'src_db2 dst_arrow' --test test_db2 -- --nocapture
    "
