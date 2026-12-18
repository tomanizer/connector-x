# Getting Started

## Installation

For this fork follow the [internal wheel policy](fork/operations.md).
Build from a reviewed fork commit. The index package below belongs to upstream.

The fork retains the Python 3.10 runtime minimum. Use 3.11 or later for
the uv development environment. Run `just bootstrap-python` and
`just test-python -k test_connection_url` from the root. On Intel macOS
set `export MACOSX_DEPLOYMENT_TARGET=10.15` or a higher supported target
before building the entire wheel. The locked TLS framework dependency
rejects the 10.12 default. Use an appropriate deployment target for
other architectures. Test the exact wheel in a clean environment before
making any compatibility claims.

### Pip for upstream

The easiest way to install ConnectorX is using pip, with the following command:

```bash
pip install connectorx
```

The Python wheel includes ConnectorX itself, but not database-specific ODBC drivers. To use generic ODBC, Sybase, or Db2 sources, install the platform ODBC manager and the target database driver separately:

* Linux needs unixODBC runtime libraries and the target driver registered with unixODBC.
* macOS needs Homebrew `unixodbc` and the target driver installed locally.
* Windows uses the Windows ODBC manager and needs the vendor driver installed and registered.

See the [ODBC database page](./databases/odbc.md) for connection-string forms, driver examples, and live-test setup.
The fork release workflow is disabled. A platform manager smoke test alone cannot establish database compatibility.

### Databricks containers

On `databricksruntime/minimal:16.4-LTS`, some Linux wheels abort during
`import connectorx` with:

```text
crypto/fips/fips.c:154: OpenSSL internal error: FATAL FIPS SELFTEST FAILURE
```

This was reproduced with the Linux x86_64 wheels for 0.4.3 and 0.4.6a1,
using Python 3.12.11. Those wheels bundle a distribution-specific OpenSSL
1.1 library through Kerberos/GSSAPI. Its initializer aborts even with the
container's inherited `OPENSSL_FORCE_FIPS_MODE=0`. This happens before a
database connection; changing PostgreSQL connection options will not fix it.

The Linux release build now builds MIT Kerberos against OpenSSL 3 before
packaging the wheel. GSSAPI remains enabled, and ConnectorX does not change
the application's OpenSSL environment or host FIPS settings. This is an
import-compatibility fix, **not a claim of FIPS-compliant or certified
cryptographic operation**.

These Linux wheels retain the manylinux Kerberos plugin directories
(`/usr/lib64/krb5/plugins` and `/usr/lib64/gss`), rather than looking under
the build-only prefix. Existing `plugin_base_dir` overrides and relative
plugin registrations remain supported. Plugins are not bundled; applications
using them must still supply compatible plugins and their dependencies.

To check a candidate Python 3.12 Linux x86_64 wheel on a machine with Bash
and Docker's Linux engine:

```bash
bash scripts/check-databricks-wheel.sh path/to/connectorx-wheel.whl
```

The check uses the image digest from the original report, installs the supplied
wheel without querying PyPI, and checks repeated imports and both import orders
with Python's `ssl` module in fresh processes. It leaves inherited crypto
settings unchanged. The `release` workflow can also be run manually to build
and check a candidate Linux x86_64/Python 3.12 wheel without publishing it.
Do not assume an older published wheel contains this build change.

### Build from source code

* Step 0: Install tools.
    * Install Rust: `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`
    * Install [just](https://github.com/casey/just): `cargo install just`
    * Install [uv](https://docs.astral.sh/uv/getting-started/installation/): `pip3 install uv`

* Step 1: Fresh clone of source.
```bash
git clone https://github.com/tomanizer/connector-x.git
cd connector-x
```

* Step 2: Install stable Rust with rustfmt and Clippy. Record the version used. Check the [build limitations](fork/operations.md).

* Step 3: Install system dependencies. Please refer to [release.yml](https://github.com/tomanizer/connector-x/blob/main/.github/workflows/release.yml) for dependencies needed for different operating systems.

    ConnectorX wheels link against the platform ODBC manager so the Python package can expose Sybase, Db2, and generic ODBC sources. Database-specific ODBC drivers are runtime dependencies and are not bundled in wheels.

    * Linux source builds need unixODBC development headers, for example `unixodbc-dev` on Debian/Ubuntu or `unixODBC-devel` on RHEL-compatible distributions.
    * macOS source builds need Homebrew `unixodbc`.
    * Windows source builds use the Windows ODBC manager and do not need unixODBC, but users still need to install the vendor driver for the database they connect to.
    * At runtime, install/register the matching database driver separately, such as FreeTDS or SAP ASE SDK for Sybase, IBM Data Server Driver for ODBC and CLI for Db2, or psqlODBC for PostgreSQL-backed generic ODBC.

* Step 4: Install python dependencies.
```bash
just bootstrap-python
```

* Step 5: Build wheel.
```bash
just build-python-wheel
```

NOTES:
* `OPENSSL_NO_VENDOR=1` might required to compile for windows users.
* Dynamic library is required for the python installation. (e.g. If you are using `pyenv`, use command `PYTHON_CONFIGURE_OPTS=“--enable-shared” pyenv install {version}` to install python since dylib is not enabled by default.)
