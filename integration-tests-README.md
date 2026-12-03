# SP-7583 Vertica Bulk Loader integration tests

## Overview

The standalone [integration-test Maven reactor](integration-test/pom.xml) tests
real Pan/Kitchen, native Vertica COPY and independent `vsql` database checks.
Fabric8 starts disposable PDI and Vertica containers; JUnit 5 tests run through
Maven Failsafe. The suites cover failure propagation, normal EOF, concurrent
copies, slow input, transformation Abort, shared transactions and pooled connection recovery.
See the [QA summary](integration-test/SP-7583-QA-summary.md) for measured results
and outstanding acceptance coverage.

The default PDI base is `repo.pentaho.com/pnt-docker/automation/pdi-client:10.2.0.11`;
the database is `repo.pentaho.com/docker/vertica-ce:24.1.0-0`. Tests create their
own user and tables on a private Docker network. Never point them at a shared
database. The default plugin source is `bundled`; `local` replaces the plugin in
the selected distribution with the assembly built from this checkout.

Vertica startup waits up to 5 minutes for an actual `SELECT 1` through `vsql`.
The derived database image removes group and other write permissions from
sudo configuration and plugin files and sets `/etc/sudoers` ownership to
root before startup. This mitigates observed modes and ownership but does not
establish why they occurred on a runner.

## Prerequisites

- Java 11 and Maven on the host; Bash, `curl`, `jq` and SHA-1/SHA-256 utilities.
- Docker CLI and daemon capable of `linux/amd64` builds and containers; Apple
  Silicon requires amd64 emulation. Allow sufficient memory and disk.
- Access to the internal Maven and Docker registries, build catalog, archive
  repository and license service, with the appropriate credentials configured.
- The selected PDI image may provide an ELM configuration. To override it, place
  an approved file at `integration-test/conf/.elmLicInfo.plt` or select one using
  `-Dvertica.it.license-file=/absolute/path`. This file is
  ignored by Git; do not print or upload it. A valid entitlement and service
  connectivity are required.
- A Vertica JDBC driver in the selected distribution or base image, or an
  explicit existing driver JAR. Neither the driver nor the license configuration
  is downloaded. See [configuration](integration-test/conf/README.md).

## Run locally

Run from the repository root. The resolver verifies the catalog checksum, checks
the trusted archive URL and records SHA-256 provenance. Exact builds are cached
in `integration-test/pentaho-platform/target/runtime`.

```bash
resolution=$(bash integration-test/resolve-pdi-build.sh --build 10.2.0.11-456)
build=$(printf '%s\n' "$resolution" | sed -n 's/^build=//p')
archive=$(printf '%s\n' "$resolution" | sed -n 's/^archive=//p')

# Test the plugin bundled with the exact distribution.
mvn --batch-mode --no-transfer-progress -f integration-test/pom.xml verify \
  -DrunIntegrationTests -Dvertica.it.source=bundled \
  -Dvertica.it.pdi-build="$build" -Dvertica.it.pdi-archive="$archive" \
  -Dvertica.it.run-id=sp7583-bundled -Dvertica.it.test-md5-auth=false

# Build and test the 10.2 plugin from this checkout.
mvn --batch-mode --no-transfer-progress install
mvn --batch-mode --no-transfer-progress -f integration-test/pom.xml verify \
  -DrunIntegrationTests -Dvertica.it.source=local \
  -Dvertica.it.pdi-build="$build" -Dvertica.it.pdi-archive="$archive" \
  -Dvertica.it.run-id=sp7583-local -Dvertica.it.test-md5-auth=false
```

The build 456 archive has no Vertica driver in its `lib` directory. The tested
automation image supplies JDBC `24.4.0-0`, preserved when the runtime is replaced.
Verify the recorded source and checksum: mutable image tags can change. To select
another driver, add `-Dvertica.it.jdbc-file=/absolute/path/to/driver.jar`; a
nonexistent override fails. MD5 defaults to `false` and is only needed for
isolated historical tests with JDBC 6. MD5 is weak and must not be used on shared
or production databases.

Use a unique lowercase Docker-safe run ID and separate evidence directories for
each run, for example `-Dvertica.it.evidence-dir=$PWD/integration-test/pentaho-platform/target/evidence/my-run`.
Copy `target/failsafe-reports` into that evidence directory before the next run;
the reports and default top-level evidence labels are otherwise overwritten.
Concurrent runs need separate checkouts because staging and reports are shared
within a checkout. Add `-Dit.test=VerticaBulkLoaderLifecycleIT` to run only the
lifecycle suite. Never interpret a timeout or forced termination as a pass.

Failsafe retries a failed integration test up to two times by default. Override
this with `-Dvertica.it.rerun-failing-tests-count=0` to disable retries, or set
another nonnegative count. A test that passes on retry is reported as flaky; a
passing retry does not establish that the underlying failure is fixed.

Without `vertica.it.pdi-archive`, Maven uses the image runtime. An exact archive
must contain `data-integration/pan.sh` and replaces the whole image runtime.
`vertica.it.pdi-build` is a provenance label, not a verifier. For local plugin
mode, build exactly one assembly ZIP or specify `vertica.it.plugin-zip` explicitly.
The resolver also accepts `--series 10.2.0.11` to select the latest catalog build;
use `--build` when a specific build is required.

## SP-7790 long-type coverage

`VerticaBulkLoaderLongTypesIT` tests existing `LONG VARCHAR` and `LONG VARBINARY`
columns using Pan and native COPY. Run it with
`-Dit.test=VerticaBulkLoaderLongTypesIT`. The Janino scenario temporarily enables
the bundled plugin in the disposable container and restores its marker afterward.

For the two opt-in 32,000,000-byte tests, resolve build `10.2.0.11-459` above
and use a suitably provisioned Docker host:

```bash
mvn --batch-mode --no-transfer-progress -f integration-test/pom.xml verify \
  -DrunIntegrationTests -Dvertica.it.source=bundled \
  -Dvertica.it.pdi-build="$build" -Dvertica.it.pdi-archive="$archive" \
  -Dvertica.it.run-id=sp7790-wide \
  '-Dit.test=VerticaBulkLoaderLongTypesIT#maximumWidth*' \
  -Dvertica.it.run-wide-tests=true \
  '-Dvertica.it.pdi-java-options=-Xms256m -Xmx4g'
```

Both maximum-width tests failed with the default heap on build 459 and passed
with the 4 GB workaround. See the [SP-7790 QA summary](integration-test/SP-7790-QA-summary.md)
for the release-specific results and the separately tracked memory limitation.

## CI

The [GitHub workflow](.github/workflows/integration-tests.yml) runs on pushes and
same-repository pull requests to `10.2`, and supports manual dispatch and reusable
workflow calls. Fork pull requests do not run the credentialed job. Configure
independent required reviewers for the `integration-tests` environment; review
the checkout and workflow before granting credentials. Never use
`pull_request_target` for untrusted code. The local candidate build uses the
shared `actions-common` build action, including its unit-test reporter. Callers
of this reusable workflow must grant `contents: read` and `checks: write`.

| Input | Default and behavior |
| --- | --- |
| `build` | Optional exact build, e.g. `10.2.0.11-456`; when set it takes precedence over `series`. |
| `series` | Optional two-part release family or four-part maintenance series; defaults to `10.2.0.11`. |
| `source` | `local` builds and tests the checkout; `bundled` tests the selected distribution's plugin. |
| `pdi_image` | Optional override or immutable digest; otherwise inferred from the selected build (`10.2.0.11` for 10.2.0.11). |
| `jdbc_file` | Optional path to an existing JDBC JAR inside the runner container, such as `/it-conf/other-driver.jar`; otherwise use the distribution or image driver. |
| `test_md5_auth` | Enable MD5 for the disposable test user for isolated legacy-driver tests; defaults to `false`. |

The `k8s` runner needs `PDIA_AC_CONTAINER_IMAGE`, `ARTIFACTORY_HOST` and
`ARTIFACTORY_BASE_URL` variables, `PENTAHO_CICD_ONE_USER` and
`PENTAHO_CICD_ONE_KEY` secrets, a Docker daemon, the declared Maven cache mount,
and the `/it-conf` runner mount. The job image must supply Java 11 for the 10.2
checkout, Maven, Docker, Bash, `curl` and `jq`, plus Python 3 for the local
candidate build; it also needs registry, catalog, repository and licensing service access. `/it-conf` can provide an approved
license configuration and an alternate JDBC JAR selected through `jdbc_file`.
Without an external configuration, the run relies on the selected PDI image;
its license service must be reachable from the runner.
The workflow preserves existing checkout files. Remote `k8s` validation results
and limitations for the original harness are in the
[QA summary](integration-test/SP-7583-QA-summary.md). The
[long-type PR integration run](https://github.com/pentaho/pentaho-vertica-bulkloader/actions/runs/43897286717)
passed on `k8s` with PDI `10.2.0.11-459` and the checkout-built plugin. It ran
25 normal integration tests and skipped the two opt-in maximum-width tests.

## Assertions, evidence and cleanup

The seven serial tests cover healthy large-stream EOF, positional non-direct
mapping, empty input, permission and CHECK failures, Kitchen's error branch, and
recovery after repeated failures. The separate seven-test lifecycle suite adds
multi-copy EOF and failure, slow finite input, Abort during server-confirmed
active COPY, shared-connection commit and rollback, and pooled failure/recovery in one Kitchen JVM.
The abort trigger is released only after an active test COPY is observed, and a
separate timestamp check confirms the COPY was still active when Abort fired. Successful launchers
must exit 0. Expected SQL failures must exit naturally with code 1 and the loader's
SQL error plus the expected server detail; the intentional Abort also exits with
code 1. Unexpected cleanup or uncaught
missing-class errors fail the test. Database assertions verify rows and session
closure. Each launcher runs in a separate process group. After 120 seconds the
watchdog sends QUIT for diagnostics and forcibly terminates any remaining process
group after a timeout; a timeout or forced termination is a failure, never an
accepted SQL failure.

The platform module's `target/failsafe-reports` and `target/evidence` contain test
reports, build labels, logs, status and process/session diagnostics; reports and
top-level build labels are overwritten on the next run. Resolver provenance is in
`target/runtime/pdi-build-provenance.txt`. CI uploads Failsafe XML/text and
evidence JSON/log/text for 30 days, not Docker contexts or license files. Logs
should be reviewed before sharing. JDBC and candidate ZIP source and SHA-256 are
recorded; no JVM class-load trace or automatic whole-image or installed-plugin
checksum manifest is claimed.

### Reading test evidence

Start with `failsafe-reports/failsafe-summary.xml` for overall results. The
`TEST-...VerticaBulkLoaderIT.xml` and `TEST-...VerticaBulkLoaderLifecycleIT.xml`
reports contain individual test cases; a passing case has no `failure`, `error`
or `skipped` child. The corresponding `.txt` reports summarize each test class
and include failure details when present.

For SP-7790, also inspect `TEST-...VerticaBulkLoaderLongTypesIT.xml` and its
`.txt` report. The normal CI run skips `maximumWidthLongVarchar` and
`maximumWidthLongVarbinary`; skipped cases have no execution evidence in that run.
See the [SP-7790 QA summary](integration-test/SP-7790-QA-summary.md#remaining-coverage-and-evidence)
for the CI ZIP and separately retained local maximum-width reports and logs.

To investigate one test, find its `<test-name>-<id>` directory under
`evidence/SP-7583-<id>/`. There is a separate suite directory for each test
class. The numeric suffixes distinguish generated files and directories; they
do not indicate execution order. A test may have several `pan-<id>` or
`kitchen-<id>` invocation directories.

The long-type suite instead uses `evidence/PDI-20182-<id>/<test-name>-<id>/`.
Its normal cases use Pan; the two over-width cases each have an expected failing
Pan invocation and a successful recovery invocation. Interpret each status in
the context of the scenario and its JUnit result.

For a local run with `vertica.it.evidence-dir`, replace the `evidence/` root in
these paths with that run's configured directory. Match saved reports to the same
run; the default Failsafe report directory is overwritten by later runs.

| File | Contents |
| --- | --- |
| `pan-<id>.log`, `kitchen-<id>.log` | Detailed transformation or job output, including loader messages and errors. |
| `<name>.log.command` | Command that produced the corresponding log; SQL statements are redacted. |
| `<name>.log.status` | Command exit status, or `HOST_TIMEOUT_OR_INTERRUPTION`. |
| `vsql-<id>.log` | Database setup or query output, including row and session counts. |
| `loader-sessions-<id>.log` | Snapshot of Vertica sessions for the test loader user. |
| `live-copy-locks-<id>.log`, `live-copy-requests-<id>.log`, `live-copy-resource-queue-<id>.log` | Bounded snapshots of test-table locks and their transaction metadata, active loader and lock-holder requests, and queued loader transactions, taken after 105 seconds while the launcher is still running. SQL request text is excluded. |
| `pdi-processes-<id>.log` | Snapshot of processes in the PDI container. |
| `docker-cp-<id>.log` | Output from copying a rendered fixture into the PDI container. |

For `copyStartPermissionDenied`, check the Pan log for the permission error,
the expected launcher status `exit=1`, and the database and session evidence.
A nonzero launcher status is not automatically a test failure: interpret it
using the scenario and JUnit result. Exit codes 124 and 137, host timeouts and
forced termination are failures. For `repeatedFailureThenRecovery`, inspect all
three Pan invocations: two expected failures followed by a successful load. The
Kitchen failure-branch and pooled recovery scenarios use Kitchen logs.

At the evidence root, `build.txt` records run configuration, `candidate.txt`
identifies the candidate and checksum when a candidate is used,
`pdi-build-provenance.txt` records the resolved build and archive provenance,
and `vertica.log` contains Vertica container output. Each suite's `setup/`
contains setup SQL output, `jdbc-provenance-<id>.log` and
`generated-directories-<id>.log` with their command and status files.
CI also records `vertica-startup.txt` with the derived image ID, container health,
and the sudo file modes and ownership before and after the image workaround when
available. Post-repair values are from the image if the container is unavailable.

A launcher watchdog timeout can happen before the transformation starts. Inspect
the thread dump in the Pan or Kitchen log: a TLS handshake in ELM license
verification during database initialization indicates a licensing dependency
stall, not evidence that the Vertica COPY step hung. Investigate DNS, routing,
proxy and TLS connectivity from the affected PDI container and runner with the
licensing and infrastructure teams; one successful run does not rule out an
intermittent failure. Do not include license configuration, credentials or
service URLs in shared diagnostics.

CI does not upload the rendered transformation or job files. Because SQL is
redacted in recorded commands, a `vsql` output alone may not identify which
query produced it; consult the test code and the scenario table in the
[QA summary](integration-test/SP-7583-QA-summary.md). Session and process
snapshots do not prove the absence of all in-JVM thread leaks. Review evidence
before sharing: logs and metadata may contain internal paths, URLs or other
sensitive operational details.

### Cleanup

License overrides are copied into the running container, not the derived image or
build context. The base image may contain license configuration, and older build
contexts may contain overrides. Do not publish derived images or build contexts.
CI attempts run-scoped cleanup even on failure;
after interrupted local runs remove only that run's containers, network and derived
image, plus the generated staging/build contexts. Preserve the supplied
configuration, test evidence and other operators' Docker resources. See the
[QA summary](integration-test/SP-7583-QA-summary.md) for what remains untested.