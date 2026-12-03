# Vertica Bulk Loader integration tests

## Overview

The standalone [integration-test Maven reactor](integration-test/pom.xml) exercises
PDI-20802 with real Pan/Kitchen, native Vertica COPY and independent `vsql` checks.
Fabric8 builds a PDI image and starts disposable PDI and Vertica containers; JUnit 5
tests run through Maven Failsafe. A separate lifecycle suite tests real multi-copy,
slow-input, transformation Abort, shared transactions and pooled-recovery paths. The design follows the Big Data and OpenLineage
integration-test patterns. It does not modify the existing samples or require
Python or Docker Compose. See the [QA summary](integration-test/PDI-20802-QA-summary.md)
for results, known failures, coverage and outstanding automation.

The standalone default base is `repo.pentaho.com/pnt-docker/automation/pdi-client:11.1`;
the database is `repo.pentaho.com/docker/vertica-ce:24.1.0-0`. The fixtures use
`VERTICA5`, `vertica-hostname`, `vmart` and port 5433 on a private Docker network;
the Java suite creates its own test user and tables. Do not point the suite at a
shared database. Standalone Maven defaults to the bundled plugin; CI defaults to
the plugin built from the checkout.

Vertica startup waits up to 5 minutes for an actual `SELECT 1` through `vsql`.
The derived database image removes group and other write permissions from
sudo configuration and plugin files and sets `/etc/sudoers` ownership to
root before startup. This mitigates observed modes and ownership but does not
establish why they occurred on a runner.

## Prerequisites

- Java 17 and Maven on the host for the 11.1 checkout; use the JDK required by
  other checkout branches. Bash, `curl`, `jq` and SHA-1/SHA-256 utilities are
  required for build resolution. The PDI image provides its own Java runtime.
- Docker CLI and daemon capable of `linux/amd64` builds and containers; Apple
  Silicon requires amd64 emulation. Allow sufficient memory and disk.
- Access to internal Maven and Docker registries, the build catalog and the PDI
  archive repository; configure Maven and Docker credentials separately.
- The selected PDI image may provide an ELM configuration. To override it, place
  an approved file in `integration-test/conf/.elmLicInfo.plt` or select one with
  `-Dvertica.it.license-file=/absolute/path`. This configures a license-service
  connection, not an offline entitlement: the container needs service connectivity
  and a valid entitlement. Do not print, commit or upload its contents.
- The selected distribution or automation image supplies JDBC by default. An
  alternative JAR can be selected explicitly; see
  [configuration](integration-test/conf/README.md). Neither license configuration
  nor JDBC is downloaded by the suite.

## Run locally

Run from the repository root with a JDK appropriate for the checkout. The resolver
searches the official catalog by version. For a two-part family such as `11.1`, it
chooses the highest numeric maintenance series and then the highest build; a
four-part series such as `11.1.0.0` limits selection to that series. An exact
`--build` overrides `--series`. The resolver downloads the distribution if
necessary, verifies its published SHA-1 or SHA-256, rejects unexpected archive
URLs and records SHA-256 provenance.
Archives are cached in the platform module's `target/runtime`.

```bash
# Select latest in 11.1.
resolution=$(bash integration-test/resolve-pdi-build.sh --series 11.1)
# To pin a build instead: resolution=$(bash integration-test/resolve-pdi-build.sh --build 11.1.0.0-468)
build=$(printf '%s\n' "$resolution" | sed -n 's/^build=//p')
archive=$(printf '%s\n' "$resolution" | sed -n 's/^archive=//p')
image=repo.pentaho.com/pnt-docker/automation/pdi-client:11.1

# Bundled plugin from the exact distribution.
mvn --batch-mode --no-transfer-progress -f integration-test/pom.xml verify \
  -DrunIntegrationTests -Dvertica.it.source=bundled \
  -Dvertica.it.pdi-image="$image" -Dvertica.it.pdi-build="$build" \
  -Dvertica.it.pdi-archive="$archive" -Dvertica.it.run-id=qa-bundled

# Candidate plugin from this checkout; root build also runs unit tests.
mvn --batch-mode --no-transfer-progress clean install
mvn --batch-mode --no-transfer-progress -f integration-test/pom.xml verify \
  -DrunIntegrationTests -Dvertica.it.source=local \
  -Dvertica.it.pdi-image="$image" -Dvertica.it.pdi-build="$build" \
  -Dvertica.it.pdi-archive="$archive" -Dvertica.it.run-id=qa-local
```

Maven alone does not resolve or download the distribution:
without `vertica.it.pdi-archive` it uses the image runtime. The exact archive must
contain `data-integration/pan.sh` at its root; it replaces the whole image runtime.
`bundled` tests that distribution's plugin; `local` replaces it with the single
assembly from the root build, irrespective of branch version. Multiple candidate
ZIPs fail rather than choosing an ambiguous one. `vertica.it.plugin-zip` selects
another local candidate explicitly.
`vertica.it.pdi-build` is a provenance label, not a verifier; use the resolver for
verified build selection. Override `vertica.it.pdi-image` or
`vertica.it.vertica-image` when necessary, preferably with immutable digests.

By default the harness uses a distribution driver, or the image driver if the
distribution contains none. To override it, add
`-Dvertica.it.jdbc-file=/absolute/path/to/other-driver.jar`; the file must exist.
The override takes precedence over runtime and image drivers. Check the source
and checksum in the recorded evidence. Maven and CI default to normal
authentication (`vertica.it.test-md5-auth=false`); JDBC 24.4 passed with the
Vertica 24.1 default SHA-512 authentication. JDBC 6 requires opt-in MD5 for the
disposable `qa_loader` user and still fails the pooled test. MD5 is weak: never
enable this setting on a production or shared server.

Always use `verify` for Failsafe verification and normal container teardown. Use a
unique lowercase Docker-safe `vertica.it.run-id`. Concurrent runs require separate
checkouts: run IDs isolate Docker names, **not a shared workspace**:
use separate checkouts/build directories for concurrent runs because staging and
reports use common target directories.

Failsafe retries a failed integration test up to two times by default. Override
this with `-Dvertica.it.rerun-failing-tests-count=0` to disable retries, or set
another nonnegative count. A test that passes on retry is reported as flaky; a
passing retry does not establish that the underlying failure is fixed.

To run only the lifecycle suite, add `-Dit.test=VerticaBulkLoaderLifecycleIT` to
the integration Maven command. Historical 461 runs with JDBC 6 failed during
pooled connection initialization, and JDBC 9.2.1-0 exposed separate cleanup and
pooled-load failures. Do not interpret failures as expected passes or suppress them in CI.

To run the PDI-20182 suite, use `-Dit.test=VerticaBulkLoaderLongTypesIT`. It loads
pre-created `LONG VARCHAR` and `LONG VARBINARY` columns from deterministic source
tables with Pan and native COPY. Its Table Input-to-Bulk Loader fixture adapts the
supported-types samples attached to the ticket; it does not depend on their original
database or Spoon-generated DDL. A second fixture adapts the ticket's Janino
UTF-8 conversion. The archive's Janino plugin is disabled by `.kettle-ignore`; the
test temporarily enables it inside the disposable container and restores the marker.

The following results are from bundled PDI `11.1.0.0-468`, Vertica CE 24.1 and the
image's JDBC driver, on 2026-11-13. Expected values are checked independently,
including bounded SHA-256 chunks for large values. These are point-in-time results,
not guarantees for other builds or drivers.

| Test | Scenario and expected result | Result |
| --- | --- | --- |
| `mappedDirectCopiesTextAndBinary` | Small UTF-8 text and binary with reordered mapping and direct COPY; both values match. | Pass |
| `longVarcharWithOrdinaryVarbinary` | Long text with ordinary binary; both values match. | Pass |
| `longVarbinaryWithOrdinaryVarchar` | Long binary with ordinary text; both values match. | Pass |
| `defaultWidthLongVarchar` | Default-width long text with ordinary binary; both values match. | Pass |
| `defaultWidthLongVarbinary` | Default-width long binary with ordinary text; both values match. | Pass |
| `copiesValuesAroundShortTypeLimit` | Text and binary at 64,999, 65,000 and 65,001 bytes; all contents and lengths match. | Pass |
| `mappedDirectCopiesValuesBeyondShortTypeLimit` | Long UTF-8 text and patterned binary above 65,000 bytes; all contents and lengths match. | Pass |
| `positionalNonDirectCopiesNullAndEmptyValues` | Positional non-direct COPY preserves null and empty values as distinct states. | Pass |
| `janinoConvertsTextToLongBinary` | Janino converts null, empty, small and long text to UTF-8 binary; source and target contents match. | Pass, Janino enabled |
| `multipleCopiesPreserveLongValues` | Three copies each process rows; all 600 distinct IDs and values match. | Pass |
| `highVolumeLongColumnsPreserveAllRows` | Load 1,048,575 rows; IDs are unique and all text and binary values match. | Pass |
| `overWidthTextFailsAndRecovers` | Over-width text causes a SQL error without losing the previous committed row; a subsequent valid load succeeds. | Pass |
| `overWidthBinaryFailsAndRecovers` | Over-width binary causes a SQL error without losing the previous committed row; a subsequent valid load succeeds. | Pass |
| `maximumWidthLongVarchar` | Load 32,000,000 bytes of text; every chunk and the length match. | Pass with 4 GB heap; fails with default 2 GB heap |
| `maximumWidthLongVarbinary` | Load 32,000,000 bytes of binary; every chunk and the length match. | Pass with 4 GB heap; fails with default 2 GB heap |

The maximum-width tests are excluded unless explicitly enabled because the encoder
requests a nearly 2 GB buffer per loader copy. In the default distribution heap
(`-Xmx2048m`), both tests failed with `OutOfMemoryError` in `StreamEncoder` before
COPY; they passed when Pan was given a 4 GB heap. Run only on a suitably provisioned,
isolated Docker host with sufficient memory for both PDI and Vertica:

```bash
mvn --batch-mode --no-transfer-progress -f integration-test/pom.xml verify \
  -DrunIntegrationTests -Dvertica.it.source=bundled \
  -Dvertica.it.pdi-image="$image" -Dvertica.it.pdi-build="$build" \
  -Dvertica.it.pdi-archive="$archive" -Dvertica.it.run-id=qa-maximum-width \
  '-Dit.test=VerticaBulkLoaderLongTypesIT#maximumWidth*' \
  -Dvertica.it.run-wide-tests=true \
  '-Dvertica.it.pdi-java-options=-Xms256m -Xmx4g'
```

The combined regression run passed all 13 normal long-type tests and 12 existing
PDI-20802/lifecycle tests; the two maximum-width tests were skipped there and passed
separately with the larger heap. Spoon-generated DDL (PDI-18512) and Pentaho Server
are not exercised by this headless Pan harness. PDI 10.2/11.0 backports are
validated separately in SP-7790 and SP-7791; the full cross-product of modes and
widths remains unverified. JDBC 24.4 from the PDI
image is the supported target. See the [PDI-20182 QA summary](integration-test/PDI-20182-QA-summary.md)
for the maximum-width finding and prioritized gaps.

## CI

[The GitHub workflow](.github/workflows/integration-tests.yml) runs on pushes to
`master` and same-repository PRs targeting `master`; pushes to the test branch do
not trigger it. It also supports manual dispatch and reusable workflow calls.
Build and series inputs are not restricted by the automatic branch filters:
`bundled` tests the selected distribution's plugin, while `local` builds the
checkout's plugin even when a different PDI build is selected. Fork PRs do not run
the credentialed job. Configure
independent required reviewers for the `integration-tests` environment; review
the checkout and workflow before granting credentials. Never use
`pull_request_target` for untrusted code. The local candidate build uses the
shared `actions-common` build action, including its unit-test reporter. Callers
of this reusable workflow must grant `contents: read` and `checks: write`.

| Input | Default and behavior |
| --- | --- |
| `build` | Optional exact build, e.g. `11.1.0.0-468`; when set it takes precedence over `series`. |
| `series` | Optional two-part release family or four-part maintenance series for latest; when empty, derive the family from the checkout's Maven project version. |
| `source` | `local` builds and tests the checkout; `bundled` tests the selected distribution's plugin. |
| `pdi_image` | Optional override or immutable digest; otherwise infer the image tag from the selected build. |
| `jdbc_file` | Optional existing JDBC JAR inside the runner container, such as `/it-conf/other-driver.jar`; otherwise use the runtime or image driver. |
| `test_md5_auth` | Enable MD5 for the disposable test user for compatible legacy-driver tests; defaults to `false`. |

The `k8s` runner needs `PDIA_AC_CONTAINER_IMAGE`, `ARTIFACTORY_HOST` and
`ARTIFACTORY_BASE_URL` variables, `PENTAHO_CICD_ONE_USER` and
`PENTAHO_CICD_ONE_KEY` secrets, a Docker daemon, the declared Maven cache mount,
and the `/it-conf` runner mount. The job image must supply a suitable JDK for the
checkout (Java 17 for master), Maven, Docker,
Bash, `curl` and `jq`, plus Python 3 for the local candidate build; it also needs
registry, catalog, repository and licensing service access. `/it-conf` can provide an approved license configuration and an
alternate JDBC JAR selected through `jdbc_file`. Without an external configuration,
the run relies on the selected PDI image. The workflow preserves existing checkout
files. Remote `k8s` validation results and limitations for the original harness
are in the [QA summary](integration-test/PDI-20802-QA-summary.md). The
[long-type PR integration run](https://github.com/pentaho/pentaho-vertica-bulkloader/actions/runs/43856426183)
passed on `k8s` with PDI `11.1.0.0-472` and the checkout-built plugin. It ran
25 normal integration tests and skipped the two opt-in maximum-width tests.

## Assertions, evidence and cleanup

The original seven serial tests cover healthy large-stream EOF, positional non-direct mapping,
empty input, permission and CHECK failures, Kitchen's error branch, and recovery
after repeated failures. The separate seven-test lifecycle suite adds multi-copy
EOF and failure, slow finite input, Abort during server-confirmed active COPY,
shared-connection commit and rollback, and pooled failure/recovery in one Kitchen JVM.
The abort trigger is released only after an active test COPY is observed, and a
separate timestamp check confirms the COPY was still active when Abort fired. Successful launchers must exit 0.
Expected SQL failures must exit naturally with code 1 and the loader's SQL error
plus the expected server detail; the intentional Abort also exits with code 1.
Unexpected cleanup or uncaught missing-class errors fail the test;
database assertions verify rows and session closure. Each launcher runs in a
separate process group. After 120 seconds the watchdog sends QUIT for diagnostics
and forcibly terminates any remaining process group after a timeout; a timeout or
forced termination is a failure, never an accepted SQL failure.

The platform module's `target/failsafe-reports` and `target/evidence` contain test
reports, build labels, logs, status and process/session diagnostics; reports and
top-level build labels are overwritten on the next run. Resolver provenance is in
`target/runtime/pdi-build-provenance.txt`. CI uploads Failsafe XML/text and
evidence JSON/log/text for 30 days, not Docker contexts or license files. Logs
should be reviewed before sharing. JDBC and candidate ZIP source and SHA-256 are
recorded; no automatic whole-image or installed-plugin checksum manifest is claimed.

### Reading test evidence

Start with `failsafe-reports/failsafe-summary.xml` for overall results. The
`TEST-...VerticaBulkLoaderIT.xml` and `TEST-...VerticaBulkLoaderLifecycleIT.xml`
reports contain individual test cases; a passing case has no `failure`, `error`
or `skipped` child. The corresponding `.txt` reports summarize each test class and
include failure details when present.

For PDI-20182, also inspect `TEST-...VerticaBulkLoaderLongTypesIT.xml` and its
`.txt` report. The normal CI run skips `maximumWidthLongVarchar` and
`maximumWidthLongVarbinary`; a skipped case has no execution evidence in that run.
See the [PDI-20182 QA summary](integration-test/PDI-20182-QA-summary.md#reproduction-and-evidence)
for the CI ZIP and separately retained local maximum-width evidence.

To investigate one test, find its `<test-name>-<id>` directory under
`evidence/PDI-20802-<id>/`. There is a separate suite directory for each test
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

For example, `copyStartPermissionDenied` should have a Pan log with the expected
permission error and a launcher status of `exit=1`; check its database and
session evidence as well. A nonzero launcher status is not automatically a test
failure: interpret it using the scenario and the JUnit result. Exit codes 124
and 137, host timeouts and forced termination are failures. For
`repeatedFailureThenRecovery`, inspect all three Pan invocations: two expected
failures followed by a successful load. The Kitchen failure-branch and pooled
recovery scenarios use Kitchen logs.

At the evidence root, `build.txt` records run configuration, `candidate.txt`
identifies the candidate and checksum when a candidate is used,
`pdi-build-provenance.txt` records the resolved build and archive provenance,
and `vertica.log` contains Vertica container output. Each suite's `setup/` contains setup SQL output,
`jdbc-provenance-<id>.log` and `generated-directories-<id>.log` with their
command and status files.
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
[QA summary](integration-test/PDI-20802-QA-summary.md). Session and process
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
configuration and other operators' Docker resources. See the
[QA summary](integration-test/PDI-20802-QA-summary.md) for what remains untested.
