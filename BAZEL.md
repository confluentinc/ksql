# Building with Bazel

Bazel builds the jar modules alongside Maven. **Maven remains the primary
build**, so the Maven instructions in [CONTRIBUTING.md](CONTRIBUTING.md) are
still the supported path, and Maven alone builds the release artifacts. To
build and test the jar modules with Bazel:

    $ bazel build //...
    $ bazel test //...

Packaging modules (`ksqldb-package`, `ksqldb-docker`, `ksqldb-etc`,
`ksqldb-console-scripts`, the `ksqldb-udf-quickstart` archetype) are built by
Maven only.

## Remote cache and remote execution

The `--config=cache-*`, `--config=rbe-*` and `--config=bes-*` groups in
`.bazel/bazelrc/common.bazelrc` authenticate through
`bazel-credential-helper.py`. The helper is generated, not committed; create it
before using those configs:

    $ bazel run //:update_bazel_credential_helper
