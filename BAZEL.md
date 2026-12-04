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

## Cold, warm and incremental runs

Day to day, run the plain commands above, or one module at a time
(`bazel test //ksqldb-common:all`); Bazel rebuilds only what changed. Timings
depend on the cache state, so these are the commands for each case.
`.bazelrc` reads a remote cache by default; `--remote_cache=` turns it off.

Build:

    # Cold, dependencies already downloaded (the repository cache survives --expunge)
    $ bazel clean --expunge
    $ bazel build //... --remote_cache= --disk_cache=

    # Cold, nothing downloaded yet
    $ rm -rf "$(bazel info repository_cache)"
    $ bazel clean --expunge
    $ bazel build //... --remote_cache= --disk_cache=

    # Warm from a disk cache: fill it once, then clean and run again
    $ bazel build //... --remote_cache= --disk_cache=$HOME/bazel-disk-cache
    $ bazel clean
    $ bazel build //... --remote_cache= --disk_cache=$HOME/bazel-disk-cache

All tests (each test JVM needs about 3 GB, so size `--local_test_jobs` to RAM:
8 on a 24 GB machine):

    # Cold, dependencies already downloaded
    $ bazel clean --expunge
    $ bazel test //... --local_test_jobs=8 --nocache_test_results --remote_cache= --disk_cache=

    # Warm from a disk cache: fill it once, then clean and run again
    $ bazel test //... --local_test_jobs=8 --remote_cache= --disk_cache=$HOME/bazel-disk-cache-tests
    $ bazel clean
    $ bazel test //... --local_test_jobs=8 --remote_cache= --disk_cache=$HOME/bazel-disk-cache-tests

## Remote cache and remote execution

The `--config=cache-*`, `--config=rbe-*` and `--config=bes-*` groups in
`.bazel/bazelrc/common.bazelrc` authenticate through
`bazel-credential-helper.py`. The helper is generated, not committed; create it
before using those configs:

    $ bazel run //:update_bazel_credential_helper
