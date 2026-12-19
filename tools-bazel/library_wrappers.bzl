"""Java publishing and test macros shared by the module BUILD files."""

load("@contrib_rules_jvm//java:defs.bzl", "java_junit5_test", oss_java_export = "java_export")

# Tool workspaces whose jars must never be packaged into a published artifact.
_JAR_PKG_EXCLUDED_WORKSPACES = {
    "protobuf": None,
    "com_google_protobuf": None,
    "contrib_rules_jvm_deps": None,
}

_POM_TEMPLATE = "//tools-bazel:pom.tpl"

def java_export(name, pom_template = _POM_TEMPLATE, exclusions = {}, **attrs):
    """contrib_rules_jvm's java_export with the repo's POM template and excluded tool workspaces.

    Pass maven_coordinates = "io.confluent:<artifact>:$(maven_version)" so CI's version reaches the POM.
    """
    oss_java_export(
        name = name,
        pom_template = pom_template,
        exclusions = exclusions,
        excluded_workspaces = _JAR_PKG_EXCLUDED_WORKSPACES,
        **attrs
    )

def _fqcn(src, package_root):
    """"src/test/java/io/confluent/foo/BarTest.java" + root "src/test/java" -> "io.confluent.foo.BarTest"."""
    marker = package_root.rstrip("/") + "/"
    idx = src.find(marker)
    rel = src[idx + len(marker):] if idx >= 0 else src
    return rel[:-len(".java")].replace("/", ".")

def jvm_junit_test_classes(
        name,
        test_lib,
        test_srcs,
        runtime_deps = [],
        classpath_first = [],
        package_root = "src/test/java",
        integration_srcs = [],
        per_test_args = {},
        jvm_flags = [],
        integration_jvm_flags = None,
        data = [],
        integration_data = [],
        size = "medium",
        tags = [],
        visibility = None,
        **kwargs):
    """One java_junit5_test per test class, all sharing one compiled test library.

    ksql's test classes reference each other, so the module's test tree compiles once into
    `test_lib` (which also stands in for Maven's `tests` jar) instead of once per class.
    `integration_srcs` (failsafe's classes) are tagged `integration` and use `integration_jvm_flags`
    (default: `jvm_flags`) plus `integration_data`; `per_test_args` is keyed by source path;
    `classpath_first` jars go ahead of `test_lib` on the runtime classpath.
    """
    simple_counts = {}
    for src in test_srcs:
        simple = src[src.rfind("/") + 1:-len(".java")]
        simple_counts[simple] = simple_counts.get(simple, 0) + 1

    tests = []
    for src in test_srcs:
        args = dict(per_test_args.get(src, {}))
        t_tags = tags + args.pop("tags", [])
        is_integration = src in integration_srcs
        if is_integration and "integration" not in t_tags:
            t_tags = t_tags + ["integration"]
        lane_flags = integration_jvm_flags if is_integration and integration_jvm_flags != None else jvm_flags
        t_flags = lane_flags + args.pop("jvm_flags", [])

        # Surefire reruns failed unit tests (rerunFailingTestsCount=3); failsafe doesn't.
        if not is_integration:
            args.setdefault("flaky", True)

        # Embedded-Kafka tests outrun `medium` (300s) in parallel; failsafe's fork timeout is 3600s.
        t_size = args.pop("size", "large" if is_integration else size)
        if is_integration:
            args.setdefault("timeout", "eternal")

            # Failsafe runs at most forkCount (3) at once; .bazelrc sizes the `integration` pool to match.
            t_tags = t_tags + ["resources:integration:1"]
        t_data = data + (integration_data if is_integration else []) + args.pop("data", [])
        fqcn = _fqcn(src, package_root)
        simple = src[src.rfind("/") + 1:-len(".java")]

        # Two classes with one simple name get FQCN-based target names.
        tname = simple if simple_counts[simple] == 1 else fqcn.replace(".", "_")
        java_junit5_test(
            name = tname,
            test_class = fqcn,
            runtime_deps = classpath_first + [test_lib] + runtime_deps,
            jvm_flags = t_flags,
            data = t_data,
            size = t_size,
            tags = t_tags,
            visibility = visibility,
            **dict(kwargs, **args)
        )
        tests.append(":" + tname)
    native.test_suite(name = name, tests = tests, tags = tags, visibility = visibility)
