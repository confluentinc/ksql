"""Shared ksql test settings, mirroring the root pom's surefire/failsafe config."""

load("@rules_java//java/common:java_info.bzl", "JavaInfo")

def _test_jvm_flags(log4j2):
    return [
        "-Duser.timezone=UTC",
        "-Xmx1g",
        "-Xms1g",
        "-Djava.awt.headless=true",
    ] + (["-Dlog4j2.configurationFile=" + log4j2] if log4j2 else []) + [
        "-Djunit.platform.execution.listeners.deactivate=org.apache.kafka.test.ThreadLeakListener",
    ]

# The root pom's surefire argLine and system properties, plus the parent's headless flag. The log4j2
# path is relative to the runfiles root, where KSQL_TEST_DATA puts the file.
KSQL_TEST_JVM_FLAGS = _test_jvm_flags("ksqldb-test-util/src/main/resources/log4j2.yaml")

KSQL_TEST_DATA = ["//ksqldb-test-util:src/main/resources/log4j2.yaml"]

def ksql_it_jvm_flags(log4j2):
    """Flags for failsafe's classes. Failsafe sets no log4j2 config, so Maven loads the first log4j2.yaml
    on the module's test classpath. Pass that file's runfiles path (and add it to `integration_data`), or
    None when the first log4j2.yaml on the Bazel classpath is the same file."""
    return _test_jvm_flags(log4j2)

# The JUnit engines, plus what every module inherits from the root pom, so test classpaths match Maven's.
KSQL_TEST_RUNTIME_DEPS = [
    "@maven//:org_junit_jupiter_junit_jupiter_engine",
    "@maven//:org_junit_platform_junit_platform_launcher",
    "@maven//:org_junit_platform_junit_platform_reporting",
    "@maven//:org_junit_vintage_junit_vintage_engine",
] + [
    "@maven//:org_apache_logging_log4j_log4j_core",
    "@maven//:org_apache_logging_log4j_log4j_api",
    "@maven//:org_apache_logging_log4j_log4j_1_2_api",
    "@maven//:io_confluent_confluent_log4j2_extensions",
    "@maven//:io_confluent_logredactor",
    "@maven//:io_confluent_broker_plugins",
]

# kafka-test-common-runtime's dummy and confluent-licensing-new's real LicenseManagerService (which creates
# `_confluent-command`) both register; the first on the classpath wins, and Maven puts the dummy first.
KSQL_DUMMY_LICENSE_FIRST = ["@maven//:org_apache_kafka_kafka_test_common_runtime"]

# What every module inherits from the root pom and from io.confluent:common. Bazel's POMs have no
# <parent>, so each library declares these itself, as Maven's effective POMs list them.
KSQL_PARENT_DEPS = [
    "//third_party:spotbugs_annotations-neverlink",
    "@maven//:io_confluent_broker_plugins",
    "@maven//:io_confluent_common_utils",
    "@maven//:io_confluent_confluent_log4j2_extensions",
    "@maven//:io_confluent_logredactor",
    "@maven//:org_apache_logging_log4j_log4j_1_2_api",
    "@maven//:org_apache_logging_log4j_log4j_api",
    "@maven//:org_apache_logging_log4j_log4j_core",
]

def _classes_dir_impl(ctx):
    out = ctx.actions.declare_directory(ctx.attr.name)
    jar = ctx.attr.lib[JavaInfo].java_outputs[0].class_jar
    ctx.actions.run_shell(
        inputs = [jar],
        outputs = [out],
        command = "unzip -q -o {} -d {} -x 'META-INF/*'".format(jar.path, out.path),
        mnemonic = "ExplodeClasses",
    )
    return [DefaultInfo(files = depset([out]), runfiles = ctx.runfiles(files = [out]))]

# The module's classes as a directory, like Maven's target/classes: test-util's ClassFinder scans only
# directories, so tests using it would find no classes and pass. Tests add it with classes_dir_test_args.
classes_dir = rule(
    implementation = _classes_dir_impl,
    attrs = {"lib": attr.label(providers = [JavaInfo])},
)

def classes_dir_test_args(module):
    """per_test_args entry for a ClassFinder-based test in `module`."""
    return {
        "args": ["--main_advice_classpath=%s/%s-classes" % (module, module)],
        "data": ["//%s:%s-classes" % (module, module)],
    }

def _module_cwd_files_impl(ctx):
    pkg = ctx.label.package + "/"
    symlinks = {}
    for f in ctx.files.srcs:
        rel = f.short_path
        if rel.startswith(pkg):
            rel = rel[len(pkg):]
        symlinks[rel] = f
    root_symlinks = {}
    for tgt, path in ctx.attr.root_symlinks.items():
        for f in tgt.files.to_list():
            root_symlinks[path] = f
    return [DefaultInfo(runfiles = ctx.runfiles(
        symlinks = symlinks,
        root_symlinks = root_symlinks,
    ))]

# Surefire's cwd is the module directory; Bazel's is the runfiles root. This mirrors the module's files
# there, and `root_symlinks` covers "../<sibling-module>/..." paths, so tests open the same relative paths.
module_cwd_files = rule(
    implementation = _module_cwd_files_impl,
    attrs = {
        "root_symlinks": attr.label_keyed_string_dict(allow_files = True),
        "srcs": attr.label_list(allow_files = True),
    },
)
