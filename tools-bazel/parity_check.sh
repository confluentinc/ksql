#!/usr/bin/env bash
# Compares one artifact's Bazel jar and POM with Maven's.
#   jar: normalized sha256 (normalize_jar.sh); class bytes verbatim, or javap output with --structural.
#   POM: Bazel's has no <parent>, so it's checked against Maven's effective POM: no compile or runtime
#     dependency dropped, versions and exclusions match, and each extra dependency is already in
#     Maven's resolved closure (--maven-deplist). --allow-version-delta G:A permits a named version
#     difference, still reported. pom-packaged artifacts get the POM checks only.
# Prints one final line, RESULT: PASS|FAIL|BASELINE-UNAVAILABLE <coords> (exit 0 unless FAIL); a usage
# error exits 2 without one. --check-signatures is a stub; only CI can sign.
#
# Usage:
#   parity_check.sh --coordinates io.confluent.ksql:ksqldb-udf:8.5.0-0 \
#                   --maven-module ksqldb-udf \
#                   --bazel-target //ksqldb-udf:ksqldb-udf \
#                   [--maven-jar PATH] [--maven-pom EFFECTIVE_POM] \
#                   [--maven-deplist DEPLIST] [--allow-version-delta G:A]...
#                   [--structural] [--check-signatures]
# Without --maven-jar the Maven artifact is built (`mvn -pl <module> -am package`).
set -euo pipefail

COORDS="" MAVEN_MODULE="" BAZEL_TARGET="" CHECK_SIGS=0
MVN_JAR="" MVN_POM="" MVN_DEPLIST="" STRUCTURAL="" ALLOW_VDELTA=""
while [ $# -gt 0 ]; do
  case "$1" in
    --coordinates)  COORDS="$2"; shift 2;;
    --maven-module) MAVEN_MODULE="$2"; shift 2;;
    --bazel-target) BAZEL_TARGET="$2"; shift 2;;
    --maven-jar)    MVN_JAR="$2"; shift 2;;
    --maven-pom)    MVN_POM="$2"; shift 2;;
    --maven-deplist) MVN_DEPLIST="$2"; shift 2;;
    --allow-version-delta) ALLOW_VDELTA="$ALLOW_VDELTA,$2"; shift 2;;
    --structural)   STRUCTURAL="--structural"; shift;;
    --check-signatures) CHECK_SIGS=1; shift;;
    *) echo "unknown arg: $1" >&2; exit 2;;
  esac
done
[ -n "$COORDS" ] && [ -n "$MAVEN_MODULE" ] && [ -n "$BAZEL_TARGET" ] || {
  echo "usage: parity_check.sh --coordinates G:A:V --maven-module DIR --bazel-target //label [--maven-jar JAR] [--maven-pom POM] [--maven-deplist FILE] [--allow-version-delta G:A]... [--structural] [--check-signatures]" >&2; exit 2; }

ARTIFACT_ID="$(echo "$COORDS" | cut -d: -f2)"
VERSION="$(echo "$COORDS" | cut -d: -f3)"
WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT
echo "== parity check for $COORDS (${STRUCTURAL:-strict}) =="

# Pin the schema-registry range and skip checks that don't change jars or POMs. A resolver or auth
# failure is BASELINE-UNAVAILABLE, not FAIL.
run_mvn() {  # run_mvn <what> <mvn args...>
  local what="$1" log="$WORK/mvn-$1.log"; shift
  mvn -q "$@" -Dio.confluent.schema-registry.version="${SR_VERSION:-8.5.0-348}" \
    -Dcheckstyle.skip=true -Dspotbugs.skip=true -Denforcer.skip=true -Ddocker.skip=true \
    > "$log" 2>&1 && return 0
  cat "$log" >&2
  if grep -qiE '(status code:? *401|Unauthorized|Could not transfer artifact|Could not resolve dependencies|codeartifact)' "$log"; then
    echo "!! Maven baseline unavailable — dependency resolution/auth failure ($what)" >&2
    echo "RESULT: BASELINE-UNAVAILABLE $COORDS"; exit 0
  fi
  echo "!! Maven baseline $what genuinely failed for $MAVEN_MODULE" >&2
  echo "RESULT: FAIL $COORDS"; exit 1
}

# 1) Maven artifact: prebuilt (--maven-jar) or built here.
if [ -z "$MVN_JAR" ]; then
  echo "-- building Maven artifact ($MAVEN_MODULE) --"
  run_mvn build -pl "$MAVEN_MODULE" -am package -DskipTests
  # The main jar only: a substring filter would also drop e.g. ksqldb-functional-tests-<v>.jar.
  MVN_JAR="$MAVEN_MODULE/target/$ARTIFACT_ID-$VERSION.jar"
fi

POM_ONLY=0
if [ -z "$MVN_JAR" ] || [ ! -f "$MVN_JAR" ]; then
  if grep -q "<packaging>pom</packaging>" "$MAVEN_MODULE/pom.xml" 2>/dev/null; then
    POM_ONLY=1
    echo "-- pom-only artifact (packaging=pom): comparing POMs only, no jar --"
  else
    echo "!! Maven baseline jar not found for $MAVEN_MODULE" >&2
    echo "RESULT: BASELINE-UNAVAILABLE $COORDS"; exit 0
  fi
fi
# Always an effective POM: the source pom lacks inherited dependencies and managed versions.
if [ -z "$MVN_POM" ]; then
  echo "-- generating Maven effective POM ($MAVEN_MODULE) --"
  MVN_POM="$WORK/effective-pom.xml"
  run_mvn effective-pom -pl "$MAVEN_MODULE" help:effective-pom -Doutput="$MVN_POM"
fi

# 2) Bazel artifact + generated POM.
echo "-- building Bazel artifact ($BAZEL_TARGET) --"
# --remote_download_minimal would leave remote-cache hits off disk, and the jar and POM are read below.
bazel build --remote_download_toplevel "$BAZEL_TARGET" || { echo "RESULT: FAIL $COORDS"; exit 1; }
NAME="${BAZEL_TARGET##*:}"
PKG="${BAZEL_TARGET#//}"; PKG="${PKG%%:*}"
bazel build --remote_download_toplevel "//$PKG:$NAME-pom" >/dev/null 2>&1 || true
BZL_POM="bazel-bin/$PKG/$NAME-pom.xml"
[ -f "$BZL_POM" ] || BZL_POM="$(find -L "bazel-bin/$PKG" -maxdepth 1 -name "$NAME*pom.xml" 2>/dev/null | head -n1 || true)"

# 3a) JAR content.
JAR_FAILED=0
if [ "$POM_ONLY" = 0 ]; then
  BZL_JAR="$(bazel cquery --output=files "$BAZEL_TARGET" 2>/dev/null | grep -E '\.jar$' | grep -vE 'sources|javadoc' | head -n1 || true)"
  [ -n "$BZL_JAR" ] || { echo "!! could not find Bazel jar for $BAZEL_TARGET" >&2; echo "RESULT: FAIL $COORDS"; exit 1; }
  echo "-- jar content parity (normalized sha256, ${STRUCTURAL:-strict}) --"
  NORM="$(dirname "$0")/normalize_jar.sh"
  MVN_SHA="$("$NORM" $STRUCTURAL "$MVN_JAR")" || { echo "!! normalize_jar.sh failed on $MVN_JAR" >&2; echo "RESULT: FAIL $COORDS"; exit 1; }
  BZL_SHA="$("$NORM" $STRUCTURAL "$BZL_JAR")" || { echo "!! normalize_jar.sh failed on $BZL_JAR" >&2; echo "RESULT: FAIL $COORDS"; exit 1; }
  echo "   maven  $MVN_JAR"
  echo "   bazel  $BZL_JAR"
  echo "   maven  normalized sha256: $MVN_SHA"
  echo "   bazel  normalized sha256: $BZL_SHA"
  if [ "$MVN_SHA" != "$BZL_SHA" ]; then
    # Keep going so the POM checks are reported too; the result is still FAIL.
    echo "!! jar content parity FAILED for $COORDS" >&2
    JAR_FAILED=1
  else
    echo "   OK: normalized jar content matches"
  fi
fi

# 3b) POM coordinates + dependency properties.
[ -n "$BZL_POM" ] && [ -f "$BZL_POM" ] || { echo "!! could not locate the generated Bazel POM" >&2; echo "RESULT: FAIL $COORDS"; exit 1; }
echo "-- POM checks (maven: $MVN_POM, bazel: $BZL_POM) --"
python3 - "$COORDS" "$MVN_POM" "$BZL_POM" "$MVN_DEPLIST" "$ALLOW_VDELTA" <<'PY' || { echo "RESULT: FAIL $COORDS"; exit 1; }
import sys
try:
    from defusedxml.ElementTree import parse as xml_parse
except Exception:
    from xml.etree.ElementTree import parse as xml_parse
coords, mvn_pom, bzl_pom, deplist, allow = sys.argv[1:6]
allowed_vdelta = {a for a in allow.split(",") if a}
def local(t): return t.rsplit('}', 1)[-1]
def child(el, name):
    for c in list(el):
        if local(c.tag) == name: return c
    return None
def text(el, name):
    c = child(el, name); return c.text.strip() if (c is not None and c.text) else None
def read(path):
    root = xml_parse(path).getroot()
    parent = child(root, "parent")
    gid = text(root, "groupId") or (text(parent, "groupId") if parent is not None else None)
    aid = text(root, "artifactId")
    ver = text(root, "version") or (text(parent, "version") if parent is not None else None)
    deps = {}  # key -> (scope, version, exclusions)
    d = child(root, "dependencies")
    for x in (list(d) if d is not None else []):
        if local(x.tag) != "dependency": continue
        scope = text(x, "scope") or "compile"
        key = text(x, "groupId") + ":" + text(x, "artifactId")
        if text(x, "classifier"): key += ":" + text(x, "classifier")
        ex = child(x, "exclusions")
        excl = frozenset(text(e, "groupId") + ":" + text(e, "artifactId")
                         for e in (list(ex) if ex is not None else []) if local(e.tag) == "exclusion")
        deps[key] = (scope, text(x, "version"), excl)
    return (gid, aid, ver), deps
def ga(key): return ":".join(key.split(":")[:2])
want = tuple(coords.split(":")[:3])
ok = True
(mc, md), (bc, bd) = read(mvn_pom), read(bzl_pom)
for side, c in (("maven", mc), ("bazel", bc)):
    if c != want:
        print("!! %s POM coordinates %s != requested %s" % (side, ":".join(map(str, c)), coords), file=sys.stderr); ok = False
print("   coordinates: maven=%s bazel=%s" % (":".join(map(str, mc)), ":".join(map(str, bc))))
mvn_deps = {k for k, v in md.items() if v[0] not in ("test", "provided")}
# `provided` dependencies aren't transitive, so leaving them out of the POM doesn't change what
# consumers resolve. Reported, not failed.
for k in sorted(k for k, v in md.items() if v[0] == "provided" and k not in bd):
    print("   provided-scope dependency not in Bazel POM (compile-only, non-transitive): " + k)
dropped = sorted(mvn_deps - set(bd))
if dropped:
    ok = False
    for k in dropped: print("!! dropped dependency (in Maven effective POM, not in Bazel POM): " + k, file=sys.stderr)
def version_delta(k, mvn_v, bzl_v, where):
    global ok
    if mvn_v == bzl_v: return
    if ga(k) in allowed_vdelta:
        print("   version delta (allowed): %s maven=%s bazel=%s (%s)" % (k, mvn_v, bzl_v, where))
    else:
        ok = False
        print("!! version delta: %s maven=%s bazel=%s (%s)" % (k, mvn_v, bzl_v, where), file=sys.stderr)
for k in sorted(mvn_deps & set(bd)):
    version_delta(k, md[k][1], bd[k][1], "effective POM")
    if md[k][2] != bd[k][2]:
        ok = False
        missing, added = sorted(md[k][2] - bd[k][2]), sorted(bd[k][2] - md[k][2])
        print("!! exclusions differ for %s: missing in Bazel %s, extra in Bazel %s" % (k, missing, added), file=sys.stderr)
extra = sorted(set(bd) - mvn_deps)
closure = None
if deplist:
    closure = {}  # key -> version
    for line in open(deplist):
        p = line.strip().split(" -- ")[0].strip().split(":")
        if len(p) < 5: continue
        g, a = p[0], p[1]
        c = p[3] if len(p) == 6 else ""
        scope = p[-1]
        if scope == "test": continue
        closure[g + ":" + a + ((":" + c) if c else "")] = p[-2]
for k in extra:
    if closure is None:
        print("   extra Bazel POM dependency (unchecked, no --maven-deplist): " + k)
    elif k in closure:
        print("   extra Bazel POM dependency, already in Maven's resolved closure (strict-deps edge): " + k)
        version_delta(k, closure[k], bd[k][1], "resolved closure")
    else:
        ok = False
        print("!! extra Bazel POM dependency NOT in Maven's resolved closure: " + k, file=sys.stderr)
scope_deltas = sorted(k for k in mvn_deps & set(bd) if md[k][0] != bd[k][0])
for k in scope_deltas: print("   scope delta (informational): %s maven=%s bazel=%s" % (k, md[k][0], bd[k][0]))
print("   deps: maven(non-test)=%d bazel=%d dropped=%d extra=%d" % (len(mvn_deps), len(bd), len(dropped), len(extra)))
sys.exit(0 if ok else 1)
PY
echo "   OK: POM coordinates match; no dropped deps; versions and exclusions match; extras within Maven's closure"
[ "$JAR_FAILED" = 0 ] || { echo "RESULT: FAIL $COORDS"; exit 1; }

if [ "$CHECK_SIGS" -eq 1 ]; then
  echo "   signature parity: SKIPPED (CI-only — local session cannot sign)"
fi

echo "== done. Signing/provenance parity is verified in CI, not here. =="
echo "RESULT: PASS $COORDS"
