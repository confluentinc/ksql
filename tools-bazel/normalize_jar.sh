#!/usr/bin/env bash
# Prints a content sha256 for one jar, ignoring the build envelope: META-INF/maven/**, git.properties,
# volatile MANIFEST.MF lines, zip timestamps and entry order.
#   normalize_jar.sh <jar>               class and resource bytes verbatim
#   normalize_jar.sh --structural <jar>  classes compared by normalized `javap -v -p`
# --structural exists because Bazel's newer javac writes byte-different but equivalent classes; it drops
# constant-pool indices, lambda numbering and debug-only attributes. Needs javap (JAVAP, JAVA_HOME or PATH).
set -euo pipefail
MODE=strict
if [ "${1:-}" = "--structural" ]; then MODE=structural; shift; fi
JAR="$1"
WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT

# Portable sha256: GNU coreutils `sha256sum` (Linux/CI) or `shasum -a 256`
# (a stock macOS ships shasum, not sha256sum). Both print "<hash>  <name>".
_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$@"
  else
    shasum -a 256 "$@"
  fi
}
unzip -q -o "$JAR" -d "$WORK"

# Drop Maven-injected metadata.
rm -rf "$WORK/META-INF/maven" "$WORK/git.properties"

# Normalize the manifest: strip volatile lines, sort the remainder.
MF="$WORK/META-INF/MANIFEST.MF"
if [ -f "$MF" ]; then
  grep -avE '^(Build-Jdk|Build-Jdk-Spec|Created-By|Built-By|Bnd-LastModified|Tool|Archiver-Version|Commit-ID|Java-Version|Target-Label|Injecting-Rule-Kind):' "$MF" \
    | sed '/^[[:space:]]*$/d' | LC_ALL=C sort > "$MF.norm" || true
  mv "$MF.norm" "$MF"
  # A manifest left with only "Manifest-Version" carries no content.
  if ! grep -qv '^Manifest-Version:' "$MF"; then rm -f "$MF"; fi
fi

if [ "$MODE" = structural ]; then
  JAVAP="${JAVAP:-}"
  if [ -z "$JAVAP" ]; then
    if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/javap" ]; then JAVAP="$JAVA_HOME/bin/javap"; else JAVAP="$(command -v javap)"; fi
  fi
  # One disassembly of all classes in path order, batched to limit JVM start-ups. The paths stay
  # in the listing, so a moved class still differs.
  ( cd "$WORK" && find . -name '*.class' | LC_ALL=C sort ) > "$WORK.classes"
  if [ -s "$WORK.classes" ]; then
    ( cd "$WORK" && tr '\n' '\0' < "$WORK.classes" | xargs -0 -n 500 "$JAVAP" -v -p ) \
      | awk '
          /^Classfile |^  Last modified |^  (MD5|SHA-256) checksum |^  Compiled from |^SourceFile: / { next }
          /^Constant pool:$/ { in_cp = 1; next }
          in_cp && /^\{$/ { in_cp = 0 }
          in_cp { next }
          skip_ind {
            match($0, /^ */)
            if (RLENGTH > skip_ind) next
            skip_ind = 0
          }
          /^ +(LineNumberTable|LocalVariableTable|LocalVariableTypeTable):$/ {
            match($0, /^ */); skip_ind = RLENGTH; next
          }
          { print }' \
      | sed -E -e 's/#[0-9]+/#/g' -e 's/^(  interfaces: .*), attributes: [0-9]+$/\1/' -e 's/lambda\$([A-Za-z0-9_]+)\$[0-9]+/lambda$\1$N/g' \
          -e 's/  +/ /g' > "$WORK/classes.javap"  # javap pads columns by index width
    cp "$WORK.classes" "$WORK/classes.list"
    ( cd "$WORK" && tr '\n' '\0' < "$WORK.classes" | xargs -0 rm -f )
  fi
  rm -f "$WORK.classes"
fi

# Digest: "relpath  sha256(content)" for every file, sorted, then hash the list.
( cd "$WORK" && find . -type f | LC_ALL=C sort | while read -r f; do
    printf '%s  %s\n' "${f#./}" "$(_sha256 "$f" | cut -d' ' -f1)"
  done ) | _sha256 | cut -d' ' -f1
