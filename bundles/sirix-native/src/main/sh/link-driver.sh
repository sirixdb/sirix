#!/bin/sh
# SPDX-License-Identifier: BSD-3-Clause
# Link driver for libsirix (NATIVE-504, NATIVE-507; spec/NATIVE-embedded-c-api.md).
#
# native-image runs this in place of the C compiler (--native-compiler-path). Every invocation
# but the final shared link is passed to the real compiler unchanged. GraalVM's own link exports
# its isolate, JNI and entry-point symbols through a version script; the published binary must
# export the functions of include/sirix.h and nothing else. So the final link runs twice, from the
# same object and the same static libraries:
#
#   probe    GraalVM's command with only the output replaced (SIRIX_NATIVE_PROBE, optional)
#   product  the same command with our export list, the C facade and the SONAME
#
# The preview facade calls nothing in the image yet, and the link collects unreferenced sections:
# without a root the published binary would be the facade alone. Every symbol GraalVM's list
# exports therefore stays a required link root of the product; it is linked in, not exported.
#
# native-image clears the environment; the build forwards these variables with -E.
#   SIRIX_NATIVE_CC       absolute path of the real C compiler
#   SIRIX_NATIVE_EXPORTS  version script with the exported symbols
#   SIRIX_NATIVE_FACADE   object file of the C facade
#   SIRIX_NATIVE_SONAME   SONAME of the published binary
#   SIRIX_NATIVE_PROBE    output of the probe link; empty or unset for none
#   SIRIX_NATIVE_LINK_LOG file that receives both link commands; empty or unset for none
set -eu

fail() {
  echo "link-driver: $*" >&2
  exit 1
}

cc=${SIRIX_NATIVE_CC:-}
[ -n "$cc" ] || fail 'SIRIX_NATIVE_CC is not set'

shared=0
for argument in "$@"; do
  [ "$argument" != -shared ] || shared=1
done
[ "$shared" -eq 1 ] || exec "$cc" "$@"

exports=${SIRIX_NATIVE_EXPORTS:-}
facade=${SIRIX_NATIVE_FACADE:-}
soname=${SIRIX_NATIVE_SONAME:-}
probe=${SIRIX_NATIVE_PROBE:-}
log=${SIRIX_NATIVE_LINK_LOG:-}
[ -n "$exports" ] || fail 'SIRIX_NATIVE_EXPORTS is not set'
[ -n "$facade" ] || fail 'SIRIX_NATIVE_FACADE is not set'
[ -n "$soname" ] || fail 'SIRIX_NATIVE_SONAME is not set'
[ -f "$exports" ] || fail "export list is not a file: $exports"
[ -f "$facade" ] || fail "facade object is not a file: $facade"

# Refuse a command this driver does not understand rather than publish GraalVM's export list.
scripts=0
outputs=0
previous=
graalvm_list=
for argument in "$@"; do
  case $argument in
    -Wl,--version-script,*)
      scripts=$((scripts + 1))
      graalvm_list=${argument#-Wl,--version-script,}
      ;;
    -Wl,--version-script=*)
      scripts=$((scripts + 1))
      graalvm_list=${argument#-Wl,--version-script=}
      ;;
  esac
  [ "$previous" != -o ] || outputs=$((outputs + 1))
  previous=$argument
done
[ "$scripts" -eq 1 ] || fail "expected one version script in the shared link, found $scripts"
[ "$outputs" -eq 1 ] || fail "expected one output in the shared link, found $outputs"
[ -f "$graalvm_list" ] || fail "GraalVM's export list is not a file: $graalvm_list"

# GraalVM's list names one symbol per line, quoted or not, each ending in a semicolon.
roots=$(sed -n 's/^[[:space:]]*"\{0,1\}\([A-Za-z_][A-Za-z0-9_]*\)"\{0,1\};[[:space:]]*$/\1/p' "$graalvm_list")
[ -n "$roots" ] || fail "GraalVM's export list names no symbol: $graalvm_list"

record() {
  [ -n "$log" ] || return 0
  {
    echo "== $1"
    shift
    for argument in "$@"; do
      printf '%s\n' "$argument"
    done
  } >>"$log"
}

# link MODE ARGUMENT...: rebuild the argument list in place, one argument at a time.
link() {
  mode=$1
  shift
  remaining=$#
  previous=
  while [ "$remaining" -gt 0 ]; do
    argument=$1
    shift
    remaining=$((remaining - 1))
    replacement=$argument
    if [ "$mode" = probe ]; then
      [ "$previous" != -o ] || replacement=$probe
    else
      case $argument in
        -Wl,--version-script,* | -Wl,--version-script=*) replacement="-Wl,--version-script,$exports" ;;
      esac
    fi
    previous=$argument
    set -- "$@" "$replacement"
  done
  if [ "$mode" = product ]; then
    for root in $roots; do
      set -- "$@" "-Wl,--require-defined=$root"
    done
    set -- "$@" "$facade" "-Wl,-soname,$soname"
  fi
  record "$mode" "$@"
  "$cc" "$@"
}

[ -z "$log" ] || : >"$log"
[ -z "$probe" ] || link probe "$@"
link product "$@"
