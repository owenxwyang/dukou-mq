#!/bin/sh
# The broker has no runtime dependencies. Maven is optional for JUnit.
set -eu
cd "$(dirname "$0")"
if [ -n "${JAVA_HOME:-}" ]; then
    PATH="$JAVA_HOME/bin:$PATH"
    export PATH
fi
exec python3 -B build.py
