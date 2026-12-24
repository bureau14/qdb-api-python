#!/usr/bin/env bash
# Summarize only compiler and cache-key diagnostics. Do not upload source data.
set -u
phase=$1
log=build/trace-$phase.log
echo "--- ccache diagnostic $phase"
grep -E 'Compiler option .*unsupported|[Uu]nsupported compiler option|[Uu]nsupported option' "$log" | sed 's/^.*] //' | sort | uniq -c
grep 'Command line:' "$log" | grep -Ei 'TryCompile|CMakeScratch' | head -1
grep 'Command line:' "$log" | grep -i 'logger.cpp' | head -1
find "build/debug-$phase" -iname '*logger.cpp.obj*ccache-log' -print | while read -r f; do
    echo "$f"
    grep -Ei 'Manifest key|Result key|Result:|compiler check|[Ff]ailed|[Tt]imeout|[Ww]orking directory|[Rr]etrieved|[Ss]tored|[Nn]ot found|[Pp]reprocessor|Source file:|[Nn]o .*entry' "$f" | grep -v 'Config:'
done
find "build/debug-$phase" -iname '*logger.cpp.obj*ccache-input*' -print | while read -r f; do
    sha256sum "$f"
    if [[ "$f" == *.text ]]; then
        sed '/=== PREPROCESSOR/,$d' "$f" | head -100
    fi
done
grep 'Command line:' "$log" | grep -Ei 'TryCompile|CMakeScratch' | grep -oE '/Z[iI7]' | sort | uniq -c
grep 'Result: ' "$log" | sed 's/.*Result: //' | sort | uniq -c
exit 0
