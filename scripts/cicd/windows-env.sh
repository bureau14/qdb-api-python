#!/usr/bin/env bash

# Import the VS developer environment into Git Bash for both wheel builds.
load_msvc_environment() {
    local arch bits tools changes line
    bits=$("$PYTHON" -c 'import struct; print(8 * struct.calcsize("P"))') || return 1
    case "$bits" in
        64) arch=amd64 ;;
        32) arch=x86 ;;
        *) echo "Unsupported Python architecture: $bits" >&2; return 1 ;;
    esac

    tools="/c/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools/Common7/Tools"
    changes=$(
        set -o pipefail
        cd "$tools" || exit 1
        cmd //C "VsDevCmd.bat -host_arch=amd64 -arch=$arch && bash -c printenv" |
            sort | comm -13 <(printenv | sort) -
    ) || return 1

    # Ignore the VsDevCmd banner and keys that are invalid in Bash.
    while IFS= read -r line; do
        if [[ "$line" =~ ^[a-zA-Z_][a-zA-Z0-9_]*= ]]; then
            export "$line"
        fi
    done <<< "$changes"
}

if [[ "$(uname)" == MINGW* ]]; then
    set +x
    load_msvc_environment || exit 1
    set -x
fi
