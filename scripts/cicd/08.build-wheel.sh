#!/usr/bin/env bash

# Build each wheel with its own counters, even on agents shared by multiple jobs.
build_wheel() (
    if [[ -z "${QDB_COMPILER_LAUNCHER:-}" ]]; then
        "$VENV_PYTHON" -m build -w
        exit
    fi

    local root launcher phase
    root="$(pwd -P)"
    launcher="$QDB_COMPILER_LAUNCHER"
    phase=package
    if [[ "$QDB_TESTS_ENABLED" == ON ]]; then
        phase=test
    fi

    mkdir -p build
    export CCACHE_BASEDIR="$root"
    export CCACHE_STATSLOG="$root/build/ccache-$phase.stats"
    export CCACHE_NAMESPACE="qdb-api-python-$PYTHON_VERSION-$CMAKE_BUILD_TYPE"
    SOURCE_DATE_EPOCH=$(git log -1 --format=%ct "${BUILDKITE_COMMIT:-HEAD}")
    export SOURCE_DATE_EPOCH
    export CMAKE_CXX_COMPILER_LAUNCHER="$launcher"

    case "$(uname)" in
        MINGW*)
            # MSBuild batches sources. Ninja gives ccache one invocation per object.
            export CMAKE_GENERATOR="Ninja Multi-Config"
            CMAKE_CXX_COMPILER_LAUNCHER="$(cygpath -m "$CMAKE_CXX_COMPILER_LAUNCHER")"
            launcher="$(cygpath -u "$launcher")"
            CCACHE_BASEDIR="$(cygpath -m "$CCACHE_BASEDIR")"
            CCACHE_STATSLOG="$(cygpath -m "$CCACHE_STATSLOG")"
            ;;
        *)
            export CCACHE_COMPILERCHECK='%compiler% -dumpmachine; %compiler% -dumpversion'
            local flags="-ffile-prefix-map=\"$root\"=."
            if [[ "$(uname)" == Darwin ]]; then
                flags+=" -ffile-compilation-dir=."
            fi
            export CXXFLAGS="$flags ${CXXFLAGS:-}"
            ;;
    esac

    : > "build/ccache-$phase.stats"
    echo "--- Build $phase wheel"
    local start=$SECONDS
    "$VENV_PYTHON" -m build -w
    echo "--- ccache $phase wheel ($((SECONDS - start))s)"
    "$launcher" --show-log-stats --verbose
)
