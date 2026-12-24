#!/usr/bin/env bash

if [ -f $HOME/.bashrc ]
then
    source $HOME/.bashrc
fi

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
    case "$(uname)" in
        MINGW*)
            # MSBuild batches sources. Ninja gives ccache one invocation per object.
            export CMAKE_GENERATOR="Ninja Multi-Config"
            export CMAKE_CXX_COMPILER_LAUNCHER="$(cygpath -m "$launcher")"
            launcher="$(cygpath -u "$launcher")"
            export CCACHE_BASEDIR="$(cygpath -m "$root")"
            export CCACHE_STATSLOG="$(cygpath -m "$CCACHE_STATSLOG")"
            ;;
        *)
            export CMAKE_CXX_COMPILER_LAUNCHER="$launcher"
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
