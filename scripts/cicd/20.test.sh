#!/usr/bin/env bash

SCRIPT_DIR="$(cd "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null && pwd)"

source ${SCRIPT_DIR}/00.common.sh
source "${SCRIPT_DIR}/08.build-wheel.sh"

git config --global --add safe.directory '*'

set -u -x

PYTHON="${PYTHON_CMD:-python3}"

source "${SCRIPT_DIR}/05.windows-env.sh"

# No more errors should occur after here
set -e -o pipefail

if [[ -d "dist/" ]]
then
    echo "Removing dist/"
    rm -rf dist/
fi

if [[ -d "build/" ]]
then
    echo "Warning: build/ directory already exists, assuming incremental compilation, reusing build artifacts"
fi

# Now use a virtualenv to run the tests. If the virtualenv already exists, we reuse it
# to avoid frequent rebuilds.

if [[ -d "${SCRIPT_DIR}/../../.env/" ]]
then
    echo "virtualenv already exists, skip creating new venv"
else
    echo "Creating new virtualenv"
    ${PYTHON} -m venv --clear ${SCRIPT_DIR}/../../.env/
fi

if [[ "$(uname)" == MINGW* ]]
then
    VENV_PYTHON="${SCRIPT_DIR}/../../.env/Scripts/python.exe"
else
    VENV_PYTHON="${SCRIPT_DIR}/../../.env/bin/python"
fi

${VENV_PYTHON} -m pip install --upgrade -r dev-requirements.txt

export QDB_TESTS_ENABLED=ON
build_wheel

${VENV_PYTHON} -m pip install --no-deps --force-reinstall dist/quasardb-*.whl

echo "Invoking pytest"

# Forward arguments as an array so quoted args (-k "foo or bar") survive.
# The ${arr[@]+...} guard makes empty-array expansion safe under set -u on
# bash 3.2 (macOS /bin/bash).
TEST_OPTS=("$@")
if [[ ! -z ${JUNIT_XML_FILE-} ]]
then
    TEST_OPTS+=("--junitxml=${JUNIT_XML_FILE}")
fi

pushd tests
exec ${VENV_PYTHON} -m pytest ${TEST_OPTS[@]+"${TEST_OPTS[@]}"}
popd
