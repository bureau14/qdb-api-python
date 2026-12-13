#!/usr/bin/env python3
"""Hands this repository's pipeline, .buildkite/pipeline.yml, to the runner of qdb_pipeline
(.buildkite/tools, whose README says what the file may write).

    python3 .buildkite/pipeline.py generate    # print the pipeline
    python3 .buildkite/pipeline.py check       # validate it
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "tools"))
from qdb_pipeline import generate_pipeline, run  # noqa: E402

if __name__ == "__main__":
    run(generate_pipeline)
