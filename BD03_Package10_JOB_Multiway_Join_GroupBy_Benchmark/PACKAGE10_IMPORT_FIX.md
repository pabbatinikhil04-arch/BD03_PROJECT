# Package 10 import fix

## Observed failure
`ModuleNotFoundError: No module named 'scripts.package10_core'` happened during unit-test import.

## Root cause
The project root already has a top-level `scripts` directory. The test imported `scripts.package10_core`, which is ambiguous when tests are launched from the project root.

## Fix
The test now inserts the Package 10 `scripts` directory (computed relative to the test file) into `sys.path` and imports `package10_core` directly. This matches the Spark driver import (`from package10_core import ...`) and the `--py-files` deployment of the standalone module. The launcher also changes into the Package 10 directory before running the tests.

Only Python module resolution and launcher working-directory handling changed. Benchmark workload definitions, strategies, thresholds, correctness checks, and timing logic are unchanged.
