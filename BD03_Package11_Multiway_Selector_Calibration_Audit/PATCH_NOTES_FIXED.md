# Package 11 fixed build — import path

## Root cause
The test module imported `scripts.package11_core`. The main project checkout has a separate top-level `scripts` package, so Python could resolve that package instead of Package 11's local `scripts` directory.

## Changes
- `tests/test_package11_core.py` inserts this package's own `scripts` directory at the front of `sys.path` and imports `package11_core` directly.
- `run_package11.sh` prepends the package-local `scripts` directory to `PYTHONPATH`.
- README documents the import-path fix.
- Selector audit logic and input/output schema are unchanged.

## Validation to run after extraction
Run `bash BD03_Package11_Multiway_Selector_Calibration_Audit/run_package11.sh` from the project root in WSL. The package should pass its Python unit tests and then read the latest completed Package 10 output.
