# Python tooling dependency had no Python 3.14 wheel

- Fix / issue: PR #1601, Python mutation tooling check.
- Symptom: dependency installation failed before any Python tests ran; the coverage
  upload then failed because no report existed.
- Trigger: binary-only installation of PyYAML 6.0.2 on the Ubuntu runner's CPython 3.14.
- Root cause: the newly added pin lacked a wheel compatible with the job's interpreter.
  Every pinned dependency must be installable under the job's binary-only policy.
  PyYAML 6.0.3 supplies the required wheel and preserves the exact version pin.
- Why tests missed it: the workflow parsing tests consumed an already installed YAML
  library; they did not exercise dependency resolution for the runner's interpreter.
- Regression check: run pip's real resolver with the runner's target tags:

  ```sh
  python3 -m pip download --disable-pip-version-check --only-binary :all: --no-deps \
    --python-version 314 --implementation cp --abi cp314 \
    --platform manylinux2014_x86_64 --dest build/ci-python-tooling/wheels \
    coverage==7.17.3 PyYAML==6.0.3
  ```

  The independent oracle is availability of binary distributions matching CPython 3.14
  on Linux x86-64. The command succeeds with 6.0.3; substituting 6.0.2 fails with
  `No matching distribution found`. This rejects a pin that cannot reach the tests.
  Run the Python tooling suite and branch-coverage threshold with the new dependency
  installed to check its consumers. No executable logic changed for mutation testing.
- Lesson: verify wheel availability for the runner's interpreter when adding a binary-only
  dependency pin; see the [lesson fragment](../lessons.d/python-tooling-pyyaml-wheel.md)
  collected into [LESSONS.md](../LESSONS.md).
