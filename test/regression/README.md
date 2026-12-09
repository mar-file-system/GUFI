# Regression Tests

This directory contains regression tests for GUFI.

## Usage

Most regression tests compare a Bash script's output with a corresponding
`.expected` file. Some tests also use helper files, such as Python scripts.
CMake copies test files to `test/regression` in the build directory and
substitutes build-specific values in script templates. The test files
will not be installed.

Always run the test scripts located in the build directory, not the
ones located in the source directory. To run all tests (including
non-regression tests), run `ctest` or `make test`. To run a single
test, run the test script directly. All test scripts should pass when
running from any writable directory that allows for extended
attributes to be applied to filesystem entries. Note that some tests
require `sudo`. All other tests should pass with or without `sudo`.

Each test script sources `setup.sh` to create and enter its own temporary
working directory. An exit trap removes that directory when the script exits.
A test that compares output writes `<name>.out` in the directory you
launched it from. A successful comparison removes the report. A mismatch
leaves it there for review. Different tests can run in parallel from the
same directory. Use separate launch directories for concurrent copies of
the same test because both write the same report name.

## Useful Utilities

- [`setup.sh`](setup.sh.in) contains common functions, variables, setup code, cleanup code, etc.
    - `replace`: replaces environment-specific text with common text,
      such as the actual path to an executable with the name
        - When adding a new test, add variables containing patterns to
          replace and modify this function to do the replacement

    - `run_sort`: runs the given command, printing the command as well
      as the sorted output, passed into `replace`

    - `run_no_sort`: runs the given command, printing the command as
      well as the unsorted output, passed into `replace`

- [`generatetree.sh`](generatetree.sh.in) generates a fixed source tree with known properties
    - This is the most commonly used script/tree
    - This is generally automatically called through sourcing `setup.sh`

- [`rollup_tree.sh`](rollup_tree.sh.in) generates a fixed tree with known properties for
  testing rollups with
    - Requires `sudo`

- [`gufi_tool.py`](gufi_tool.py.in) fakes entry points into Python tools in order to use
  a test configuration file instead of the real one

- [`os_specific.sh`](os_specific.sh.in) OS specific values and functions go here

## Test Script Structure
1. `#!/usr/bin/env bash`
2. License
3. `set -e`
4. `. @CMAKE_CURRENT_BINARY_DIR@/setup.sh 1`
    - Pass in `0` if the source tree and index do not need to be generated
5. Define where the output will be written to
    - `OUTPUT="${TEST_PARENT}/<name>.out"`
6. Define other variables
7. Create any additional fixtures inside the temporary working directory
    - Keep the `EXIT` trap installed by `setup.sh`. Replacing it disables
      automatic cleanup of the temporary directory.
8. Run tests in a subshell
    - Use `run_sort`/`run_no_sort` to print commands and their outputs
    - `tee` all output to `"${OUTPUT}"`
9. `@DIFF@ @CMAKE_CURRENT_BINARY_DIR@/<name>.expected "${OUTPUT}"`
10. `rm "${OUTPUT}"`
    - This only happens if `@DIFF@` returned 0

## Adding a New Test Script

1. Create `<name>.sh.in` in this directory and make it executable with
   `chmod +x <name>.sh.in`.
2. Create an empty `<name>.expected` file in the same directory.
3. Add both files to Git.
4. Add `<name>` to the list for that kind of test in
   [`CMakeLists.txt`](CMakeLists.txt).
5. Write the test script following [Test Script Structure](#test-script-structure).
6. Run `make` from the build directory to generate `test/regression/<name>.sh`.
7. From the build directory, run `test/regression/<name>.sh`. On the first
   run, any output will differ from the empty expected file.
8. Review `<name>.out` in the build directory. Never edit generated `.out`
   files by hand. If the output is wrong, fix the test or the code, rebuild,
   and rerun.
9. Once the output is correct, copy `<name>.out` over the source
   `test/regression/<name>.expected`. Run `make` again and rerun the script
   to confirm it passes.
10. If available, run `make shellcheck` from the build directory.
11. When you are satisfied with the tests and their expected output, stage the
    script, expected file, and CMake change. Then commit and push.
