#!/usr/bin/env bash
# The suite against both supported drizzle-orm lines, strictly one after the other: 0.45 (the root
# devDependency, jest.config.js) and 1.0 (test-deps/drizzle-1, jest.drizzle-1.config.js). Each run
# goes through jest-groups (groups of at most 300 tests, 2 workers) and must have no skipped tests.
# Runs under scripts/with-postgres.sh, which provides PG_TEST_URL to both runs.
set -euo pipefail
jest-groups --out .jest-report.json -- node_modules/.bin/jest
jest-assert-no-skipped .jest-report.json
jest-groups --out .jest-report.drizzle-1.json -- node_modules/.bin/jest --config jest.drizzle-1.config.js
jest-assert-no-skipped .jest-report.drizzle-1.json
