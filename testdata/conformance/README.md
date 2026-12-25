# Conformance

Every SDK must pass these files, so that it can continue a run whatever wrote its history.

- `fingerprints.json`: commands and their fingerprints.
- `histories.json`: a small workflow program, the claimed task, and every call that the worker must make.
  The runners are `sdk/conformance_test.go` and `sdk-ts/test/conformance.test.ts`.

Epochs, `started_at`, `retry_delay_ms` and the values of new `now` markers are not compared.
The result of a step is its idempotency key.

`go test ./sdk -run Conformance -update` writes the expected calls again. Review the difference.
