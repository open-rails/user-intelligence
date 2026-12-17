# Open release candidate

`rc/0.21.0` is the next release: billing notices honour the producer's `email_eligible` flag, and a per-message outbox hold (`Config.HoldMessage`) holds individual sends at admission and claim.

Work lands on the one open release candidate named here, never on `master`. An RC is named for the version it becomes and is cut from master; when it merges to master its branch is deleted and this file says none again. See [RELEASING.md](RELEASING.md).
