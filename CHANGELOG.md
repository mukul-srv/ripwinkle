# Changelog

## 1.1.0

First published release: server binaries, a container image and the npm package.

### Changed

- The project is now **Ripwinkle** (was Stepwell). Module `github.com/mukul-srv/ripwinkle`, settings `RIPWINKLE_*`, header `Ripwinkle-Protocol`, metrics `ripwinkle_*`, table `ripwinkle_effects`.

### Added

- Dashboard pages for the overview, runs (filters and bulk actions), one run (timeline, signals, fork), schedules, queues and workers.
- Dismiss dead runs, so that retention can prune them.
- `RIPWINKLE_RETENTION`, pausing of schedules, an audit log line for admin writes, metrics for waiting time and live workers, sample Prometheus alerts.
- API: run summaries and more filters, signals of a run, overview and caller information, limits on event reads.
- Both SDKs: `Retry`, `Fork`, `Dismiss`, `List`, `SetSchedule`, `DeleteSchedule`, `SetQueue`.

### Upgrading from an unreleased build

1. Stop every old server and worker. A late old worker would create `stepwell_effects` again.
2. Let the old HTTP spool empty, or move it.
3. Rename the `STEPWELL_*` settings; the server refuses to start while one is set.
4. Start the new server in a quiet period. Migration 004 builds indexes on `runs`, and reads and writes of runs wait until it ends: 13 to 16 s on 1 million runs.

With Docker Compose, the volume and database names are new: move the database.
