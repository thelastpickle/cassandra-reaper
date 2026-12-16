# Java captures: RepairScheduleResource

`curl -si` output from Java Reaper 5.2.0-SNAPSHOT without the `Date` header, recorded
2026-12-16 against `../live.sh` (cluster `testcluster`; keyspaces `reaper_test` and
`reaper_inc`; JVM in UTC). Requests are listed in
`go/docs/plans/2026-12-16-rgo-40-api-repair-schedule.md` ("What Java does"). The PATCH captures
were taken in sequence on one schedule (`S1`), so each body reflects the earlier patches.
Schedule ids and dates are only stable within this recording.
