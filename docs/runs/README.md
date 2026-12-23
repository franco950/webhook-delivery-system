# Run reports

The runs referred to in the main README. Each folder holds the HTML report for that run (open `report.html` in a browser), and a CPU profile (`cpu.pprof`) where one was taken. Profiles open with `go tool pprof -top cpu.pprof` or `go tool pprof -http=:8081 cpu.pprof`.

Run numbers match the main README. Earlier runs (1–47) and the raw CSV logs behind each report aren't included; the CSV file names listed at the bottom of each report refer to those logs.

| Run | Date | Load | What changed | Headline |
|---|---|---|---|---|
| [48](run48/report.html) | 4 Oct 2026 | 750 events/s, 1,142 endpoints | Rate raised from 181/s, 40 fixed lanes per endpoint | Fraud vendor capped near 267 deliveries/s by its 40 lanes: 358 refused |
| [49](run49/report.html) | 5 Oct 2026 | 760 events/s | Lanes resize at runtime (+10 per resize) | Every resize waited for the logger's 1 s sleep: 6,164 refused |
| [50](run50/report.html) | 5 Oct 2026 | 780 events/s | Logger and retry helper wake on a resize | Pauses down to one request, nothing refused |
| [51](run51/report.html) | 6 Oct 2026 | 785 events/s | Every endpoint starts at 5 lanes instead of 40 | Goroutines −81%, memory −70%, everything delivered |
| [56](run56/report.html) | 6 Oct 2026 | 1,200 events/s, 250 s | Repeat of run 55 with a CPU profile | 666,977 deliveries, none refused; scheduler a third of CPU |
| [57](run57/report.html) | 6 Oct 2026 | 3,000 events/s, 100 s | Rate raised to the brief's peak | +10 lane growth too slow: 1,604 refused during the ramp |
| [59](run59/report.html) | 6 Oct 2026 | 3,000 events/s | Lanes double instead of +10 | Growth in 7 steps; 601 refused, all at resize moments |
| [60](run60/report.html) | 7 Oct 2026 | 200 events/s, 75 s | Current code (after cleanup) | Normal day: all 33,522 delivered |
| [61](run61/report.html) | 7 Oct 2026 | 3,000 events/s, 100 s | Current code (after cleanup) | Busiest day: 538 refused (resizes and one ~150 ms stall), 0 ordering violations |
| [62](run62/report.html) | 2 Dec 2026 | 200 events/s, 75 s | v2: events go through PostgreSQL 18 | All 33,522 delivered, none twice, 0 ordering violations; first attempt p99 (excl. ERPs) 0.88 s → 1.75 s |
| [66](run66/report.html) | 5 Dec 2026 | 200 events/s, 75 s | Killed mid-run and restarted (also run 65, killed late) | 196 interrupted deliveries finished after the restart; nothing lost, nothing delivered sent again, 0 ordering violations |
| [70](run70/report.html) | 5 Dec 2026 | 3,000 events/s trace, 100 s | v2 baseline at the busiest day; no-response attempts now count as failures | All 666,302 accounted for, 0 ordering violations; ingest ~520 events/s, first attempt median 5 s |
| [75](run75/report.html) | 8 Dec 2026 | 3,000 events/s trace, 100 s (also runs 71–74 at 200 events/s) | The poll made cheaper in four steps: per-event fan-out, partial indexes, claim and read in one statement, whole fan-out in one statement | Poll 6 ms → 1 ms; first attempt median (excl. ERPs) 5 s → 9 ms, 0 refused, 0 ordering violations; ingest ~633 events/s is now the limit |
| [97](run97/report.html) | 21 Dec 2026 | 3,000 events/s, 10 min (runs 95–97) | First 10-minute runs; `max_wal_size` 1 GB → 16 GB, then lz4 WAL compression | 55 forced checkpoints → none; ingest 155 s → 33 s behind at minute 9; first attempt p99 (excl. ERPs) 12.5 s → 10.0 s; 0 ordering violations |
| [100](run100/report.html) | 21 Dec 2026 | 3,000 events/s, 10 min (runs 98–100) | `pg_stat_statements` on; time-ordered UUIDv7 keys | 1.06 → 0.93 ms of database time per event; ingest 7 s behind at minute 9; first attempt p99 (excl. ERPs) 6.97 s; 0 ordering violations |
| [104](run104/report.html) | 22 Dec 2026 | 3,000, 1,500 and 2,250 events/s, 10 min (runs 101–104) | Bank flush with one owner; 7,000-connection limit (reverted); same traffic at lower rates | First attempt p99 (excl. ERPs) 577 ms at 1,500/s, 1.54 s from minute 2 at 2,250/s; 3,000/s is CPU-bound on this laptop; 0 ordering violations |
