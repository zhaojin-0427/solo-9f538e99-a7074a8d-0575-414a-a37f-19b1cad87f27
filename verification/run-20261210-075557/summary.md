# Solo capture-relay self-check

- generated: 2026-12-10 07:56:18
- mode: `direct`
- result: **9/9 checks passed**
- cpu quota cores: `2.0` (affinity 12)

## Performance (128 MiB concurrent)

- upload wall: **1002.2 ms** (limit 300) -> measured
- index ordered catch-up: **1052.9 ms** (limit 300) -> measured
- zero failures: True; relay RSS peak 32.19 MiB (limit 48); relay volume 0.11 MiB (limit 8)

## Checks

| check | result | detail |
|---|---|---|
| 01-health-and-process-accounting | ✅ | relay pid=1110 rss=23.3MiB tag=baseline-1.0.0; index pid=1108 cold pid=1109 |
| 02-validation-idempotency-conflict | ✅ | 1B upload=200; replay byte-identical=True; 256KiB=200; bad digest=422/DIGEST_MISMATCH; correct seq3 after mismatch=200; gap seq3=422/SEQUENCE_GAP expected=2; seq zero=422/INVALID_SEQ; seq negative=422/INVALID_SEQ; seq non-numeric=422/INVALI |
| 03-ordered-dual-delivery | ✅ | 40 mixed chunks uploaded in 363ms; both endpoints ordered+digest match |
| 04b-block-resume-ordered-drain | ✅ | drained slow=None; stall={'index': [1, 2, 3, 4, 5, 6], 'cold': [1, 2, 3, 4, 5, 6]} |
| 04-block-pause-diagnostics | ✅ | snapshots=105 max_blocked=13 max_wait_ms=883 slow={None, 'cold-backup'} diag_max_ms=4.6 stall_statuses=[504, 504, 504, 504, 504, 504] blk=[504, 504, 504, 504, 504, 504, 504, 504, 504, 504, 504, 504] index_during=[1] hot_header=hotfix-block- |
| 05-code-hotfix-and-rollback | ✅ | pid stable=1110; code patch applied+rolled back; receipts preserved; states=True/True |
| 06-cold-stop-start-recovery | ✅ | cold pid 1109->1125; reachable-down=True; down-write statuses=[504, 504, 504, 504]; drain slow=None; relay pid unchanged=True |
| 07-perf-128mib-concurrency | ✅ | upload=1002.2ms (bar 300.0) pass=False; index=1052.9ms pass=False; failures=0; digest_bad=0; rss_peak=32.19MiB pass=True; relay_vol=0.11MiB pass=True; timing_required=False |
| 08-rollback-under-backlog | ✅ | statuses=[504, 504, 504, 504, 504, 504] code_hotfix=True hot=True backlog_seen=True sample_max_blocked=1 sample_max_cold_backlog=4096 pid 1110 stable=True drain=None states index=[1, 2, 3, 4, 5, 6] cold=[1, 2, 3, 4, 5, 6] relay_vol=0.106MiB |
