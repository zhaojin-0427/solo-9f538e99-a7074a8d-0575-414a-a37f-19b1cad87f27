# 验证产物

- `selfcheck-report.json` / `summary.md`：最近一次 `scripts/selfcheck.sh` 的稳定报告副本
  （机器可读 / 人读）。
- `run-20261210-075557/`：9/9 全部通过的留存运行目录，含 `report.json`、`summary.md`
  与 `logs/{relay,index,cold}.log`。

复现：

```bash
# 默认使用私有临时目录 /tmp/solo-check.XXXXXXXX，结束自动清理，稳定报告写回本目录
bash ../scripts/selfcheck.sh

# 或指定留存目录（运行时数据目录会在结束后清理，日志与报告保留）
bash ../scripts/selfcheck.sh --output-dir ./manual-run
```

检查覆盖：校验矩阵/幂等/冲突、双端按序送达与摘要、暂停受阻诊断（慢端/最早未确认片/
积压字节/受阻请求数/最长等待/PID/RSS/诊断不挂起）、暂停期热修与带积压回滚、冷备进程
停启恢复、128 MiB 并发零失败与 300ms/48MiB/8MiB 门槛。详见仓库根 `README.md` 第 6 节。
