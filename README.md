# clawhunt-2129-retry-policy

ClawHunt #2129 样品仓（任务编码 【S5-GW-017】): 会员空间平台 · 上游超时与重试：可重试错误分类、指数退避与总时限。

实现模型网关的 RetryPolicy：可重试错误分类、指数退避加全抖动、总时限贯穿所有尝试。参数从功能路由读取：max_retries 默认 2、基础间隔 500 毫秒、普通退避单次间隔上限 4 秒（429 的 Retry-After 是例外，单次等待最长 10 秒）；总时限用路由的 timeout_ms，每次上游调用受剩余时限约束，超时后返回的 200 不判成功，退避前先判断等待时长是否超出剩余预算，超出时不等待、直接返回 504 UPSTREAM_TIMEOUT；剩余时间不足 1 秒时不再重试，直接返回 504 UPSTREAM_TIMEOUT。429 的 Retry-After 超过 10 秒时只返回 fallback=True（“应转备用厂商”的信号，备用厂商调用本身不在本单样品内、未实现）。

## 错误分类

完整分类表见 data/error_classification.md。摘要：

- 可重试：连接超时、非流式读超时、HTTP 429（遵守 Retry-After，最多等 10 秒，超过只返回 fallback=True 转备用信号，备用厂商调用本身未实现）、500 / 502 / 503 / 504。
- 不可重试：400、401、403、CONTENT_FILTERED、上下文超长。
- 未列出的状态与错误种类一律不可重试。
- 普通退避单次上限 4 秒；429 的 Retry-After 是例外，单次等待最长 10 秒。

## 文件

- src/retry_policy.py：RetryPolicy（异步执行、asyncio.sleep 等待、可注入时钟）
- src/error_table.py：错误分类表（唯一真相源）与 classification_table()
- src/fake_time.py：FakeClock 与记录型 sleep（测试用，不真实等待）
- src/mock_upstream.py：脚本化上游 mock（按脚本返回状态/错误，记录每次调用）
- retry_config.yaml：默认参数（max_retries 2、基础 500 毫秒、上限 4 秒）
- data/error_classification.md：错误分类表
- scripts/mutation_check.py：变异自证（11 个变异均须被对应检查抓住）
- tests/test_retry.py：测试套件（含 4 条平台验收标准与 M1–M3、M10、M13 返工测试）

## 运行与测试

```bash
bash setup.sh
```

一键自测分三步：1/3 pytest；2/3 变异自证；3/3 MANIFEST 核验。全部通过打印 `SELFTEST: PASS`。首次运行会自动建仓内 `.venv` 并安装 pytest。

也可直接跑：

```bash
python3 -m pytest -q tests/                 # 测试套件
python3 -m src.error_table                  # 打印错误分类表
python3 scripts/mutation_check.py           # 变异自证（11 个变异均须被抓住）
```

## 返工说明（第 25 批 GPT 裁决 M1–M3，第二轮 M10，第三轮 M13）

- M1 硬时限：每次上游调用受剩余时限约束（asyncio.wait），调用耗尽总时限后返回的 200 不判成功，直接返回 504 UPSTREAM_TIMEOUT；见 test_m1_late_200_after_deadline_is_not_success、test_m1_slow_upstream_real_time_is_cut_off_at_deadline、test_m1_slow_second_attempt_is_cut_off。
- M2 退避前预算检查：退避前判断等待时长是否超出剩余预算，超出时不等待、直接返回 504 UPSTREAM_TIMEOUT；见 test_m2_wait_exceeding_remaining_budget_is_skipped（反向测试）与 test_m2_wait_within_budget_still_waits_and_retries（对照）。
- M3 备用厂商信号：fallback=True 只是“应转备用厂商”的信号，备用厂商调用本身不在本单样品内、未实现；普通退避单次上限 4 秒，429 的 Retry-After 例外最长 10 秒；见 test_m3_retry_after_exception_up_to_10s_above_4s_cap、test_m3_fallback_is_signal_only_no_fallback_call_made。
- M10 取消不合作反例：task.cancel() 后不再无界 await；上游吞掉取消异常、继续睡时，网关按时返回 504 UPSTREAM_TIMEOUT，结果置 cleanup_pending=True，被取消的任务留在 _pending_cleanup 中由完成回调受控清理；见 test_m10_noncooperative_cancel_returns_promptly（第三轮已收紧：1000 毫秒总预算下耗时断言为 elapsed < 1.3 秒）。
- M13 取消清理移出关键路径：总时限耗尽后 task.cancel() 立即返回 504，不再等 0.5 秒宽限期（宽限期会让 1000 毫秒预算在约 1.5 秒才返回）；取消清理异步处理，被取消的任务留在 _pending_cleanup 中，完成回调 _drop_pending_cleanup 消费其结果/异常并移除任务引用；见 test_m13_cancel_cleanup_is_async_no_grace_wait（1000 毫秒总预算，elapsed < 1.3 秒，300 毫秒调度容差）。

## 验收标准对照

1. 上游 mock 依次返回 503、503、200 时，调用成功且日志中 attempt_no 为 1、2、3：见 test_ac1_503_503_200_succeeds_with_attempt_no_1_2_3。
2. 上游返回 400 时只调用 1 次：见 test_ac2_400_calls_once。
3. 429 携带 Retry-After 为 3 秒时，下一次尝试的等待时长不少于 3 秒：见 test_ac3_429_retry_after_3s_waits_at_least_3s（可注入时钟断言等待时长）。
4. 剩余时限不足 1 秒时不再重试并返回 504 UPSTREAM_TIMEOUT：见 test_ac4_503_503_200（总时限 2500 毫秒、每次上游调用耗 700 毫秒 fake 时间，第二次调用后剩余 780 毫秒，停在 504）与 test_ac4_remaining_under_1s_before_first_retry。

## 边界与接线点

- 样品用脚本化 mock 上游与 FakeClock，未接真实功能路由与真实上游厂商；生产接线时把路由参数（max_retries、timeout_ms）与真实上游调用换进来，接口形状不变，接线点是 RetryPolicy 构造参数与 execute() 的 call 参数。
- 429 的 Retry-After 超过 10 秒时样品只返回 fallback=True（“应转备用厂商”的信号）；备用厂商的调用本身不在本单样品内、未实现，由调用方按信号另行接线。
- 普通退避单次上限 4 秒；429 的 Retry-After 是例外，单次等待最长 10 秒。
- 退避等待用 asyncio.sleep，不阻塞事件循环；测试用可注入 sleep，不真实等待。
- 全部数据均为虚构，不含真实个人信息、企业信息与客户名称。
