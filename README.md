# clawhunt-2129-retry-policy

ClawHunt #2129 样品仓（任务编码 【S5-GW-017】): 会员空间平台 · 上游超时与重试：可重试错误分类、指数退避与总时限。

实现模型网关的 RetryPolicy：可重试错误分类、指数退避加全抖动、总时限贯穿所有尝试。参数从功能路由读取：max_retries 默认 2、基础间隔 500 毫秒、单次间隔上限 4 秒；总时限用路由的 timeout_ms，剩余时间不足 1 秒时不再重试，直接返回 504 UPSTREAM_TIMEOUT。

## 错误分类

完整分类表见 data/error_classification.md。摘要：

- 可重试：连接超时、非流式读超时、HTTP 429（遵守 Retry-After，最多等 10 秒，超过则直接转备用厂商）、500 / 502 / 503 / 504。
- 不可重试：400、401、403、CONTENT_FILTERED、上下文超长。
- 未列出的状态与错误种类一律不可重试。

## 文件

- src/retry_policy.py：RetryPolicy（异步执行、asyncio.sleep 等待、可注入时钟）
- src/error_table.py：错误分类表（唯一真相源）与 classification_table()
- src/fake_time.py：FakeClock 与记录型 sleep（测试用，不真实等待）
- src/mock_upstream.py：脚本化上游 mock（按脚本返回状态/错误，记录每次调用）
- retry_config.yaml：默认参数（max_retries 2、基础 500 毫秒、上限 4 秒）
- data/error_classification.md：错误分类表
- scripts/mutation_check.py：变异自证（7 个变异均须被对应检查抓住）
- tests/test_retry.py：测试套件（含 4 条平台验收标准）

## 运行与测试

```bash
bash setup.sh
```

一键自测分三步：1/3 pytest；2/3 变异自证；3/3 MANIFEST 核验。全部通过打印 `SELFTEST: PASS`。首次运行会自动建仓内 `.venv` 并安装 pytest。

也可直接跑：

```bash
python3 -m pytest -q tests/                 # 测试套件
python3 -m src.error_table                  # 打印错误分类表
python3 scripts/mutation_check.py           # 变异自证（7 个变异均须被抓住）
```

## 验收标准对照

1. 上游 mock 依次返回 503、503、200 时，调用成功且日志中 attempt_no 为 1、2、3：见 test_ac1_503_503_200_succeeds_with_attempt_no_1_2_3。
2. 上游返回 400 时只调用 1 次：见 test_ac2_400_calls_once。
3. 429 携带 Retry-After 为 3 秒时，下一次尝试的等待时长不少于 3 秒：见 test_ac3_429_retry_after_3s_waits_at_least_3s（可注入时钟断言等待时长）。
4. 剩余时限不足 1 秒时不再重试并返回 504 UPSTREAM_TIMEOUT：见 test_ac4_503_503_200（总时限 2500 毫秒、每次上游调用耗 700 毫秒 fake 时间，第二次调用后剩余 780 毫秒，停在 504）与 test_ac4_remaining_under_1s_before_first_retry。

## 边界与接线点

- 样品用脚本化 mock 上游与 FakeClock，未接真实功能路由与真实上游厂商；生产接线时把路由参数（max_retries、timeout_ms）与真实上游调用换进来，接口形状不变，接线点是 RetryPolicy 构造参数与 execute() 的 call 参数。
- 429 的 Retry-After 超过 10 秒时样品返回 fallback=True，由调用方转备用厂商；备用厂商的调用本身不在本单样品内。
- 退避等待用 asyncio.sleep，不阻塞事件循环；测试用可注入 sleep，不真实等待。
- 全部数据均为虚构，不含真实个人信息、企业信息与客户名称。
