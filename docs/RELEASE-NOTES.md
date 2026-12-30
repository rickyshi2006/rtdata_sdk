## v0.4.6

- Correct market-time handling for US indices (`.DJI`, `.BKX`), `.US` / `US:`
  symbols and class-share symbols when querying history by date.
- Keep the existing `get_kline()` API, per-page timeout and disk-cache behavior.
- Requires the matching Gateway public-market identity fix for server-side routing.

## v0.4.5

- 直接改造既有 `get_kline()`：默认每个网络页独立等待 `30` 秒，最多 `5000` 行。
  长范围查询可以超过 `30` 秒，不再让全部分页共用总期限；不新增公开函数或参数。
- 保留完整 `list[Kline]` 返回及默认硬盘缓存，结果内存随总行数增长。单页失败
  明确报错，不自动重试、换源或返回部分列表；已成功缓存的完整区间可复用。
- 首次历史通道打开及协商计入第一页预算，后续页重新计时。客户端预算不延长
  服务端单请求期限，不绕过账号行数限制；返回行数不能超过该页的请求上限。
- 保留 V2 历史、逐行可空成交额/持仓量、实时订阅及独立历史 TCP；实时断开不取消
  独立历史下载，关闭及取消行为保持。数据源供给与失败处理策略仍由服务端控制。
- 此修复不在已发布的 `0.4.4` 中；安装新包后重启 Python 进程，不覆盖旧安装包。
