## v0.4.2

- 网关支持历史专用连接时，首次查询 K 线自动建立独立 TCP，后续查询复用。
  同一个 SDK 实例可同时用 `subscribe()` 或 `subscribe_market()` 收实时行情，
  并用 `get_kline()` 查历史。应用无需新增连接参数或指定节点。
- 历史连接断开只影响历史查询；下次查询尝试重建，不会自动重放或改发到实时连接。
  未声明双连接的网关保持原行为。
- 分类订阅、实时全字段与财务接口不变。完整用法见 [SDK 使用指南](SDK_USAGE.md)。

下载 wheel 并使用随包 `SHA256SUMS` 校验后安装：

```sh
python -m pip install --upgrade "./rtdata-0.4.2-py3-none-any.whl[market-time]"
python -c "import rtdata; print(rtdata.__version__, rtdata.__file__)"
```

`market-time` 会安装 IANA 时区数据，推荐 Windows 和精简环境使用。
升级后请重启 Python 或订阅进程；原调用方式不变，时间显示仍可使用：

```python
q.to_datetime()                 # 自动选择证券市场时区
q.to_datetime("Asia/Shanghai")  # 所有市场统一显示北京时间
k.to_datetime("UTC")            # 历史 K 线时间显示为 UTC
```

分类接口需要服务端支持，不会在旧服务端展开为全市场手工订阅。
详见随版本提供的 [分类订阅说明](MARKET-SUBSCRIPTIONS.md) 和分类订阅示例。

本次使用独立的 v0.4.2 标签及安装包，不替换任何旧版本产物。
