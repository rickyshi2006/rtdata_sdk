"""同一个 SDK 实例同时订阅实时行情和查询当日分钟线。"""

import rtdata

if __package__:
    from ._common import connection_options, format_quote, wait
else:
    from _common import connection_options, format_quote, wait


def main() -> None:
    try:
        with rtdata.API(**connection_options(), history_cache_enabled=False) as api:
            @api.on_quote
            def on_quote(quote):
                print(format_quote(quote), flush=True)

            subscription = api.subscribe(["EUR.USD"])
            if subscription is not None:
                subscription.wait_applied(timeout=10.0)
            rows = api.get_kline_for_today("601919.SH", period="1m", timeout=60.0)
            print(f"601919.SH 1m: {len(rows)}")
            # 新源码的独立路由能力由服务端声明，应用不指定历史节点。
            print("实时节点:", api.current_node_id, "历史节点:", api.history_node_id)
            for row in rows[-5:]:
                print(row.to_datetime().isoformat(), row.open, row.high, row.low, row.close, row.volume)
            wait(0)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
