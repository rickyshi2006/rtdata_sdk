"""未发布：长范围逐页读取；示例不汇总或写盘，失败不自动重试。"""

from dataclasses import asdict
import json

import rtdata

if __package__:
    from ._common import connection_options
else:
    from _common import connection_options

SYMBOL = "000001.SZ"
PERIOD = "1m"
START = "2016-01-01"
END = "2025-12-31"


def main():
    if not hasattr(rtdata.API, "iter_kline_pages"):
        raise SystemExit("本示例需要尚未发布的流式下载源码；正式 0.4.4 不含此接口。")
    api = rtdata.API(**connection_options(), history_cache_enabled=False)
    # 实际应用从自己的存储读取进度，用 KlineCheckpoint(**saved) 重建后传 resume。
    resume = None
    saved_checkpoint = None
    download = api.iter_kline_pages(SYMBOL, PERIOD, START, END,
                                    page_timeout=30.0, total_timeout=None, resume=resume)
    try:
        for page in download:
            # 实际应用须先保存完整页数据，再保存其进度；此例只输出，不表示已持久化。
            print(f"rows={len(page.rows)} total={page.checkpoint.rows_returned} "
                  f"completed={page.checkpoint.completed}")
            saved_checkpoint = page.checkpoint
    except KeyboardInterrupt:
        download.cancel()
        print("已停止下载；不自动重放。")
    except (rtdata.QueryError, rtdata.QueryTimeoutError, rtdata.DisconnectedError) as exc:
        print(f"下载失败，不自动重试：{exc}")
    finally:
        download.close()
        api.close()
    if saved_checkpoint is not None:
        print("仅示例进度，未保存数据：", json.dumps(asdict(saved_checkpoint)))


if __name__ == "__main__":
    main()
