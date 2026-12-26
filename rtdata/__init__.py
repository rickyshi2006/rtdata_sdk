"""rtdata - 实时行情数据 SDK

用法:
    import rtdata

    api = rtdata.API(token="your_token")
    klines = api.get_kline("600519.SH", period="1d",
                             start="2025-12-01", end="2025-12-31")
"""

from .client import RtdataClient
from .api import API
from ._history_download import KlineDownload, KlinePage, KlineCheckpoint
from .models import Quote, Kline, FinanceData, TokenStatus, RealtimeStatus, RealtimeTableStatus
from ._version import __version__
from .exceptions import (
    RtdataError,
    AuthenticationError,
    ConnectionError,
    SymbolNotFoundError,
    QueryTimeoutError,
    QueryError,
    QueryCancelledError,
    DisconnectedError,
    ProtocolError,
    DiscoveryError,
    RealtimeUnavailableError,
)

__all__ = [
    'API',
    'RtdataClient',
    'Quote',
    'Kline',
    'KlineDownload',
    'KlinePage',
    'KlineCheckpoint',
    'FinanceData',
    'TokenStatus',
    'RealtimeStatus',
    'RealtimeTableStatus',
    'RealtimeUnavailableError',
    'RtdataError',
    'AuthenticationError',
    'ConnectionError',
    'SymbolNotFoundError',
    'QueryTimeoutError',
    'QueryError',
    'QueryCancelledError',
    'DisconnectedError',
    'ProtocolError',
    'DiscoveryError',
]
