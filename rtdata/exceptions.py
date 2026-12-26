"""rtdata SDK 异常定义"""


class RtdataError(Exception):
    """SDK 基础异常"""


class AuthenticationError(RtdataError):
    """认证失败"""


class ConnectionError(RtdataError):
    """连接失败"""


class SymbolNotFoundError(RtdataError):
    """品种代码未找到"""


class QueryTimeoutError(RtdataError):
    """查询超时"""


class QueryError(RtdataError):
    """查询返回错误"""


class QueryCancelledError(QueryError):
    """调用方取消历史下载；已返回完整页的进度保留。"""


class DisconnectedError(RtdataError):
    """连接中断导致的请求失败"""


class ProtocolError(RtdataError):
    """协议解析错误"""


class RealtimeUnavailableError(RtdataError):
    """Required full-field realtime data is not currently available."""


class DiscoveryError(RtdataError):
    """服务发现失败"""
