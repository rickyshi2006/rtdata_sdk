"""rtdata SDK TCP 连接管理

负责 TCP socket 连接、接收循环、心跳、自动重连。
"""
import socket
import struct
import threading
import time
import random
import logging
from typing import Callable, Optional

from . import _protocol as proto
from .exceptions import ConnectionError, ProtocolError

logger = logging.getLogger(__name__)


class Connection:

    def __init__(
        self,
        host: str,
        port: int,
        on_message: Callable,
        on_disconnected: Callable,
        heartbeat_interval: float = 20.0,
        auto_reconnect: bool = True,
        realtime_max_payload: int = 16384,
    ):
        self._host = host
        self._port = port
        self._on_message = on_message
        self._on_disconnected = on_disconnected
        self._heartbeat_interval = heartbeat_interval
        self._auto_reconnect = auto_reconnect
        if realtime_max_payload not in (16384, 1024 * 1024):
            raise ValueError('invalid realtime transport limit')
        self._realtime_max_payload = realtime_max_payload

        self._sock: Optional[socket.socket] = None
        self._send_lock = threading.Lock()
        self._recv_thread: Optional[threading.Thread] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._connected = False
        self._generation = 0

        # 重连回调（由 Client 设置）
        self._on_reconnected: Optional[Callable] = None
        self._on_before_reconnect: Optional[Callable] = None  # 重连前（discovery 等）
        self._on_reconnect_completed: Optional[Callable] = None
        self._on_poll: Optional[Callable] = None

        # 防止并发重连
        self._reconnect_lock = threading.Lock()
        self._reconnecting = False
        self._require_pre_reconnect_success = False

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def reconnecting(self) -> bool:
        return self._reconnecting

    @property
    def generation(self) -> int:
        return self._generation

    def suspend_auto_reconnect(self):
        """停止当前自动重连；显式 connect() 仍可创建新连接。"""
        with self._reconnect_lock:
            self._auto_reconnect = False

    def connect(self, timeout: float = 10.0):
        """建立 TCP 连接"""
        self._stop_event.clear()
        self._do_connect(timeout)

    def _do_connect(self, timeout: float = 10.0):
        """底层连接"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            sock.connect((self._host, self._port))
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(None)  # 接收线程用阻塞模式
            self._sock = sock
            self._generation += 1
            self._connected = True
            logger.info("Connected to gateway")
        except Exception as e:
            raise ConnectionError(f"Failed to connect to {self._host}:{self._port}: {e}")

    def start_recv_loop(self):
        """启动接收线程和心跳线程"""
        sock = self._sock
        if sock is None:
            raise ConnectionError("Cannot start receive loop without a socket")
        self._recv_thread = threading.Thread(
            target=self._recv_loop, args=(sock, self._generation),
            name='rtdata-recv', daemon=True)
        self._recv_thread.start()

        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name='rtdata-heartbeat', daemon=True)
        self._heartbeat_thread.start()

    def send(self, data: bytes) -> bool:
        """线程安全发送，成功返回 True。"""
        failed = False
        with self._send_lock:
            sock = self._sock
            if sock is None or not self._connected:
                return False
            try:
                sock.sendall(data)
                return True
            except Exception as e:
                logger.debug(f"Send failed: {e}")
                failed = True
        if failed:
            self._handle_disconnect("send error", sock)
        return False

    def close(self, *, wait=True):
        """关闭连接和所有线程"""
        self._stop_event.set()
        self._connected = False
        self._auto_reconnect = False  # 主动关闭不重连
        sock = self._sock
        self._sock = None
        if sock:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except Exception:
                pass
        if not wait:
            return
        if self._recv_thread and self._recv_thread.is_alive() and self._recv_thread is not threading.current_thread():
            self._recv_thread.join(timeout=3)
        if self._heartbeat_thread and self._heartbeat_thread.is_alive() and self._heartbeat_thread is not threading.current_thread():
            self._heartbeat_thread.join(timeout=3)

    def send_for_generation(self, data: bytes, generation: int) -> bool:
        """Ordered control send; failure wakes recv instead of reconnecting under caller locks."""
        with self._send_lock:
            sock = self._sock
            if sock is None or not self._connected or generation != self._generation:
                return False
            try:
                sock.sendall(data)
                return True
            except OSError:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                return False

    def abort_generation(self, generation: int):
        with self._send_lock:
            if self._sock is not None and self._generation == generation:
                try:
                    self._sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def request_reconnect(self, reason: str,
                          *, require_pre_reconnect_success: bool = False) -> bool:
        """主动切断当前 socket 并保留自动重连状态。"""
        with self._reconnect_lock:
            if not self._auto_reconnect or self._stop_event.is_set():
                return False
            self._require_pre_reconnect_success = (
                self._require_pre_reconnect_success
                or require_pre_reconnect_success
            )
            sock = self._sock
            connected = self._connected
            reconnecting = self._reconnecting
        if sock is None or not connected:
            return reconnecting
        self._handle_disconnect(reason, sock)
        return True

    # ========================================================================
    # 接收循环
    # ========================================================================

    def _recv_loop(self, sock: socket.socket, generation: int):
        buf = bytearray()
        while not self._stop_event.is_set():
            try:
                if self._sock is not sock or self._generation != generation:
                    break
                if self._on_poll is not None:
                    self._on_poll(self, generation)
                # 设置超时以便检查 stop_event
                sock.settimeout(1.0)
                try:
                    chunk = sock.recv(65536)
                except socket.timeout:
                    continue
                if not chunk:
                    self._handle_disconnect("connection closed by server", sock)
                    return

                logger.debug(f"Received {len(chunk)} bytes")
                buf.extend(chunk)

                # 解析完整消息
                while len(buf) >= proto.HEADER_SIZE:
                    payload_len, symbol_id, msg_type = proto.decode_header(
                        bytes(buf[:proto.HEADER_SIZE]))

                    logger.debug(f"Parsing message: msg_type=0x{msg_type:04x} payload_len={payload_len} buf_len={len(buf)}")

                    if payload_len > proto.MAX_PAYLOAD_SIZE:
                        logger.error(f"Invalid payload_length: {payload_len}")
                        self._handle_disconnect("protocol error", sock)
                        return

                    if msg_type in (0x71, 0x72, 0x74) and (symbol_id or payload_len > 65536 or
                                                           (msg_type == 0x74 and payload_len < 64)):
                        self._handle_disconnect("invalid market frame header", sock)
                        return

                    if 0x65 <= msg_type <= 0x69 and (symbol_id or
                            (msg_type == 0x69 and not 20 < payload_len <= 65536) or
                            (msg_type != 0x69 and (msg_type not in (0x66, 0x68) or payload_len != 32))):
                        self._handle_disconnect("invalid realtime block header", sock)
                        return

                    if 0x60 <= msg_type <= 0x64 and (
                        (msg_type == 0x63 and (not symbol_id or not 32 <= payload_len <= self._realtime_max_payload))
                        or (msg_type != 0x63 and (symbol_id or payload_len > 632))
                    ):
                        self._handle_disconnect("invalid realtime frame header", sock)
                        return

                    total_len = proto.HEADER_SIZE + payload_len
                    if len(buf) < total_len:
                        logger.debug(f"Incomplete message: need {total_len} bytes, have {len(buf)}")
                        break  # 不完整，等更多数据

                    payload = bytes(buf[proto.HEADER_SIZE:total_len])
                    del buf[:total_len]

                    if self._sock is not sock or self._generation != generation:
                        return

                    try:
                        self._on_message(
                            msg_type, symbol_id, payload, generation, self)
                    except Exception as e:
                        logger.error(f"Message handler error: {e}")

            except Exception as e:
                if not self._stop_event.is_set():
                    self._handle_disconnect(f"recv error: {e}", sock)
                return

    # ========================================================================
    # 心跳
    # ========================================================================

    def _heartbeat_loop(self):
        while not self._stop_event.is_set():
            if self._stop_event.wait(timeout=self._heartbeat_interval):
                break  # stop_event set
            if self._connected:
                try:
                    self.send(proto.encode_heartbeat())
                except Exception as e:
                    logger.debug(f"Heartbeat send failed: {e}")

    # ========================================================================
    # 断线重连
    # ========================================================================

    def _handle_disconnect(self, reason: str,
                           disconnected_sock: Optional[socket.socket] = None):
        with self._reconnect_lock:
            if disconnected_sock is not None and self._sock is not disconnected_sock:
                return
            if not self._connected:
                return
            self._connected = False
            # 已有重连循环在跑 → 只关 socket，不启动新的重连
            should_reconnect = (self._auto_reconnect
                                and not self._stop_event.is_set()
                                and not self._reconnecting)

        # 关闭旧 socket
            sock = self._sock
            self._sock = None
        if sock:
            # close() alone can leave a socket alive in another thread's recv.
            # Send FIN/wake recv before notifying callers or reconnecting.
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except Exception:
                pass

        # 通知上层
        try:
            self._on_disconnected(reason)
        except Exception:
            pass

        # 自动重连（仅当没有并发的重连循环时）
        if should_reconnect:
            self._reconnect_loop()

    def _reconnect_loop(self):
        while not self._stop_event.is_set():
            with self._reconnect_lock:
                if self._reconnecting:
                    return
                self._reconnecting = True

            try:
                self._do_reconnect_loop()
            finally:
                with self._reconnect_lock:
                    self._reconnecting = False
                    reconnect_again = (
                        self._auto_reconnect
                        and not self._stop_event.is_set()
                        and not self._connected
                    )

            if not reconnect_again:
                return

    def _do_reconnect_loop(self):
        attempt = 0
        base_delay = 1.0
        max_delay = 30.0
        delay = base_delay

        while not self._stop_event.is_set():
            jitter = random.uniform(0, delay * 0.5)
            actual_delay = delay + jitter
            logger.info(f"Reconnecting in {actual_delay:.1f}s (attempt {attempt + 1})...")

            if self._stop_event.wait(timeout=actual_delay):
                break

            try:
                # 重连前回调（服务发现，更新 host:port）
                required_discovery_satisfied = False
                if self._on_before_reconnect:
                    try:
                        pre_reconnect_ok = self._on_before_reconnect()
                        required_discovery_satisfied = pre_reconnect_ok is True
                        if (
                            self._require_pre_reconnect_success
                            and not required_discovery_satisfied
                        ):
                            raise ConnectionError(
                                "Required endpoint discovery did not succeed"
                            )
                    except Exception as e:
                        if self._require_pre_reconnect_success:
                            raise
                        logger.warning(f"Pre-reconnect callback failed: {e}")

                if (
                    self._require_pre_reconnect_success
                    and not required_discovery_satisfied
                ):
                    raise ConnectionError(
                        "Reconnect policy changed; endpoint must be rediscovered"
                    )
                self._do_connect(timeout=10.0)
                # 重新启动接收循环（必须在认证之前启动，以便接收认证响应）
                sock = self._sock
                if sock is None:
                    raise ConnectionError("Reconnect completed without a socket")
                self._recv_thread = threading.Thread(
                    target=self._recv_loop, args=(sock, self._generation),
                    name='rtdata-recv', daemon=True)
                self._recv_thread.start()
                time.sleep(0.1)

                # 检查连接是否在启动 recv 线程后立刻断开
                if not self._connected:
                    logger.warning("Connection lost immediately after reconnect, retrying...")
                    attempt += 1
                    continue

                # 重连成功，让上层重新认证和恢复订阅
                if self._on_reconnected:
                    try:
                        self._on_reconnected()
                    except Exception as e:
                        logger.error(f"Reconnect callback failed: {e}", exc_info=True)
                        # 回调失败（auth/subscribe 未完成），关闭当前连接并重试
                        self._connected = False
                        sock = self._sock
                        self._sock = None
                        if sock:
                            try:
                                sock.shutdown(socket.SHUT_RDWR)
                            except OSError:
                                pass
                            try:
                                sock.close()
                            except Exception:
                                pass
                        attempt += 1
                        continue
                else:
                    logger.warning("No reconnect callback set!")

                if not self._connected or self._sock is not sock:
                    raise ConnectionError(
                        "Connection lost while restoring reconnect state")

                logger.info("Reconnected successfully")
                self._require_pre_reconnect_success = False
                if self._on_reconnect_completed:
                    try:
                        self._on_reconnect_completed()
                    except Exception as e:
                        logger.warning(f"Reconnect completion callback failed: {e}")
                return
            except Exception as e:
                logger.warning(f"Reconnect failed: {e}")
                attempt += 1
                delay = min(delay * 2.0, max_delay)
