"""Transport completions controlled independently of a loopback hub's receipt."""

import asyncio

from nautilus_trader.core.nautilus_pyo3 import WebSocketClientError

from mt5connector.wire import binary


def send_error(kind):
    error = WebSocketClientError(kind)
    error.kind = kind
    return error


class FailingSend:
    """Fails one call before writing, or after the hub signals receipt and the test releases it."""

    def __init__(self, socket, call, kind, *, received=None, release=None):
        self.socket = socket
        self.call = call
        self.kind = kind
        self.received = received
        self.release = release
        self.started = asyncio.Event()
        self.finished = asyncio.Event()

    def __getattr__(self, name):
        return getattr(self.socket, name)

    async def send(self, raw):
        await self._send(raw, None, None)

    async def send_on_connection(self, raw, connection_epoch, keys=None):
        await self._send(raw, connection_epoch, keys)

    async def _send(self, raw, epoch, keys):
        frame = None
        if raw[1] == binary.FrameKind.REQUEST:
            frame = binary.decode(raw, binary.Sender.ADAPTER)
        fails = frame is not None and frame.call == self.call and not self.started.is_set()
        if fails:
            self.started.set()
        try:
            if not fails or self.received is not None:
                if epoch is None:
                    await self.socket.send(raw)
                else:
                    await self.socket.send_on_connection(raw, epoch, keys)
            if fails:
                if self.received is not None:
                    await self.received.wait()
                if self.release is not None:
                    await self.release.wait()
                if self.kind is not None:
                    raise send_error(self.kind)
        finally:
            if fails:
                self.finished.set()
