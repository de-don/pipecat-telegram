"""A scripted py-tgcalls. Nothing in the tests connects to Telegram or to any other service."""
import asyncio
from types import SimpleNamespace

from pipecat_telegram import TelegramCallTransport, TelegramLine

USER = 7


class FakeCalls:
    """The part of PyTgCalls that the transport uses. It records everything; play() can be made to wait or fail."""

    def __init__(self) -> None:
        self.log, self.sent, self.filters = [], [], []
        self.answer: asyncio.Event | None = None
        self.error: Exception | None = None
        self.broken = False

    def on_update(self, filter):
        self.filters.append(filter)
        return lambda handler: handler

    async def play(self, chat_id, stream, config):
        self.log.append(("play", chat_id))
        if self.answer:
            await self.answer.wait()
        if self.error:
            raise self.error

    async def record(self, chat_id, stream):
        self.log.append(("record", chat_id))

    async def send_frame(self, chat_id, device, data):
        if self.broken:
            raise RuntimeError("no connection")
        self.sent.append(data)

    async def leave_call(self, chat_id):
        self.log.append(("leave", chat_id))


def update(chat_id=USER, audio=b"\1\0" * 480):
    return SimpleNamespace(chat_id=chat_id, frames=[SimpleNamespace(frame=audio)])


def setup(ring=True, **options):
    """A call that has not started, and the list its events go to."""
    calls = FakeCalls()
    line = TelegramLine(calls, USER)
    transport = TelegramCallTransport(line, ring=ring, **options)
    events = []
    for name in ("on_client_connected", "on_client_disconnected", "on_call_failed"):
        def handler(_, value, name=name):
            events.append((name, value))
        transport.add_event_handler(name, handler)
    return calls, line, transport, events


async def until(condition):
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)
