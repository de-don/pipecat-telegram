"""A scripted py-tgcalls. Nothing in the tests connects to Telegram or to any other service."""
import asyncio
from types import SimpleNamespace

from pipecat.utils.asyncio.task_manager import TaskManager
from pytgcalls.exceptions import NotInCallError

from pipecat_telegram import TelegramCallTransport, TelegramLine

USER = 7


class FakeCalls:
    """The part of PyTgCalls that the transport uses. It records everything; play() can be made to wait or fail."""

    def __init__(self) -> None:
        self.log, self.sent, self.filters = [], [], []
        self.answer: asyncio.Event | None = None
        self.error: Exception | None = None
        self.broken = False
        self.active = False
        self.leave_secs = 0
        self._app = SimpleNamespace(get_input_call=self.get_input_call)

    async def get_input_call(self, chat_id):
        return "a call"

    def on_update(self, filter):
        self.filters.append(filter)
        return lambda handler: handler

    async def play(self, chat_id, stream, config):
        self.log.append(("play", chat_id))
        self.active = True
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
        if not self.active:
            raise NotInCallError
        self.active = False
        await asyncio.sleep(self.leave_secs)
        self.log.append(("leave", chat_id))


def update(chat_id=USER, audio=b"\1\0" * 480):
    return SimpleNamespace(chat_id=chat_id, frames=[SimpleNamespace(frame=audio)])


def setup(ring=True, calls=None, **options):
    """A call that has not started, and the list its events go to."""
    calls = calls or FakeCalls()
    line = TelegramLine(calls, USER)
    transport, events = call(line, ring, **options)
    return calls, line, transport, events


def call(line, ring=True, **options):
    transport = TelegramCallTransport(line, ring=ring, **options)
    transport._input._task_manager = TaskManager()       # a pipeline replaces it
    events = []
    for name in ("on_client_connected", "on_client_disconnected", "on_call_failed"):
        def handler(_, value, name=name):
            events.append((name, value))
        transport.add_event_handler(name, handler)
    return transport, events


async def until(condition):
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)
