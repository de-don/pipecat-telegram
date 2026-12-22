"""Call handling with the real Python code of py-tgcalls: only its native binding and Telegram's answers are fake."""
import asyncio
from types import SimpleNamespace

import pytest
from conftest import USER, call, setup, until
from ntgcalls import (
    AuthParams,
    CallType,
    ConnectionInfo,
    ConnectionKind,
    ConnectionNotFound,
    ConnectionState,
    Protocol,
    StreamMode,
)
from pytgcalls import PyTgCalls
from telethon import TelegramClient
from telethon.sessions import MemorySession
from telethon.tl import types as tl
from telethon.tl.functions.messages import GetDhConfigRequest
from telethon.tl.functions.phone import AcceptCallRequest, ConfirmCallRequest, DiscardCallRequest, RequestCallRequest

ME = 1
PROTOCOL = tl.PhoneCallProtocol(min_layer=65, max_layer=92, library_versions=["1"])
CONFIRMED = SimpleNamespace(phone_call=SimpleNamespace(
    protocol=PROTOCOL, p2p_allowed=True, connections=[], conference_supported=False, custom_parameters=None))


class Binding:
    """ntgcalls: it knows which calls exist, and nothing else."""

    def __init__(self, connected) -> None:
        self.active, self.sent, self.connected = {}, [], connected
        self.recording = asyncio.Event()
        self.may_record = asyncio.Event()
        self.may_record.set()
        self.record_error = None

    async def calls(self):
        return dict(self.active)

    async def create_p2p_call(self, chat_id):
        assert chat_id not in self.active, "the last call was not released"
        self.active[chat_id] = CallType.P2P

    async def set_stream_sources(self, chat_id, mode, media):
        if mode == StreamMode.PLAYBACK:
            self.recording.set()
            await self.may_record.wait()
            if self.record_error:
                raise self.record_error
        self._get(chat_id)

    async def init_exchange(self, *_):
        return b"g"

    def get_protocol(self):
        return Protocol(65, 92, True, True, ["1"])

    async def exchange_keys(self, *_):
        return AuthParams(1, b"g")

    async def connect_p2p(self, chat_id, *_):
        await self.connected(chat_id, ConnectionInfo(ConnectionState.CONNECTED, ConnectionKind.NORMAL))

    async def get_call_type(self, chat_id):
        return self._get(chat_id)

    async def stop(self, chat_id):
        self._get(chat_id)
        del self.active[chat_id]

    async def send_external_frame(self, chat_id, device, data, info):
        self._get(chat_id)
        self.sent.append(data)

    def _get(self, chat_id):
        if chat_id not in self.active:
            raise ConnectionNotFound("not found")
        return self.active[chat_id]


class Telegram:
    """The server and the user's phone. `ringing` holds the ids of the calls that ring or are in progress."""

    def __init__(self) -> None:
        self.client = TelegramClient(MemorySession(), 1, "hash")
        self.calls = PyTgCalls(self.client)
        self.binding = self.calls._binding = Binding(self.calls._handle_connection_changed)
        bridge = self.calls._app._bind_client
        bridge._invoke, bridge.resolve_peer, bridge.is_connected = self.answer, self.peer, lambda: True
        self.calls._app.add_handler(self.calls._handle_mtproto_updates)      # as start() does
        self.calls._is_running = True
        self.log, self.ringing, self.last_id = [], set(), 0
        self.may_request, self.may_discard = asyncio.Event(), asyncio.Event()
        self.may_request.set()
        self.may_discard.set()
        self.discard_error = None

    async def peer(self, user_id):
        return tl.InputUser(user_id, 0)

    async def answer(self, request, *_):
        self.log.append(type(request).__name__.removesuffix("CallRequest"))
        match request:
            case GetDhConfigRequest():
                self.log.pop()
                return SimpleNamespace(g=3, p=b"p", random=b"r")
            case RequestCallRequest():
                self.last_id += 1
                self.ringing.add(self.last_id)
                await self.may_request.wait()            # the phone rings already, but we do not know it yet
                return SimpleNamespace(phone_call=tl.InputPhoneCall(self.last_id, 0))
            case AcceptCallRequest():
                assert request.peer.id in self.ringing
                await self.may_request.wait()
            case ConfirmCallRequest():
                return CONFIRMED
            case DiscardCallRequest():
                await self.may_discard.wait()
                if self.discard_error:
                    raise self.discard_error
                self.ringing.discard(request.peer.id)

    async def update(self, phone_call):
        handler = self.client._event_builders[0][1]
        await handler(tl.UpdatePhoneCall(phone_call))

    async def user_calls(self):
        self.last_id += 1
        self.ringing.add(self.last_id)
        await self.update(tl.PhoneCallRequested(self.last_id, 0, None, USER, ME, b"hash", PROTOCOL))

    async def user_answers(self):
        await self.update(tl.PhoneCallAccepted(self.last_id, 0, None, ME, USER, b"g", PROTOCOL))

    async def user_hears_us(self):
        """The user's phone completes a call that we have accepted."""
        await self.update(tl.PhoneCall(self.last_id, 0, None, USER, ME, b"g", 1, PROTOCOL, [], None))

    async def user_hangs_up(self, reason=None):
        self.ringing.discard(self.last_id)
        await self.update(tl.PhoneCallDiscarded(self.last_id, reason=reason or tl.PhoneCallDiscardReasonHangup()))

    def nothing_is_left(self):
        return not (self.ringing or self.binding.active or self.calls._p2p_configs or self.calls._wait_connect)


def run(scenario):
    async def main():
        async with asyncio.timeout(15):
            telegram = Telegram()
            _, line, transport, events = setup(calls=telegram.calls)

            async def push_frame(*_):
                pass

            transport._input.push_frame = push_frame
            await scenario(telegram, line, transport, events)
            await transport.hang_up()
            assert line._call is None and telegram.nothing_is_left()
            await rings_again(telegram, line)
    asyncio.run(main())


async def rings_again(telegram, line):
    """Whatever has happened, the next call rings, and it connects only when the user answers."""
    requests = telegram.log.count("Request")
    transport, events = await dial(telegram, line)
    assert telegram.log.count("Request") == requests + 1 and not events
    await telegram.user_answers()
    await until(lambda: events)
    assert events == [("on_client_connected", USER)]
    await transport.hang_up()
    assert telegram.nothing_is_left()


async def dial(telegram, line, transport=None):
    events = []
    if not transport:
        transport, events = call(line)
    await transport._start()
    await until(lambda: telegram.ringing)
    await until(lambda: USER in telegram.calls._p2p_configs)
    await asyncio.sleep(0.02)
    return transport, events


async def talk(telegram, line, transport, events):
    await dial(telegram, line, transport)
    await telegram.user_answers()
    await until(lambda: events)
    assert events == [("on_client_connected", USER)] and telegram.binding.active


def test_we_hang_up():
    async def scenario(telegram, line, transport, events):
        await talk(telegram, line, transport, events)
        await until(lambda: telegram.binding.sent)
        await transport.hang_up()
        assert events[1:] == [("on_client_disconnected", USER)]
        assert telegram.log == ["Request", "Confirm", "Discard"]
    run(scenario)


def test_the_user_hangs_up_and_calls_back():
    async def scenario(telegram, line, transport, events):
        await talk(telegram, line, transport, events)
        await telegram.user_hangs_up()
        await until(lambda: len(events) == 2 and line._call is None)
        assert telegram.nothing_is_left() and "Discard" not in telegram.log
        await telegram.user_calls()
        await line.wait_for_call()
        second, events = call(line, ring=False)
        await second._start()
        await until(lambda: "Accept" in telegram.log)
        await telegram.user_hears_us()
        await until(lambda: events)
        assert events == [("on_client_connected", USER)]
        await second.hang_up()
    run(scenario)


def test_slow_leave_survives_cancellation_and_everybody_waits_for_it():
    async def scenario(telegram, line, transport, events):
        await talk(telegram, line, transport, events)
        telegram.may_discard.clear()
        first = asyncio.create_task(transport.hang_up())
        await until(lambda: "Discard" in telegram.log)
        first.cancel()                                   # what worker.cancel() does to Pipecat's audio task
        second = asyncio.create_task(transport.hang_up())
        following, connected = call(line)                # it waits for the line instead of failing
        await following._start()
        await asyncio.sleep(0.05)
        assert first.cancelled() and not second.done() and telegram.ringing and not connected
        telegram.may_discard.set()
        await second
        await until(lambda: telegram.log.count("Request") == 2)
        await following.hang_up()
        assert connected == [("on_call_failed", "we hung up")]
    run(scenario)


@pytest.mark.parametrize("error", [ConnectionError("offline"), None])
def test_leave_that_fails_or_hangs_frees_the_line(error, monkeypatch):
    monkeypatch.setattr("pipecat_telegram.transport.REPLY_SECS", 0.1)

    async def scenario(telegram, line, transport, events):
        await talk(telegram, line, transport, events)
        telegram.discard_error = error
        if not error:
            telegram.may_discard.clear()
        await transport.hang_up()
        assert line._call is None and not telegram.binding.active
        telegram.discard_error = None
        telegram.may_discard.set()
        telegram.ringing.clear()                         # the phone notices that nobody is there
    run(scenario)


def test_record_fails():
    async def scenario(telegram, line, transport, events):
        telegram.binding.record_error = RuntimeError("x")
        await dial(telegram, line, transport)
        await telegram.user_answers()
        await until(lambda: line._call is None)
        assert events == [("on_call_failed", "RuntimeError('x')")] and telegram.nothing_is_left()
        telegram.binding.record_error = None
    run(scenario)


@pytest.mark.parametrize("who", ["user", "we"])
def test_hang_up_during_record(who):
    async def scenario(telegram, line, transport, events):
        telegram.binding.may_record.clear()
        await dial(telegram, line, transport)
        await telegram.user_answers()
        await telegram.binding.recording.wait()
        await (telegram.user_hangs_up() if who == "user" else transport.hang_up())
        await until(lambda: line._call is None)
        assert events == [("on_call_failed", "the user hung up" if who == "user" else "we hung up")]
        telegram.binding.may_record.set()
    run(scenario)


def test_missed_call_then_ring():
    async def scenario(telegram, line, transport, events):
        await telegram.user_calls()
        assert line._incoming.is_set() and telegram.calls._p2p_configs
        await telegram.user_hangs_up(tl.PhoneCallDiscardReasonMissed())
        assert not line._incoming.is_set() and telegram.nothing_is_left()
        await talk(telegram, line, transport, events)
    run(scenario)


def test_cancel_before_telegram_has_named_the_call():
    async def scenario(telegram, line, transport, events):
        telegram.may_request.clear()
        await dial(telegram, line, transport)
        hanging_up = asyncio.create_task(transport.hang_up("cancelled"))
        await until(lambda: events)
        assert events == [("on_call_failed", "cancelled")]
        await asyncio.sleep(0.05)
        assert telegram.ringing and not hanging_up.done()
        telegram.may_request.set()
        await hanging_up
        assert telegram.nothing_is_left()
    run(scenario)


def test_cancel_while_ringing():
    async def scenario(telegram, line, transport, events):
        await dial(telegram, line, transport)
        await transport.hang_up("cancelled")
        assert telegram.nothing_is_left() and telegram.log == ["Request", "Discard"]
    run(scenario)


@pytest.mark.parametrize(("reason", "text"), [
    (tl.PhoneCallDiscardReasonHangup(), "declined"), (tl.PhoneCallDiscardReasonBusy(), "busy"),
])
def test_the_user_does_not_answer(reason, text):
    async def scenario(telegram, line, transport, events):
        await dial(telegram, line, transport)
        await telegram.user_hangs_up(reason)
        await until(lambda: events)
        assert events == [("on_call_failed", text)]
    run(scenario)


def test_the_caller_gives_up_while_we_answer():
    async def scenario(telegram, line, transport, events):
        await telegram.user_calls()
        second, events = call(line, ring=False)
        await second._start()
        await until(lambda: "Accept" in telegram.log)
        await telegram.user_hangs_up()
        await until(lambda: line._call is None)
        assert events == [("on_call_failed", "the user hung up")]
    run(scenario)


def test_hang_up_before_telegram_has_confirmed_the_answer():
    async def scenario(telegram, line, transport, events):
        telegram.may_request.clear()
        await telegram.user_calls()
        second, events = call(line, ring=False)
        await second._start()
        await until(lambda: "Accept" in telegram.log)
        await second.hang_up()
        assert telegram.nothing_is_left()
        telegram.may_request.set()
    run(scenario)


def test_ringing_a_user_who_is_calling_answers_and_forgets_that_call():
    async def scenario(telegram, line, transport, events):
        await telegram.user_calls()
        await transport._start()
        await until(lambda: "Accept" in telegram.log)
        await telegram.user_hears_us()
        await until(lambda: events)
        assert "Request" not in telegram.log and not line._incoming.is_set()
        await transport.hang_up()
        assert not line._incoming.is_set()
    run(scenario)
