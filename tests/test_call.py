"""Call handling, without a pipeline."""
import asyncio

import pytest
from conftest import USER, setup, until, update
from pytgcalls import PyTgCalls
from pytgcalls.exceptions import CallBusy, CallDeclined, CallDiscarded, TimedOutAnswer

from pipecat_telegram import TelegramCallTransport
from pipecat_telegram.transport import BUFFERED, FRAME


@pytest.fixture(autouse=True)
def no_pipeline(monkeypatch):
    async def push_frame(*_):
        pass

    monkeypatch.setattr("pipecat_telegram.transport._Input.push_frame", push_frame)


def run(coroutine):
    asyncio.run(coroutine)


def test_ring_talk_and_remote_hangup():
    async def scenario():
        calls, line, transport, events = setup()
        transport._start()
        await until(lambda: events)
        assert events == [("on_client_connected", USER)]
        assert await transport._write(b"\5\0" * 480)
        await until(lambda: b"\5\0" * 480 in calls.sent and len(calls.sent) > 5)
        assert all(len(f) == FRAME for f in calls.sent) and bytes(FRAME) in calls.sent   # silence in between
        await line._on_left(None, update())
        await until(lambda: len(events) == 2)
        assert events[1] == ("on_client_disconnected", USER)
        assert not await transport._write(b"\5\0" * 480)
        await transport.hang_up("again")
        assert calls.log == [("play", USER), ("record", USER)]     # nothing to leave: the user did
    run(scenario())


def test_strangers_are_ignored():
    async def scenario():
        _, line, transport, events = setup()
        await line._on_incoming(None, update(chat_id=8))
        assert not line._incoming.is_set()
        transport._start()
        await until(lambda: events)
        await line._on_audio(None, update(chat_id=8))
        assert transport._heard.empty()
        await line._on_left(None, update(chat_id=8))
        assert transport._connected
        await line._on_audio(None, update())
        assert transport._heard.qsize() == 1
        await transport.hang_up("done")
    run(scenario())


def test_never_ring_back_a_caller_who_gave_up():
    async def scenario():
        calls, line, transport, events = setup(ring=False)
        await line._on_incoming(None, update())
        await line._on_left(None, update())               # while the pipeline was being built
        transport._start()
        await until(lambda: events)
        assert events[0][0] == "on_call_failed" and calls.log == []
        assert line._transport is None
    run(scenario())


def test_answer():
    async def scenario():
        calls, line, transport, events = setup(ring=False)
        await line._on_incoming(None, update())
        transport._start()
        await until(lambda: events)
        assert transport._connected and not line._incoming.is_set()
        await transport.hang_up("done")
        assert calls.log[-1] == ("leave", USER) and line._transport is None
    run(scenario())


@pytest.mark.parametrize(("error", "reason"), [
    (TimedOutAnswer(), "not answered"), (CallDeclined(USER), "declined"), (CallBusy(USER), "busy"),
    (CallDiscarded(USER), "hung up"), (RuntimeError("x"), "RuntimeError('x')"),
])
def test_no_call(error, reason):
    async def scenario():
        calls, line, transport, events = setup()
        calls.error = error
        transport._start()
        await until(lambda: events)
        assert events == [("on_call_failed", reason)] and line._transport is None
    run(scenario())


def test_crossed_calls_ring_once_more():
    async def scenario():
        calls, line, transport, events = setup()
        calls.answer = asyncio.Event()
        transport._start()
        await until(lambda: calls.log)
        await line._on_incoming(None, update())
        await line._on_left(None, update())               # Telegram reports the call we dropped
        await until(lambda: calls.log.count(("play", USER)) == 2)
        calls.answer.set()
        await until(lambda: events)
        assert events[0][0] == "on_client_connected"
        assert calls.log == [("play", USER), ("leave", USER), ("play", USER), ("record", USER)]
        await transport.hang_up("done")
    run(scenario())


def test_cancel_while_ringing():
    async def scenario():
        calls, line, transport, events = setup()
        calls.answer = asyncio.Event()
        transport._start()
        await until(lambda: calls.log)
        await transport.hang_up("cancelled")
        assert calls.log == [("play", USER), ("leave", USER)] and line._transport is None and not events
    run(scenario())


def test_interruption_clears_the_buffer_and_the_waiting_write():
    async def scenario():
        _, _, transport, events = setup()
        transport._start()
        await until(lambda: events)
        writing = asyncio.create_task(transport._write(b"\5\0" * 48000))      # a second of speech
        await until(lambda: len(transport._out) >= BUFFERED)
        transport._clear()
        assert not await writing and not transport._out
        assert await transport._write(b"\6\0" * 480)       # the next answer is not affected
        await transport.hang_up("done")
    run(scenario())


@pytest.mark.parametrize("why", ["lost", "limit"])
def test_the_call_does_not_stay_open(why, monkeypatch):
    async def scenario():
        monkeypatch.setattr("pipecat_telegram.transport.LINE_LOST_SECS", 0.05)
        calls, _, transport, events = setup(max_call_secs=0.05 if why == "limit" else 60)
        calls.broken = why == "lost"
        transport._start()
        await until(lambda: len(events) == 2)
        assert events[1][0] == "on_client_disconnected"
        await until(lambda: calls.log[-1] == ("leave", USER))
    run(scenario())


def test_one_call_at_a_time():
    async def scenario():
        calls, line, transport, events = setup()
        transport._start()
        await until(lambda: events)
        second, failed = TelegramCallTransport(line, ring=True), []
        second.add_event_handler("on_call_failed", lambda _, reason: failed.append(reason))
        second._start()
        await until(lambda: failed)
        await second.hang_up()
        assert failed == ["already in a call"] and transport._connected and ("leave", USER) not in calls.log
        await transport.hang_up()
    run(scenario())


def test_py_tgcalls_has_what_we_use():
    async def scenario():
        assert len(setup()[0].filters) == 3
        assert all(hasattr(PyTgCalls, name) for name in ("on_update", "play", "record", "send_frame", "leave_call"))
    run(scenario())
