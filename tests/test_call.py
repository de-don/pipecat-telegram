"""Call handling, without a pipeline."""
import asyncio
import time

import pytest
from conftest import USER, call, setup, until, update
from pipecat.audio.filters.base_audio_filter import BaseAudioFilter
from pipecat.transports.base_transport import TransportParams
from pydantic import ValidationError
from pytgcalls.exceptions import CallBusy, CallDeclined, CallDiscarded, TimedOutAnswer

from pipecat_telegram import TelegramParams
from pipecat_telegram.transport import BUFFERED, FRAME, _State


@pytest.fixture(autouse=True)
def no_pipeline(monkeypatch):
    async def push_frame(*_):
        pass

    monkeypatch.setattr("pipecat_telegram.transport._Input.push_frame", push_frame)


@pytest.fixture
def pushed_errors(monkeypatch):
    pushed = []

    async def push_error(_, message, **kwargs):
        pushed.append(message)

    monkeypatch.setattr("pipecat_telegram.transport._Input.push_error", push_error)
    return pushed


def run(coroutine):
    asyncio.run(coroutine)


def test_ring_talk_and_remote_hangup():
    async def scenario():
        calls, line, transport, events = setup()
        await transport._start()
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
        assert calls.log == [("play", USER), ("record", USER), ("leave", USER)]    # every end is the same
    run(scenario())


def test_strangers_are_ignored():
    async def scenario():
        _, line, transport, events = setup()
        await line._on_incoming(None, update(chat_id=8))
        assert not line._incoming.is_set()
        await transport._start()
        await until(lambda: events)
        await line._on_audio(None, update(chat_id=8))
        assert transport._heard.empty()
        await line._on_left(None, update(chat_id=8))
        assert transport._state is _State.CONNECTED
        await line._on_audio(None, update())
        assert transport._heard.qsize() == 1
        await transport.hang_up("done")
    run(scenario())


def test_never_ring_back_a_caller_who_gave_up():
    async def scenario():
        calls, line, transport, events = setup(ring=False)
        await line._on_incoming(None, update())
        await line._on_left(None, update())               # while the pipeline was being built
        await transport._start()
        await until(lambda: events)
        assert events[0][0] == "on_call_failed" and calls.log == []
        assert line._call is None
    run(scenario())


def test_answer():
    async def scenario():
        calls, line, transport, events = setup(ring=False)
        await line._on_incoming(None, update())
        await transport._start()
        await until(lambda: events)
        assert transport._state is _State.CONNECTED and not line._incoming.is_set()
        await transport.hang_up("done")
        assert calls.log[-1] == ("leave", USER) and line._call is None
    run(scenario())


@pytest.mark.parametrize(("error", "reason"), [
    (TimedOutAnswer(), "not answered"), (CallDeclined(USER), "declined"), (CallBusy(USER), "busy"),
    (CallDiscarded(USER), "hung up"), (RuntimeError("x"), "RuntimeError('x')"),
])
def test_no_call(error, reason, pushed_errors):
    async def scenario():
        calls, line, transport, events = setup()
        calls.error = error
        await transport._start()
        await until(lambda: events)
        assert events == [("on_call_failed", reason)] and line._call is None
        # An unexpected error is an ErrorFrame, too; a call that was not answered is not an error.
        assert pushed_errors == (["the call failed: RuntimeError('x')"] if type(error) is RuntimeError else [])
    run(scenario())


def test_crossed_calls_ring_once_more():
    async def scenario():
        calls, line, transport, events = setup()
        calls.answer = asyncio.Event()
        await transport._start()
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
        await transport._start()
        await until(lambda: calls.log)
        await transport.hang_up("cancelled")
        assert calls.log == [("play", USER), ("leave", USER)] and line._call is None
        assert events == [("on_call_failed", "cancelled")]
    run(scenario())


def test_interruption_clears_the_buffer_and_the_waiting_write():
    async def scenario():
        _, _, transport, events = setup()
        await transport._start()
        await until(lambda: events)
        writing = asyncio.create_task(transport._write(b"\5\0" * 48000))      # a second of speech
        await until(lambda: len(transport._out) >= BUFFERED)
        transport._interrupt()
        assert not await writing and not transport._out
        assert await transport._write(b"\6\0" * 480)       # the next answer is not affected
        await transport.hang_up("done")
    run(scenario())


@pytest.mark.parametrize("why", ["lost", "limit"])
def test_the_call_does_not_stay_open(why, monkeypatch, pushed_errors):
    async def scenario():
        monkeypatch.setattr("pipecat_telegram.transport.LINE_LOST_SECS", 0.05)
        calls, _, transport, events = setup(max_call_secs=0.05 if why == "limit" else 60)
        calls.broken = why == "lost"
        await transport._start()
        await until(lambda: len(events) == 2)
        assert events[1][0] == "on_client_disconnected"
        assert len(pushed_errors) == (why == "lost")
        await until(lambda: calls.log[-1] == ("leave", USER))
    run(scenario())


def test_one_call_at_a_time():
    async def scenario():
        calls, line, transport, events = setup()
        await transport._start()
        await until(lambda: events)
        second, failed = call(line)
        await second._start()
        await until(lambda: failed)
        await second.hang_up()
        assert failed == [("on_call_failed", "already in a call")]
        assert transport._state is _State.CONNECTED and ("leave", USER) not in calls.log
        await transport.hang_up()
    run(scenario())


def test_one_transport_is_one_call():
    async def scenario():
        calls, line, transport, events = setup()
        await transport.hang_up()                        # before the pipeline has started
        await transport._start()
        await until(lambda: events)
        assert events == [("on_call_failed", "this transport was already used or hung up")] and not calls.log
    run(scenario())


def test_an_interruption_keeps_uninterruptible_audio():
    async def scenario():
        calls, _, transport, events = setup()
        await transport._start()
        await until(lambda: events)
        assert await transport._write(b"\5\0" * 480) and await transport._write(b"\6\0" * 960, keep=True)
        writing = asyncio.create_task(transport._write(b"\7\0" * 4800, keep=True))
        await asyncio.sleep(0)
        transport._interrupt()
        assert await writing
        await transport._played()
        assert b"".join(calls.sent).count(b"\6\0") == 960 and b"".join(calls.sent).count(b"\7\0") == 4800
        await transport.hang_up()
    run(scenario())


def test_no_burst_after_the_event_loop_was_blocked():
    async def scenario():
        calls, _, transport, events = setup()
        await transport._start()
        await until(lambda: calls.sent)
        time.sleep(0.5)
        before = len(calls.sent)
        await asyncio.sleep(0.1)
        assert len(calls.sent) - before < 15
        await transport.hang_up()
    run(scenario())


def test_params():
    async def scenario():
        audio_filter = type("Filter", (BaseAudioFilter,), dict.fromkeys(BaseAudioFilter.__abstractmethods__))()
        for given in (TransportParams, TelegramParams):
            params = setup(params=given(audio_in_filter=audio_filter))[2]._output._params
            assert params == TelegramParams(audio_in_filter=audio_filter) and params.audio_in_filter is audio_filter
            assert (params.audio_out_10ms_chunks, params.audio_out_sample_rate) == (2, 48000)
        for wrong in ({"audio_out_sample_rate": 24000}, {"audio_out_channels": 2}, {"audio_out_destinations": ["a"]}):
            with pytest.raises(ValidationError):
                setup(params=TransportParams(**wrong))
    run(scenario())


def test_names():
    async def scenario():
        transport = setup(name="call", input_name="in", output_name="out")[2]
        assert (transport.name, transport.input().name, transport.output().name) == ("call", "in", "out")
        assert transport.get_client_id(USER) == str(USER)
    run(scenario())
