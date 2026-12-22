"""Telegram private call transport implementation for Pipecat.

``TelegramLine`` is the line to one Telegram user and outlives the calls; ``TelegramCallTransport`` is one call on it.
Audio goes through py-tgcalls, on a Telethon client that is logged in to a user account.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import gc
import time
import weakref
from enum import Enum
from itertools import compress
from typing import Any, Literal

from loguru import logger
from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import (
    CancelFrame,
    ClientConnectedFrame,
    EndFrame,
    EndWorkerFrame,
    Frame,
    InputAudioRawFrame,
    InterruptionFrame,
    OutputAudioRawFrame,
    StartFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.transports.base_input import BaseInputTransport
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.utils.errors import ErrorCategory
from pydantic import Field
from pytgcalls import PyTgCalls, filters
from pytgcalls.exceptions import CallBusy, CallDeclined, CallDiscarded, NotInCallError, TimedOutAnswer
from pytgcalls.types import CallConfig, ChatUpdate, Device, Direction, ExternalMedia, MediaStream, RecordStream
from pytgcalls.types.raw import AudioParameters

RATE = 48000                     # py-tgcalls external media: 48 kHz mono s16le
FRAME = RATE // 100 * 2          # bytes in 10 ms
BUFFERED = 4 * FRAME             # audio waiting in the pacer; more would delay "the bot stopped speaking"
RING_SECS = 45
REPLY_SECS = 5                   # for Telegram to answer a request before we hang up without it
LINE_LOST_SECS = 5               # without a single frame accepted: the connection is gone
LATE_SECS = 0.05                 # the pacer does not catch up on more than this

FAILURES = {TimedOutAnswer: "not answered", CallDeclined: "declined", CallBusy: "busy", CallDiscarded: "hung up"}


class TelegramParams(TransportParams):
    """Pipecat's ``TransportParams`` with the defaults of a call. The output is always 48 kHz mono.

    Parameters:
        audio_in_enabled: On, the bot hears the user.
        audio_out_enabled: On, the user hears the bot.
        audio_out_10ms_chunks: 2, so an interruption takes effect quickly.
        audio_out_end_silence_secs: 1, enough for the last word to arrive.
        audio_out_sample_rate: Fixed by py-tgcalls.
        audio_out_channels: Fixed by py-tgcalls.
        audio_out_destinations: Not supported, a call has one.
    """

    audio_in_enabled: bool = True
    audio_out_enabled: bool = True
    audio_out_10ms_chunks: int = 2
    audio_out_end_silence_secs: int = 1
    audio_out_sample_rate: Literal[48000] = RATE
    audio_out_channels: Literal[1] = 1
    audio_out_destinations: list[str] = Field(default_factory=list, max_length=0)


class _State(Enum):
    NEW = "new"
    CONNECTING = "connecting"        # ringing or answering
    CONNECTED = "connected"
    OVER = "over"                    # failed or ended; py-tgcalls is released in the background


class _CallFailed(Exception):
    """The call was not established; the message says why."""


def _release_ntgcalls(ref) -> None:
    """Destroy the native ntgcalls object before the interpreter exits.

    The callbacks that ``PyTgCalls.start()`` registers keep it alive until the C++ static destructors run, and
    ntgcalls aborts there (SIGABRT, exit code 134). Dropping it while Python is still up avoids that.
    """
    if calls := ref():
        calls._binding = None
        gc.collect()


class TelegramLine:
    """The line to one Telegram user: one call at a time, calls from anybody else are ignored.

    Create it once, before ``calls.start()``; it outlives the calls. Each call is a ``TelegramCallTransport``.
    """

    def __init__(self, calls: PyTgCalls, allowed_user_id: int) -> None:
        """Subscribe to the updates of py-tgcalls.

        Args:
            calls: The py-tgcalls client of the user account that makes and takes the calls.
            allowed_user_id: The numeric id of the only user to call and to answer.
        """
        atexit.register(_release_ntgcalls, weakref.ref(calls))
        self._calls = calls
        self._user_id = allowed_user_id
        self._incoming = asyncio.Event()         # the user is calling and nobody has answered yet
        self._call: TelegramCallTransport | None = None  # the call that has the line, until it is released
        self._releasing = asyncio.Lock()
        self._ringing: asyncio.Task | None = None        # play() of an outgoing call
        self._crossed = False                    # the user called while we rang

        status = ChatUpdate.Status
        calls.on_update(filters.stream_frame(Direction.INCOMING, Device.MICROPHONE | Device.SPEAKER))(self._on_audio)
        calls.on_update(filters.chat_update(status.LEFT_CALL | status.DISCARDED_CALL))(self._on_left)
        calls.on_update(filters.chat_update(status.INCOMING_CALL))(self._on_incoming)

    async def wait_for_call(self) -> None:
        """Wait until the allowed user calls.

        Answer by running a pipeline with a ``TelegramCallTransport`` that has ``ring=False``.
        """
        await self._incoming.wait()

    async def _on_audio(self, _, update) -> None:
        if self._call and update.chat_id == self._user_id:
            for frame in update.frames:
                self._call._heard.put_nowait(frame.frame)

    async def _on_left(self, _, update) -> None:
        if update.chat_id != self._user_id:
            return
        self._incoming.clear()
        call = self._call
        if call and not self._crossed:           # a crossed call was dropped by us
            if self._ringing:                    # play() is about to raise "declined" or "busy": let it
                await asyncio.wait([self._ringing], timeout=1)
            call._close("the user hung up")
            call._connecting.cancel()

    async def _on_incoming(self, _, update) -> None:
        if update.chat_id != self._user_id:
            logger.info("ignoring a call from a user who is not allowed")
        elif self._ringing and not self._ringing.done():
            logger.info("the user is calling while we ring: starting over")
            self._crossed = True
            self._ringing.cancel()
        elif not self._call or self._call._state is _State.OVER:
            self._incoming.set()
        else:
            logger.info("ignoring a second call from the user")

    async def _connect(self, call: TelegramCallTransport) -> None:
        async with self._releasing:              # the previous call may still be on its way out
            if self._call:
                raise _CallFailed("already in a call")
            if call._state is not _State.CONNECTING:
                raise _CallFailed("hung up")
            self._call = call
        self._crossed = False
        calling = self._incoming.is_set() and await self._known_to_telegram()
        self._incoming.clear()
        audio = AudioParameters(RATE, 1)
        stream = MediaStream(ExternalMedia.AUDIO, audio, video_flags=MediaStream.Flags.IGNORE)
        if call._ring:
            await self._dial(call, stream)
        elif calling:
            await self._calls.play(self._user_id, stream, CallConfig(timeout=RING_SECS))
        else:                                    # play() would ring them back
            raise _CallFailed("the caller hung up before we answered")
        await self._calls.record(self._user_id, RecordStream(True, audio))

    async def _dial(self, call: TelegramCallTransport, stream: MediaStream) -> None:
        """Ring. If the user calls at that moment, py-tgcalls confuses the two calls: drop both, ring once more."""
        for _ in range(2):
            self._crossed = False
            self._ringing = asyncio.create_task(
                self._calls.play(self._user_id, stream, CallConfig(timeout=RING_SECS)))
            try:
                return await self._ringing
            except asyncio.CancelledError:
                if not self._crossed or call._state is _State.OVER:
                    raise
                await self._leave()
        raise _CallFailed("busy")

    async def _known_to_telegram(self) -> bool:
        """Whether there is a call that leave_call() can end. py-tgcalls has no public way to ask."""
        return await self._calls._app.get_input_call(self._user_id) is not None

    async def _send(self, chunk: bytes) -> None:
        await self._calls.send_frame(self._user_id, Device.MICROPHONE, chunk)

    async def _release(self, call: TelegramCallTransport) -> None:
        """Make py-tgcalls forget the call, however it ended, and free the line."""
        async with self._releasing:
            if self._call is not call:           # it never got the line
                return
            # Cancelled before Telegram has named the call, play() would leave the phone ringing.
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(REPLY_SECS):
                    while not call._connecting.done() and not await self._known_to_telegram():
                        await asyncio.sleep(0.01)
            call._connecting.cancel()
            await asyncio.wait([call._connecting])
            await self._leave()
            self._call = None

    async def _leave(self) -> None:
        for _ in range(2):                       # the first one only drops the request if the call was not answered
            try:
                async with asyncio.timeout(REPLY_SECS):
                    await self._calls.leave_call(self._user_id)
            except NotInCallError:
                return
            except Exception as exc:
                logger.warning(f"leave_call failed: {exc!r}")
            if self._incoming.is_set():          # the user is calling again, that one is not ours to drop
                return


class TelegramCallTransport(BaseTransport):
    """One private call. It starts with the pipeline and ends when the pipeline ends or is cancelled.

    Event handlers available:

    - on_client_connected(transport, user_id): the call is established
    - on_client_disconnected(transport, user_id): an established call ended, whoever ended it
    - on_call_failed(transport, reason): not answered, declined, busy, we hung up first...

    The pipeline does not stop by itself when the call ends or fails: cancel its worker in the last two.

    Unexpected errors (not "declined", "busy" and the like) are also pushed upstream as an ``ErrorFrame``.

    Examples:
        Ring the user and connect the call to a pipeline::

            line = TelegramLine(calls, allowed_user_id=user_id)
            await calls.start()
            transport = TelegramCallTransport(line, ring=True)
            pipeline = Pipeline([transport.input(), stt, user_aggregator, llm, tts, transport.output()])
    """

    def __init__(self, line: TelegramLine, *, ring: bool, params: TransportParams | None = None,
                 max_call_secs: float = 20 * 60, name: str | None = None, input_name: str | None = None,
                 output_name: str | None = None) -> None:
        """Prepare a call; nothing happens until the pipeline starts.

        Args:
            line: The line to the user.
            ring: True to ring the user, False to answer after ``line.wait_for_call()``.
            params: Audio filters, mixer, volume and so on. What is not set has the defaults of ``TelegramParams``.
            max_call_secs: Hang up after this time.
            name: Optional name for the transport.
            input_name: Optional name for the input processor.
            output_name: Optional name for the output processor.
        """
        super().__init__(name=name, input_name=input_name, output_name=output_name)
        self._line, self._ring, self._max_call_secs = line, ring, max_call_secs
        given = {field: getattr(params, field) for field in params.model_fields_set} if params else {}
        params = TelegramParams(**given)
        self._state = _State.NEW
        self._heard: asyncio.Queue[bytes] = asyncio.Queue()      # the user's audio, 48 kHz
        self._out = bytearray()          # audio about to be sent, 48 kHz
        self._keep = bytearray()         # for every byte of it: 1 if an interruption must not drop it
        self._cleared = 0                # how many times there was an interruption
        self._room = asyncio.Event()     # set whenever something was taken from _out
        self._connecting: asyncio.Task | None = None
        self._pacing: asyncio.Task | None = None
        self._closing: asyncio.Task | None = None
        self._input = _Input(self, params, name=input_name)
        self._output = _Output(self, params, name=output_name)
        for event in ("on_client_connected", "on_client_disconnected", "on_call_failed"):
            self._register_event_handler(event)

    def input(self) -> BaseInputTransport:
        """Get the processor that brings the user's audio into the pipeline.

        Returns:
            The input transport, the first processor of the pipeline.
        """
        return self._input

    def output(self) -> BaseOutputTransport:
        """Get the processor that plays the pipeline's audio to the user.

        Returns:
            The output transport.
        """
        return self._output

    def get_client_id(self, client: Any) -> str:
        """Get the id of a client.

        Args:
            client: The client as passed to the events: the numeric id of the Telegram user.

        Returns:
            The id as a string.
        """
        return str(client)

    async def hang_up(self, reason: str = "we hung up") -> None:
        """End the call, or stop ringing, and wait until that is done. Safe to call more than once.

        Args:
            reason: For the log, and for ``on_call_failed`` if the call was not established yet.
        """
        await asyncio.shield(self._close(reason))

    # --- the life of the call: NEW -> CONNECTING -> CONNECTED -> OVER, and from any of them to OVER ---

    async def _start(self) -> None:
        if self._state is _State.NEW:
            self._state = _State.CONNECTING
            self._connecting = self._input.create_task(self._connect())
        elif self._state is _State.OVER:
            await self._call_event_handler("on_call_failed", "this transport was already used or hung up")

    async def _connect(self) -> None:
        logger.info("ringing" if self._ring else "answering")
        try:
            await self._line._connect(self)
        except Exception as exc:
            reason = str(exc) if isinstance(exc, _CallFailed) else FAILURES.get(type(exc))
            if not reason and self._state is _State.CONNECTING:
                await self._push_error("the call failed", exc)
            self._close(reason or repr(exc))
        if self._state is not _State.CONNECTING:
            return
        self._state = _State.CONNECTED
        logger.info("call connected")
        self._pacing = self._input.create_task(self._pace())
        await self._call_event_handler("on_client_connected", self._line._user_id)
        await self._input.push_frame(ClientConnectedFrame())

    async def _push_error(self, what: str, exc: Exception) -> None:
        await self._input.push_error(f"{what}: {exc!r}", exception=exc, category=ErrorCategory.UNKNOWN)

    def _close(self, reason: str) -> asyncio.Task:
        """The only way to OVER. The task is not Pipecat's: it has to finish without the pipeline, too."""
        if not self._closing:
            state, self._state = self._state, _State.OVER
            self._room.set()                     # nobody waits for a call that is over
            self._closing = asyncio.create_task(self._end(state, reason))
        return self._closing

    async def _end(self, state: _State, reason: str) -> None:
        if state is _State.CONNECTED:
            logger.info(f"call ended: {reason}")
            self._pacing.cancel()
            await self._call_event_handler("on_client_disconnected", self._line._user_id)
        elif state is _State.CONNECTING:
            logger.warning(f"no call: {reason}")
            await self._call_event_handler("on_call_failed", reason)
        await self._line._release(self)

    # --- audio to the user ---

    async def _pace(self) -> None:
        """Feed the call with 10 ms frames on a fixed clock: speech, or silence."""
        next_at = accepted = time.monotonic()
        limit = next_at + self._max_call_secs
        while self._state is _State.CONNECTED:
            chunk = bytes(self._out[:FRAME]).ljust(FRAME, b"\0")
            del self._out[:FRAME], self._keep[:FRAME]
            self._room.set()
            try:
                await self._line._send(chunk)
                accepted = time.monotonic()
            except Exception as exc:
                if time.monotonic() - accepted > LINE_LOST_SECS:     # py-tgcalls does not report a lost connection
                    await self._push_error("the connection was lost", exc)
                    self._close("connection lost")
            now = time.monotonic()
            if now > limit:
                self._close("time limit")
            next_at += 0.01
            if now - next_at > LATE_SECS:                # the event loop was blocked: a burst would not help
                logger.debug(f"audio is {now - next_at:.2f} s late")
                next_at = now
            await asyncio.sleep(max(0.0, next_at - now))

    async def _write(self, audio: bytes, keep: bool = False) -> bool:
        """Queue audio for the pacer, waiting for room. False if it was not (completely) queued."""
        cleared = self._cleared

        def dropped() -> bool:
            return self._state is not _State.CONNECTED or (not keep and cleared != self._cleared)

        for i in range(0, len(audio), FRAME):
            while len(self._out) >= BUFFERED and not dropped():
                self._room.clear()
                await self._room.wait()
            if dropped():
                return False
            chunk = audio[i:i + FRAME]
            self._out += chunk
            self._keep += bytes([keep]) * len(chunk)
        return True

    def _interrupt(self) -> None:
        """Drop the interruptible audio not sent yet, including what a _write() is still waiting to queue."""
        self._cleared += 1
        self._out = bytearray(compress(self._out, self._keep))
        self._keep = bytearray(b"\1" * len(self._out))
        self._room.set()

    async def _played(self) -> None:
        while self._state is _State.CONNECTED and self._out:
            self._room.clear()
            await self._room.wait()


class _Input(BaseInputTransport):
    def __init__(self, transport: TelegramCallTransport, params: TransportParams, **kwargs) -> None:
        super().__init__(params, **kwargs)
        self._call = transport
        self._listening: asyncio.Task | None = None

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        await self.set_transport_ready(frame)
        if not self._listening:
            self._listening = self.create_task(self._listen())
        await self._call._start()

    async def _listen(self) -> None:
        resampler, chunk = create_stream_resampler(), bytearray()
        while True:
            chunk += await self._call._heard.get()
            if len(chunk) >= 2 * FRAME:                  # 20 ms, like other transports
                audio = await resampler.resample(bytes(chunk), RATE, self.sample_rate)
                chunk.clear()
                await self.push_audio_frame(InputAudioRawFrame(audio, self.sample_rate, 1))

    async def cleanup(self) -> None:
        await self._call.hang_up("the pipeline stopped")         # the one hook Pipecat always runs
        if self._listening:
            await self.cancel_task(self._listening)
            self._listening = None
        await super().cleanup()


class _Output(BaseOutputTransport):
    def __init__(self, transport: TelegramCallTransport, params: TransportParams, **kwargs) -> None:
        super().__init__(params, **kwargs)
        self._call = transport

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        await self.set_transport_ready(frame)

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if isinstance(frame, InterruptionFrame):         # Pipecat has emptied its queue, this empties ours
            self._call._interrupt()

    async def _handle_upstream_frame(self, frame: Frame) -> None:
        """Write nothing: an EndWorkerFrame from there would not wait for the speech before it.

        It goes on to the worker, whose EndFrame comes back in its turn.
        """

    async def write_frame(self, frame: Frame) -> bool:
        if isinstance(frame, EndWorkerFrame):
            # The bot asked to end, and everything before that has been sent. The EndFrame that follows can take
            # seconds to get here (a TTS service may close its connection first), so hang up after a short silence.
            await self._call._write(bytes(RATE * 2))
            await self._call._played()
            await self._call.hang_up()
            return True
        if not isinstance(frame, OutputAudioRawFrame):
            return False
        if self._params.audio_out_mixer and self._call._state is not _State.CONNECTED:
            await asyncio.sleep(len(frame.audio) / (RATE * 2))      # a mixer always has more: do not spin
        return await self._call._write(frame.audio, keep=not frame.interruptible)

    async def stop(self, frame: EndFrame) -> None:
        await super().stop(frame)                        # plays what is queued, then the end silence
        await self._call._played()
        await self._call.hang_up()

    async def cancel(self, frame: CancelFrame) -> None:
        await super().cancel(frame)
        await self._call.hang_up("cancelled")
