"""A Pipecat transport for Telegram private calls made from a user account."""
from __future__ import annotations

import asyncio
import contextlib
import time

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
from pytgcalls import PyTgCalls, filters
from pytgcalls.exceptions import CallBusy, CallDeclined, CallDiscarded, TimedOutAnswer
from pytgcalls.types import CallConfig, ChatUpdate, Device, Direction, ExternalMedia, MediaStream, RecordStream
from pytgcalls.types.raw import AudioParameters

RATE = 48000                     # py-tgcalls external media: 48 kHz mono s16le
FRAME = RATE // 100 * 2          # bytes in 10 ms
BUFFERED = 4 * FRAME             # audio waiting in the pacer; more would delay "the bot stopped speaking"
RING_SECS = 45
LINE_LOST_SECS = 5               # without a single frame accepted: the connection is gone

FAILURES = {TimedOutAnswer: "not answered", CallDeclined: "declined", CallBusy: "busy", CallDiscarded: "hung up"}


class _CallFailed(Exception):
    """The call was not established; the message says why."""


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
        self._calls = calls
        self._user_id = allowed_user_id
        self._incoming = asyncio.Event()         # the user is calling and nobody has answered yet
        self._transport: TelegramCallTransport | None = None
        self._ringing: asyncio.Future | None = None      # an outgoing call that is not answered yet
        self._crossed = False
        self._dialing = False            # play() reports its own failures, and a crossed call is dropped by us

        status = ChatUpdate.Status
        calls.on_update(filters.stream_frame(Direction.INCOMING, Device.MICROPHONE | Device.SPEAKER))(self._on_audio)
        calls.on_update(filters.chat_update(status.LEFT_CALL | status.DISCARDED_CALL))(self._on_left)
        calls.on_update(filters.chat_update(status.INCOMING_CALL))(self._on_incoming)

    async def wait_for_call(self) -> None:
        """Wait until the allowed user calls. Answer by running a ``TelegramCallTransport`` with ``ring=False``."""
        await self._incoming.wait()

    async def _on_audio(self, _, update) -> None:
        if self._transport and update.chat_id == self._user_id:
            for frame in update.frames:
                self._transport._heard.put_nowait(frame.frame)

    async def _on_left(self, _, update) -> None:
        if update.chat_id == self._user_id:
            self._incoming.clear()
            if self._transport and not self._dialing:
                await self._transport._ended("the user hung up")

    async def _on_incoming(self, _, update) -> None:
        if update.chat_id != self._user_id:
            logger.info("ignoring a call from a user who is not allowed")
        elif self._ringing and not self._ringing.done():
            logger.info("the user is calling while we ring: starting over")
            self._crossed = True
            self._ringing.cancel()
        else:
            self._incoming.set()

    async def _connect(self, transport: TelegramCallTransport) -> None:
        if self._transport:
            raise _CallFailed("already in a call")
        self._transport = transport
        audio = AudioParameters(RATE, 1)
        stream = MediaStream(ExternalMedia.AUDIO, audio, video_flags=MediaStream.Flags.IGNORE)
        try:
            if transport._ring:
                self._dialing = True
                try:
                    await self._dial(stream)
                finally:
                    self._dialing = False
            else:
                if not self._incoming.is_set():          # the caller gave up: play() would ring them back
                    raise _CallFailed("the caller hung up before we answered")
                self._incoming.clear()
                await self._calls.play(self._user_id, stream, CallConfig(timeout=RING_SECS))
            if transport._gone:                          # record() would ring again
                raise _CallFailed("hung up")
            await self._calls.record(self._user_id, RecordStream(True, audio))
        except BaseException as exc:
            self._transport = None
            if isinstance(exc, asyncio.CancelledError | _CallFailed):
                raise
            raise _CallFailed(FAILURES.get(type(exc), repr(exc))) from exc

    async def _dial(self, stream: MediaStream) -> None:
        """Ring. If the user calls at that moment, py-tgcalls confuses the two calls: drop both, ring once more."""
        for _ in range(2):
            self._crossed = False
            self._ringing = asyncio.ensure_future(
                self._calls.play(self._user_id, stream, CallConfig(timeout=RING_SECS)))
            try:
                await self._ringing
                return
            except asyncio.CancelledError:
                if not self._crossed:                    # the pipeline is stopping
                    raise
                with contextlib.suppress(Exception):
                    await self._calls.leave_call(self._user_id)
        raise _CallFailed("busy")

    async def _send(self, chunk: bytes) -> None:
        await self._calls.send_frame(self._user_id, Device.MICROPHONE, chunk)

    async def _leave(self) -> None:
        self._transport = None
        try:
            await self._calls.leave_call(self._user_id)
        except Exception as exc:
            logger.warning(f"leave_call failed: {exc!r}")


class TelegramCallTransport(BaseTransport):
    """One private call. It starts with the pipeline and ends when the pipeline ends or is cancelled.

    Event handlers available:

    - on_client_connected(transport, user_id): the call is established
    - on_client_disconnected(transport, user_id): an established call ended, whoever ended it
    - on_call_failed(transport, reason): not answered, declined, busy...

    The pipeline does not stop by itself when the call ends or fails: cancel its worker in the last two.
    """

    def __init__(self, line: TelegramLine, *, ring: bool, params: TransportParams | None = None,
                 max_call_secs: float = 20 * 60) -> None:
        """Prepare a call; nothing happens until the pipeline starts.

        Args:
            line: The line to the user.
            ring: True to ring the user, False to answer after ``line.wait_for_call()``.
            params: Audio filters, mixer, volume and so on. Rates of the input follow the pipeline; the output
                is always 48 kHz mono.
            max_call_secs: Hang up after this time.
        """
        super().__init__()
        self._line, self._ring, self._max_call_secs = line, ring, max_call_secs
        params = (params or TransportParams(audio_out_10ms_chunks=2, audio_out_end_silence_secs=1)).model_copy(
            update={"audio_in_enabled": True, "audio_out_enabled": True, "audio_out_channels": 1,
                    "audio_out_sample_rate": RATE})
        self._heard: asyncio.Queue[bytes] = asyncio.Queue()      # the user's audio, 48 kHz
        self._connected = False
        self._gone = False               # the call is over (or failed)
        self._out = bytearray()          # audio about to be sent, 48 kHz
        self._cleared = 0                # how many times it was cleared
        self._room = asyncio.Event()     # set whenever something was taken from it
        self._connecting: asyncio.Task | None = None
        self._pacing: asyncio.Task | None = None
        self._input, self._output = _Input(self, params), _Output(self, params)
        for event in ("on_client_connected", "on_client_disconnected", "on_call_failed"):
            self._register_event_handler(event)

    def input(self) -> BaseInputTransport:
        """Get the processor that brings the user's audio into the pipeline."""
        return self._input

    def output(self) -> BaseOutputTransport:
        """Get the processor that plays the pipeline's audio to the user."""
        return self._output

    async def hang_up(self, reason: str = "we hung up") -> None:
        """End the call, or stop ringing, now. Safe to call more than once.

        Args:
            reason: For the log.
        """
        if self._gone:
            return
        if self._connecting and not self._connecting.done():
            self._connecting.cancel()
            await asyncio.wait([self._connecting])
        await self._ended(reason)
        if self._connecting:
            await self._line._leave()

    # --- the life of the call ---

    def _start(self) -> None:
        self._connecting = asyncio.create_task(self._connect())

    async def _connect(self) -> None:
        logger.info("ringing" if self._ring else "answering")
        try:
            await self._line._connect(self)
        except _CallFailed as exc:
            self._gone = True
            logger.warning(f"no call: {exc}")
            await self._call_event_handler("on_call_failed", str(exc))
            return
        self._connected = True
        logger.info("call connected")
        self._pacing = asyncio.create_task(self._pace())
        await self._input.push_frame(ClientConnectedFrame())
        await self._call_event_handler("on_client_connected", self._line._user_id)

    async def _ended(self, reason: str) -> None:
        """The call is over: release everybody who waits for it and tell the application, once."""
        if self._gone:
            return
        self._gone = True
        self._clear()
        if self._line._transport is self:
            self._line._transport = None
        if self._connected:
            self._connected = False
            logger.info(f"call ended: {reason}")
            await self._call_event_handler("on_client_disconnected", self._line._user_id)

    # --- audio to the user ---

    async def _pace(self) -> None:
        """Feed the call with 10 ms frames on a fixed clock: speech, or silence."""
        next_at = accepted = time.monotonic()
        limit = next_at + self._max_call_secs
        while self._connected:
            chunk = bytes(self._out[:FRAME]).ljust(FRAME, b"\0")
            del self._out[:FRAME]
            self._room.set()
            try:
                await self._line._send(chunk)
                accepted = time.monotonic()
            except Exception as exc:
                if time.monotonic() - accepted > LINE_LOST_SECS:     # py-tgcalls does not report a lost connection
                    logger.warning(f"send_frame failed: {exc!r}")
                    await self.hang_up("connection lost")
                    return
            if time.monotonic() > limit:
                await self.hang_up("time limit")
                return
            next_at += 0.01
            await asyncio.sleep(max(0.0, next_at - time.monotonic()))

    async def _write(self, audio: bytes) -> bool:
        """Queue audio for the pacer, waiting for room. False if it was not (completely) queued."""
        cleared = self._cleared
        for i in range(0, len(audio), FRAME):
            while self._connected and len(self._out) >= BUFFERED and cleared == self._cleared:
                self._room.clear()
                await self._room.wait()
            if not self._connected or cleared != self._cleared:
                return False
            self._out += audio[i:i + FRAME]
        return True

    def _clear(self) -> None:
        """Drop the audio not sent yet, including what a _write() is still waiting to queue."""
        self._cleared += 1
        self._out.clear()
        self._room.set()

    async def _played(self) -> None:
        while self._connected and self._out:
            self._room.clear()
            await self._room.wait()


class _Input(BaseInputTransport):
    def __init__(self, transport: TelegramCallTransport, params: TransportParams) -> None:
        super().__init__(params)
        self._call = transport
        self._listening: asyncio.Task | None = None

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        await self.set_transport_ready(frame)
        self._listening = self.create_task(self._listen())
        self._call._start()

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
    def __init__(self, transport: TelegramCallTransport, params: TransportParams) -> None:
        super().__init__(params)
        self._call = transport

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        await self.set_transport_ready(frame)

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if isinstance(frame, InterruptionFrame):         # Pipecat has emptied its queue, this empties ours
            self._call._clear()

    async def write_frame(self, frame: Frame) -> bool:
        if isinstance(frame, EndWorkerFrame):
            # The bot asked to end, and everything before that has been sent. The EndFrame that follows can take
            # seconds to get here (a TTS service may close its connection first), so hang up after a short silence.
            await self._call._write(bytes(RATE * 2))
            await self._call._played()
            await self._call.hang_up()
            return True
        return isinstance(frame, OutputAudioRawFrame) and await self._call._write(frame.audio)

    async def stop(self, frame: EndFrame) -> None:
        await super().stop(frame)                        # plays what is queued, then the end silence
        await self._call._played()
        await self._call.hang_up()

    async def cancel(self, frame: CancelFrame) -> None:
        await super().cancel(frame)
        await self._call.hang_up("cancelled")
