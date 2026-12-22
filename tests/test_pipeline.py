"""The transport inside a running pipeline."""
import asyncio
import importlib.util
import time
from functools import partial
from pathlib import Path

import pytest
from conftest import USER, setup, until, update
from pipecat.frames.frames import EndFrame, EndWorkerFrame, Frame, InputAudioRawFrame, InterruptionFrame
from pipecat.frames.frames import TTSAudioRawFrame as Speech
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.workers.runner import WorkerRunner
from pytgcalls.exceptions import TimedOutAnswer

from pipecat_telegram import TelegramCallTransport


class Listener(FrameProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.heard: list[InputAudioRawFrame] = []

    async def process_frame(self, frame: Frame, direction) -> None:
        await super().process_frame(frame, direction)
        if isinstance(frame, InputAudioRawFrame):
            self.heard.append(frame)
        await self.push_frame(frame, direction)


def speech(seconds: float) -> Speech:
    return Speech(b"\0\x10" * int(24000 * seconds), 24000, 1)


def spoken(calls) -> float:
    """Seconds of sound that were sent."""
    return sum(any(chunk) for chunk in calls.sent) / 100


def in_call(scenario) -> None:
    """Run the scenario in an established call; it must make the pipeline end."""
    async def main():
        calls, line, transport, events = setup()
        listener = Listener()
        worker = PipelineWorker(Pipeline([transport.input(), listener, transport.output()]), enable_rtvi=False)

        @transport.event_handler("on_client_disconnected")
        async def disconnected(*_):
            await worker.cancel()

        runner = WorkerRunner(handle_sigint=False)
        await runner.add_workers(worker)
        async with asyncio.timeout(20):
            running = asyncio.create_task(runner.run())
            await until(lambda: events)
            await scenario(calls, line, worker, listener)
            await running
        assert events == [("on_client_connected", USER), ("on_client_disconnected", USER)]
        assert line._transport is None
    asyncio.run(main())


def test_the_user_is_heard_at_the_rate_of_the_pipeline():
    async def scenario(calls, line, worker, listener):
        for _ in range(100):                             # a second
            await line._on_audio(None, update(audio=b"\0\x10" * 480))
        await until(lambda: sum(len(f.audio) for f in listener.heard) > 0.9 * 32000)
        assert {(f.sample_rate, f.num_channels) for f in listener.heard} == {(16000, 1)}
        assert sum(len(f.audio) for f in listener.heard) <= 32000
        await line._on_left(None, update())
    in_call(scenario)


@pytest.mark.parametrize("end", [EndFrame, EndWorkerFrame])
def test_everything_is_played_in_real_time_before_we_hang_up(end):
    async def scenario(calls, line, worker, listener):
        started = time.monotonic()
        await worker.queue_frames([speech(1), end()])
        await until(lambda: calls.log[-1] == ("leave", USER))
        assert 0.95 < spoken(calls) < 1.1 and time.monotonic() - started > 1
        assert calls.log.count(("leave", USER)) == 1
    in_call(scenario)


def test_an_interruption_silences_the_bot():
    async def scenario(calls, line, worker, listener):
        await worker.queue_frame(speech(5))
        await until(lambda: spoken(calls) > 0.2)
        await worker.queue_frame(InterruptionFrame())
        await asyncio.sleep(0.2)
        before = spoken(calls)
        await asyncio.sleep(0.3)
        assert spoken(calls) == before < 1
        await worker.cancel()
        await until(lambda: calls.log[-1] == ("leave", USER))
    in_call(scenario)


def test_example(monkeypatch):
    """Both ways to use the example's pipeline return: `serve` waits for that before it takes the next call."""
    pytest.importorskip("openai")
    monkeypatch.setenv("OPENAI_API_KEY", "none")
    monkeypatch.setenv("OPENAI_BASE_URL", "http://127.0.0.1:9/v1")       # nobody listens there
    spec = importlib.util.spec_from_file_location("bot", Path(__file__).parent.parent / "examples/bot.py")
    bot = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bot)
    monkeypatch.setattr(bot, "OpenAIRealtimeTTSService",
                        partial(bot.OpenAIRealtimeTTSService, base_url="ws://127.0.0.1:9"))

    async def main():
        async with asyncio.timeout(30):
            calls, line, transport, events = setup()
            calls.error = TimedOutAnswer()
            await bot.talk(transport)
            assert events == [("on_call_failed", "not answered")]
            calls.error = None
            for _ in range(2):
                calls.sent.clear()
                await line._on_incoming(None, update())
                await line.wait_for_call()
                talking = asyncio.create_task(bot.talk(TelegramCallTransport(line, ring=False)))
                await until(lambda: calls.sent)
                await line._on_left(None, update())
                await talking
            assert calls.log == [("play", USER)] + [("play", USER), ("record", USER)] * 2
    asyncio.run(main())
