"""The transport inside a running pipeline."""
import asyncio
import importlib.util
import re
import time
from functools import partial
from pathlib import Path

import pytest
from conftest import USER, FakeCalls, setup, until, update
from pipecat.audio.mixers.base_audio_mixer import BaseAudioMixer
from pipecat.frames.frames import EndFrame, EndWorkerFrame, Frame, InputAudioRawFrame, InterruptionFrame
from pipecat.frames.frames import TTSAudioRawFrame as Speech
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.workers.runner import WorkerRunner
from pytgcalls.exceptions import TimedOutAnswer

from pipecat_telegram import TelegramCallTransport, TelegramParams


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


def in_call(scenario, before=(), after=()) -> None:
    """Run the scenario in an established call; it must make the pipeline end."""
    async def main():
        calls, line, transport, events = setup()
        listener = Listener()
        pipeline = Pipeline([transport.input(), listener, *before, transport.output(), *after])
        worker = PipelineWorker(pipeline, enable_rtvi=False)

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
        assert line._call is None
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


def test_the_end_of_the_pipeline_does_not_cancel_a_slow_hang_up():
    async def scenario(calls, line, worker, listener):
        made.append(calls)
        calls.leave_secs = 0.5
        await worker.queue_frame(EndWorkerFrame())       # the handler of on_client_disconnected cancels the worker

    made = []
    in_call(scenario)
    assert made[0].log.count(("leave", USER)) == 1


def test_an_end_from_after_the_output_waits_for_speech_that_is_still_being_made():
    class SlowTTS(FrameProcessor):
        async def process_frame(self, frame: Frame, direction) -> None:
            await super().process_frame(frame, direction)
            if isinstance(frame, Speech):
                await asyncio.sleep(1.5)
            await self.push_frame(frame, direction)

    class Ender(FrameProcessor):
        ended = False

        async def process_frame(self, frame: Frame, direction) -> None:
            await super().process_frame(frame, direction)
            if isinstance(frame, Speech) and not self.ended:
                self.ended = True
                await self.push_frame(EndWorkerFrame(), FrameDirection.UPSTREAM)
            await self.push_frame(frame, direction)

    async def scenario(calls, line, worker, listener):
        await worker.queue_frames([speech(0.2), speech(0.2)])
        await until(lambda: calls.log[-1] == ("leave", USER))
        assert spoken(calls) > 0.35

    in_call(scenario, before=[SlowTTS()], after=[Ender()])


def test_a_mixer_does_not_spin_while_it_rings():
    class Mixer(BaseAudioMixer):
        mixed = 0

        async def start(self, sample_rate): pass
        async def stop(self): pass
        async def process_frame(self, frame): pass

        async def mix(self, audio):
            self.mixed += 1
            return audio

    async def main():
        mixer = Mixer()
        calls, line, transport, events = setup(params=TelegramParams(audio_out_mixer=mixer))
        calls.answer = asyncio.Event()
        worker = PipelineWorker(Pipeline([transport.input(), transport.output()]), enable_rtvi=False)
        runner = WorkerRunner(handle_sigint=False)
        await runner.add_workers(worker)
        running = asyncio.create_task(runner.run())
        await until(lambda: calls.log)
        before = mixer.mixed
        await asyncio.sleep(0.5)
        assert 10 < mixer.mixed - before < 40            # 20 ms each
        await worker.cancel()
        await running
        assert events == [("on_call_failed", "cancelled")] and line._call is None
    asyncio.run(main())


def test_readme(monkeypatch):
    """The snippet runs as it is, given the environment variables."""
    class Client:
        def __init__(self, *args):
            assert args == ("bot", 1, "hash")

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

    class Calls(FakeCalls):
        def __init__(self, client):
            super().__init__()
            self.error = TimedOutAnswer()
            made.append(self)

        async def start(self):
            pass

    made = []
    monkeypatch.setattr("telethon.TelegramClient", Client)
    monkeypatch.setattr("pytgcalls.PyTgCalls", Calls)
    for name, value in {"API_ID": "1", "API_HASH": "hash", "USER_ID": str(USER)}.items():
        monkeypatch.setenv(f"TELEGRAM_{name}", value)
    readme = (Path(__file__).parent.parent / "README.md").read_text()
    snippet = next(code for code in re.findall(r"```python\n(.*?)```", readme, re.S) if "PipelineWorker" in code)
    exec(compile(snippet, "README.md", "exec"), {"__name__": "__main__"})
    assert made[0].log[0] == ("play", USER)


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
            await bot.run_bot(transport)
            assert events == [("on_call_failed", "not answered")]
            calls.error = None
            for _ in range(2):
                calls.sent.clear()
                await line._on_incoming(None, update())
                await line.wait_for_call()
                talking = asyncio.create_task(bot.run_bot(TelegramCallTransport(line, ring=False)))
                await until(lambda: calls.sent)
                await line._on_left(None, update())
                await talking
            answered = [("play", USER), ("record", USER), ("leave", USER)]
            assert calls.log == [("play", USER), ("leave", USER)] + answered * 2
    asyncio.run(main())
