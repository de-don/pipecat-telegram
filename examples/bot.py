"""A voice bot on a Telegram call.

    python examples/bot.py id @username     # print the numeric id of a user, for TELEGRAM_USER_ID
    python examples/bot.py call             # ring that user and talk
    python examples/bot.py serve            # answer calls from that user, until Ctrl-C

Environment: TELEGRAM_API_ID and TELEGRAM_API_HASH (from https://my.telegram.org), TELEGRAM_USER_ID (the only person
the bot talks to; an id, because a username can pass to somebody else) and OPENAI_API_KEY. The first run asks for the
phone number and the login code of the account that makes the calls, and keeps the login in bot.session: treat that
file like a password. Run `id` first: it also lets the session find the user by the id.
"""
import asyncio
import os
import sys

from pipecat.frames.frames import EndWorkerFrame, FunctionCallResultProperties, TTSSpeakFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.services.llm_service import FunctionCallParams
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.services.openai.stt import OpenAISTTService
from pipecat.services.openai.tts import OpenAIRealtimeTTSService
from pipecat.workers.runner import WorkerRunner
from pytgcalls import PyTgCalls
from telethon import TelegramClient

from pipecat_telegram import TelegramCallTransport, TelegramLine

PROMPT = """You are on a phone call. Answer in one to three short spoken sentences: no markdown, lists or emoji.
The text comes from speech recognition and may contain errors. When the user says goodbye, call end_call."""


async def end_call(params: FunctionCallParams):
    """Say goodbye and hang up. Use it when the user wants to end the call."""
    await params.result_callback({"status": "ok"}, properties=FunctionCallResultProperties(run_llm=False))
    await params.llm.push_frame(TTSSpeakFrame("Goodbye!"))
    await params.llm.push_frame(EndWorkerFrame())       # takes effect after the farewell has been played


async def talk(transport: TelegramCallTransport) -> None:
    """Run one call, from the first ring to the end."""
    api_key = os.environ["OPENAI_API_KEY"]
    llm = OpenAILLMService(api_key=api_key, settings=OpenAILLMService.Settings(system_instruction=PROMPT))
    # Silero VAD and Smart Turn, which decide when the user has finished, are Pipecat's defaults.
    aggregators = LLMContextAggregatorPair(LLMContext(tools=[end_call]))
    pipeline = Pipeline([
        transport.input(),
        OpenAISTTService(api_key=api_key),
        aggregators.user(),
        llm,
        OpenAIRealtimeTTSService(api_key=api_key),
        transport.output(),
        aggregators.assistant(),
    ])
    worker = PipelineWorker(pipeline, params=PipelineParams(enable_metrics=True))

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, user_id):
        await worker.queue_frame(TTSSpeakFrame("Hi! How can I help?"))

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, user_id):
        await worker.cancel()

    @transport.event_handler("on_call_failed")
    async def on_call_failed(transport, reason):
        await worker.cancel()

    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    try:
        await runner.run()
    finally:
        await transport.hang_up()       # on Ctrl-C too, do not leave the line open


async def main(command: str, username: str = "") -> None:
    client = TelegramClient("bot", int(os.environ["TELEGRAM_API_ID"]), os.environ["TELEGRAM_API_HASH"])
    async with client:                  # logs in on the first run
        if command == "id":
            print((await client.get_entity(username)).id)
            return
        calls = PyTgCalls(client)
        line = TelegramLine(calls, allowed_user_id=int(os.environ["TELEGRAM_USER_ID"]))
        await calls.start()
        if command == "call":
            await talk(TelegramCallTransport(line, ring=True))
        while command == "serve":
            await line.wait_for_call()
            await talk(TelegramCallTransport(line, ring=False))


if __name__ == "__main__":
    if sys.argv[1:] not in (["call"], ["serve"], ["id", sys.argv[-1]]):
        sys.exit(__doc__)
    try:
        asyncio.run(main(*sys.argv[1:]))
    except KeyboardInterrupt:
        pass
