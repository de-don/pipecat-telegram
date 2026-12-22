# pipecat-telegram

[![PyPI](https://img.shields.io/pypi/v/pipecat-telegram)](https://pypi.org/project/pipecat-telegram/)
[![Python](https://img.shields.io/pypi/pyversions/pipecat-telegram)](https://pypi.org/project/pipecat-telegram/)
[![CI](https://github.com/de-don/pipecat-telegram/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/de-don/pipecat-telegram/actions/workflows/ci.yml)

**Talk to your [Pipecat](https://github.com/pipecat-ai/pipecat) bot in a Telegram call.** The bot rings a person, or
answers when they call; they need nothing but Telegram.

![A Telegram call goes through pipecat-telegram into a Pipecat pipeline and back](https://raw.githubusercontent.com/de-don/pipecat-telegram/main/assets/diagram.svg)

The bot's side is a normal Telegram user account, because the Bot API has no calls. Audio goes through
[py-tgcalls](https://github.com/pytgcalls/pytgcalls), login and signaling through
[Telethon](https://github.com/LonamiWebs/Telethon).

## Compatibility

**Tested with Pipecat v1.19.0**, py-tgcalls 3.0.1 and Telethon 1.46.0, on Python 3.11 to 3.13.

This is an alpha. Short real calls were tested on macOS with Apple Silicon. On Linux only the offline tests run, in CI;
long calls are untested.

## Before you use it

- **Telegram may limit or ban accounts used for automation**, especially new ones. Use an account you can afford to
  lose, and call only people who expect it.
- **The session file gives full access to the account.** Keep it private, and use it in one process at a time.
- **Echo is not cancelled here**, only by the user's Telegram app. If the bot hears itself on a speakerphone, use a
  headset or the earpiece.

## Installation

```sh
uv add pipecat-telegram        # or: pip install pipecat-telegram
```

You also need:

- a second Telegram account, for the bot
- an API id and hash for it, from [my.telegram.org](https://my.telegram.org)
- the numeric id of the user to talk to: `python bot.py id @username`, with the [example](#run-the-example), prints it

## Usage

This rings the user. The first run asks for the login of the bot's account and keeps it in `bot.session`. Run it in the
directory where you ran the `id` command: the session finds the user by that lookup.

```python
import asyncio
import os

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.workers.runner import WorkerRunner
from pytgcalls import PyTgCalls
from telethon import TelegramClient

from pipecat_telegram import TelegramCallTransport, TelegramLine


async def main():
    async with TelegramClient("bot", int(os.environ["TELEGRAM_API_ID"]), os.environ["TELEGRAM_API_HASH"]) as client:
        calls = PyTgCalls(client)
        line = TelegramLine(calls, allowed_user_id=int(os.environ["TELEGRAM_USER_ID"]))  # before calls.start()
        await calls.start()

        transport = TelegramCallTransport(line, ring=True)  # one transport is one call
        # Put your STT, LLM and TTS between the two. As it is, the call is silent.
        worker = PipelineWorker(Pipeline([transport.input(), transport.output()]))

        @transport.event_handler("on_client_disconnected")
        @transport.event_handler("on_call_failed")
        async def over(transport, user_id_or_reason):
            await worker.cancel()

        runner = WorkerRunner()
        await runner.add_workers(worker)
        await runner.run()


asyncio.run(main())
```

To answer instead, `await line.wait_for_call()` and run a pipeline with `TelegramCallTransport(line, ring=False)`.

| Event | When |
| --- | --- |
| `on_client_connected(transport, user_id)` | The call is established. Greet the user here: earlier speech is dropped. |
| `on_client_disconnected(transport, user_id)` | An established call ended. Cancel the worker here. |
| `on_call_failed(transport, reason)` | Not answered, declined, busy, or we hung up first. Cancel the worker here. |

- **Hanging up**: push an `EndWorkerFrame` downstream, and what was queued before it is played first.
  `await transport.hang_up()` ends the call at once. The end of the pipeline ends the call, too.
- **Limits**: a call ends after 20 minutes (`max_call_secs`), or when the connection has been lost for 5 seconds.
- **One user, one call at a time**: calls from anybody else are ignored. A transport cannot be used twice.
- **Audio**: `params` takes `TelegramParams`, Pipecat's `TransportParams` with the defaults of a call. Input is
  resampled to the rate of the pipeline; output is 48 kHz mono, with at most 40 ms buffered.
- **Errors**: unexpected ones also reach the pipeline as an `ErrorFrame`.

## Run the example

[examples/bot.py](https://github.com/de-don/pipecat-telegram/blob/main/examples/bot.py) is a whole voice bot in one
file: OpenAI for speech recognition, the LLM and speech, interruptions, and a tool that lets the model hang up.

```sh
git clone https://github.com/de-don/pipecat-telegram && cd pipecat-telegram
export TELEGRAM_API_ID=... TELEGRAM_API_HASH=... OPENAI_API_KEY=...   # or put them in .env
uv run --extra example examples/bot.py id @username
export TELEGRAM_USER_ID=...                                           # what it has printed
uv run --extra example examples/bot.py call                           # or: serve, to answer
```

## Development

```sh
uv run --extra example pytest       # offline, no accounts or keys needed
uv run --extra example ruff check .
```

Changes are in the [changelog](https://github.com/de-don/pipecat-telegram/blob/main/CHANGELOG.md).

## License

[MIT](https://github.com/de-don/pipecat-telegram/blob/main/LICENSE). A community integration, built and maintained by
[Denis Dontsov](https://github.com/de-don), who is not affiliated with Telegram or the Pipecat team. The call handling
comes from [tg-voice-agent](https://github.com/de-don/tg-voice-agent), by the same author.
