# pipecat-telegram

Telegram private calls as a [Pipecat](https://github.com/pipecat-ai/pipecat) transport: your voice bot rings a person
on Telegram, or answers when they call. The bot's side is a normal Telegram user account, because the Bot API has no
calls. Audio goes through [py-tgcalls](https://github.com/pytgcalls/pytgcalls), login and signaling through
[Telethon](https://github.com/LonamiWebs/Telethon).

> **Alpha.** Tested on macOS with Apple Silicon: simulated calls, and short real Telegram calls (ringing, a
> conversation, hanging up). Linux and long calls are untested.

**Tested with Pipecat v1.19.0**, Python 3.11 to 3.13, py-tgcalls 3.0.1, Telethon 1.46.0.

## Before you use it

- **Telegram may limit or ban accounts used for automation**, especially new ones. Do not use an account you cannot
  afford to lose, and call only people who expect it.
- **Echo.** The transport does not cancel echo; it relies on the caller's Telegram app. One speakerphone attempt on an
  iPhone did not make the bot hear itself. If it does on your device, use a headset or the earpiece.
- The Telegram session file gives full access to the account. Keep it private, and do not use one session in two
  processes at once.

## Install

```sh
uv add pipecat-telegram        # or: pip install pipecat-telegram
```

You need an API id and hash from [my.telegram.org](https://my.telegram.org), and a second Telegram account for the bot.

## Use

The bot calls and answers one user, given by the numeric id, because a username can pass to somebody else. Set
`TELEGRAM_API_ID` and `TELEGRAM_API_HASH`, then save this as `user_id.py` and run `python user_id.py @username`. It
prints the id, and lets the session file, `bot.session`, find the user by it:

```python
import asyncio
import os
import sys

from telethon import TelegramClient

async def main():
    async with TelegramClient("bot", int(os.environ["TELEGRAM_API_ID"]), os.environ["TELEGRAM_API_HASH"]) as client:
        print((await client.get_entity(sys.argv[1])).id)

asyncio.run(main())
```

Set `TELEGRAM_USER_ID` to that id. This rings the user, in the same directory:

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
    # Asks for the login on the first run.
    async with TelegramClient("bot", int(os.environ["TELEGRAM_API_ID"]), os.environ["TELEGRAM_API_HASH"]) as client:
        calls = PyTgCalls(client)
        line = TelegramLine(calls, allowed_user_id=int(os.environ["TELEGRAM_USER_ID"]))     # before calls.start()
        await calls.start()

        transport = TelegramCallTransport(line, ring=True)      # one transport is one call
        # Put your STT, LLM and TTS between the two.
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

- The call starts with the pipeline and ends with it. To let the bot hang up, push an `EndWorkerFrame` downstream: what
  was queued before it is played first. `await transport.hang_up()` ends the call at once, and returns when Telegram
  has been told.
- Events: `on_client_connected(transport, user_id)`, `on_client_disconnected(transport, user_id)` and
  `on_call_failed(transport, reason)`, also when we hang up before the user has answered. The pipeline goes on after
  the last two, so cancel its worker there.
- What the bot says before `on_client_connected` is dropped: greet the user in that event.
- One line is one user and one call at a time. Calls from anybody else are ignored. A transport cannot be used twice.
- `params` takes `TelegramParams`: Pipecat's `TransportParams` (filters, mixer, volume) with defaults for a call. Input
  is resampled to the rate of the pipeline; output is always 48 kHz mono, to one destination.
- A call ends after 20 minutes (`max_call_secs`), and when the connection has been lost for 5 seconds.

## Example

[examples/bot.py](https://github.com/de-don/pipecat-telegram/blob/main/examples/bot.py) is a whole voice bot in about 100
lines: Pipecat's default turn detection, OpenAI for speech recognition, the LLM and speech, interruptions, and a tool
that lets the model hang up.

```sh
git clone https://github.com/de-don/pipecat-telegram && cd pipecat-telegram
export TELEGRAM_API_ID=... TELEGRAM_API_HASH=... OPENAI_API_KEY=...
uv run --extra example examples/bot.py id @username
export TELEGRAM_USER_ID=...                      # what it has printed
uv run --extra example examples/bot.py call      # or: serve
```

## Latency

From the last sound of the caller to the first sound of the bot: **median 2.75 s, from 2.19 to 4.49 s**, in 3 simulated
calls of 5 turns each, and about 2.2 to 3.7 s in one real call of 5 turns. Both used the prototype of this package on an
M1 Max with faster-whisper `small` on the CPU, an agent behind an OpenAI-compatible API and ElevenLabs, not the example
above, which was slower in a short real call with OpenAI for everything.
Most of it is speech recognition (0.8 s), the LLM (median 1.04 s to the first text) and speech synthesis (0.2 s to the
first audio), so expect other numbers with other services. The transport itself buffers at most 40 ms of output.

## Development

```sh
uv sync --extra example
uv run --extra example pytest       # offline, no accounts or keys needed
uv run --extra example ruff check .
```

## License

[MIT](https://github.com/de-don/pipecat-telegram/blob/main/LICENSE). The call handling comes from
[tg-voice-agent](https://github.com/de-don/tg-voice-agent), by the same author. This is a community integration,
maintained by its author and not affiliated with Telegram or with the Pipecat team.
