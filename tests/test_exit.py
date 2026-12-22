import subprocess
import sys

# A real PyTgCalls with the real native library; only the Telegram side is faked.
SCRIPT = """
import asyncio, sys
from unittest.mock import AsyncMock, MagicMock
from telethon import TelegramClient
from pytgcalls import PyTgCalls
from pytgcalls.pytgcalls_session import PyTgCallsSession
from pipecat_telegram import TelegramLine

PyTgCallsSession.start = AsyncMock()

async def main():
    calls = PyTgCalls(TelegramClient(sys.argv[1], 1, "x"))
    app = MagicMock(is_connected=True, no_updates=False, get_id=AsyncMock(return_value=1), resolve_peer=AsyncMock())
    calls._app, calls._env_checker, calls._handle_mtproto = app, MagicMock(), lambda: None
    TelegramLine(calls, allowed_user_id=1)
    await calls.start()

asyncio.run(main())
"""


def test_process_exits_cleanly_after_calls_started(tmp_path):
    """Without the release at exit ntgcalls aborts here with SIGABRT."""
    done = subprocess.run([sys.executable, "-c", SCRIPT, str(tmp_path / "s")], capture_output=True, timeout=60)
    assert done.returncode == 0, done.stderr.decode()[-2000:]
