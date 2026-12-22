# Add Telegram transport (community integration)

Adds [pipecat-telegram](https://github.com/de-don/pipecat-telegram), a community-maintained transport for Telegram
private calls: a Pipecat bot rings a person on Telegram, or answers when they call.

**Demo video (call, answer, interruption, hang-up):** TODO: link

## Changes

- `api-reference/server/services/transport/telegram.mdx`: the service page
- `api-reference/server/services/supported-services.mdx`: a row under Transports
- `docs.json`: the page in the navigation. No redirect, as CONTRIBUTING.md says for new pages.

## The integration

- Package: [`pipecat-telegram` on PyPI](https://pypi.org/project/pipecat-telegram/), MIT license, with a
  [changelog](https://github.com/de-don/pipecat-telegram/blob/main/CHANGELOG.md)
- Example: [`examples/bot.py`](https://github.com/de-don/pipecat-telegram/blob/main/examples/bot.py), a single file
- Tested with Pipecat v1.19.0 on Python 3.11 to 3.13
- Status: alpha. Short real calls were tested on macOS with Apple Silicon; long calls and calls from Linux are untested.

The Telegram Bot API has no calls, so the bot uses a normal Telegram user account. Telegram may limit or ban accounts
used for automation; the page and the README warn about this.

I am the author and maintainer of the package, and not affiliated with Telegram.
