# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Before 1.0 a minor version may contain
breaking changes; they are marked **Breaking**.

## [0.1.3] - 2026-12-22

### Added

- An unexpected error while calling, and a lost connection, are also pushed into the pipeline as an `ErrorFrame`, as
  Pipecat's community integration guide asks. "Not answered", "declined", "busy" and the like are not errors.
- The example reads a `.env` file, and ends the call when a service becomes unusable, for example with a wrong API key.

### Changed

- The README is shorter and has a diagram; the docstrings follow Pipecat's conventions.

## [0.1.2] - 2026-12-22

### Fixed

- The process no longer aborts on exit (SIGABRT, exit code 134) after `PyTgCalls.start()`: `TelegramLine` releases the
  native ntgcalls object before the interpreter shuts down.

## [0.1.1] - 2026-12-22

### Added

- `TelegramParams`: Pipecat's `TransportParams` with the defaults of a call.
- `get_client_id()`, and the `name`, `input_name` and `output_name` arguments of Pipecat's transports.
- `examples/bot.py id @username` prints the numeric id of a user.

### Changed

- `on_call_failed` is also called when we hang up before the call is established.
- What is not set in `params` has the defaults of `TelegramParams`, also in a plain `TransportParams`. An output rate
  other than 48 kHz, more than one output channel and output destinations are errors; they were ignored before.
- The example takes the numeric `TELEGRAM_USER_ID` instead of `TELEGRAM_USER`: a username can pass to somebody else.

### Fixed

- Every call is now released in py-tgcalls, however it ends, also after a failure or a hang-up while the call is being
  set up. Before, the phone could stay in a dead call, and the next call could seem to connect without ringing.
- Cancelling the pipeline no longer interrupts a hang-up, and every `hang_up()` waits until it is done.
- A caller who gives up while we answer no longer blocks the line for up to 45 seconds, and is never called back.
- A transport that was hung up before its pipeline started, or was already used, does not call.
- An `EndWorkerFrame` pushed upstream no longer cuts off speech that is still to come.
- An interruption no longer drops uninterruptible audio.
- An output mixer no longer takes a whole CPU core while the phone rings.
- No burst of audio after the event loop was blocked.
- The example's `end_call` completes its function call.

## [0.1.0] - 2026-12-22

### Added

- `TelegramLine` and `TelegramCallTransport`: Telegram private calls, made or answered by a user account, as a Pipecat
  transport. Only one allowed user is called and answered.
- `examples/bot.py`: a voice bot with OpenAI speech recognition, LLM and speech.

[0.1.3]: https://github.com/de-don/pipecat-telegram/releases/tag/v0.1.3
[0.1.2]: https://github.com/de-don/pipecat-telegram/releases/tag/v0.1.2
[0.1.1]: https://github.com/de-don/pipecat-telegram/releases/tag/v0.1.1
[0.1.0]: https://github.com/de-don/pipecat-telegram/releases/tag/v0.1.0
