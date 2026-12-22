# Demo video, about 45 seconds

Shows what the guide asks for: the core function and an interruption. One take, no cuts during the call, so that the
delays are real.

## Before recording

- Film the phone and the laptop together with a second device. A screen recording of the phone may lack the sound of
  the call.
- Phone: speakerphone on, volume high, Do Not Disturb on with calls from the bot's account allowed. If the bot hears
  itself, lower the volume.
- Privacy: name the bot's contact "Pipecat Bot", without a phone number or a personal photo. Neither the `id` command,
  nor `.env`, nor other chats may be in the picture.
- Laptop: a large font, an empty terminal in the repository, the environment set, and the login done before.
- Make one trial call, and check the sound of the recording.

## Script

| Time | Picture | Sound |
| --- | --- | --- |
| 0:00 | Terminal: `uv run --extra example examples/bot.py call`, Enter | You: "This is a Pipecat bot calling me on Telegram." |
| 0:05 | **Call**: the phone rings, "Pipecat Bot" on the screen | The ringtone |
| 0:09 | **Answer**: tap the green button; the terminal logs `call connected` | Bot: "Hi! How can I help?" |
| 0:13 | The phone, with the running call | You: "Tell me about the history of the telephone." |
| 0:17 | | Bot starts to answer |
| 0:21 | **Interrupt**, in the middle of its sentence | You: "Wait, just tell me who invented it." |
| 0:23 | The bot stops at once | Bot: a short answer |
| 0:32 | | You: "Thanks, goodbye!" |
| 0:35 | **Hang up**: the bot ends the call; the terminal logs `call ended` and the program exits | Bot: "Goodbye!" |
| 0:40 | Title: `uv add pipecat-telegram`, github.com/de-don/pipecat-telegram | |
| 0:45 | End | |

The answers are up to the model. If the first one is too short to interrupt, ask it to "count slowly to twenty".

## After recording

- Between 30 and 60 seconds, and the interruption can be heard clearly.
- Look through it once more for phone numbers, names, keys and notifications.
- Upload it where it plays without a login, for example unlisted on YouTube, and put the link into
  [pr-description.md](pr-description.md).
