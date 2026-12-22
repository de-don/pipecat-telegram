# Docs submission

Prepared, not submitted: what [Pipecat's community integration guide][guide] asks for, against
[pipecat-ai/docs](https://github.com/pipecat-ai/docs) as of 2026-12-22.

| File | Use |
| --- | --- |
| [telegram.mdx](telegram.mdx) | The service page: `api-reference/server/services/transport/telegram.mdx` |
| [docs.patch](docs.patch) | The row in `supported-services.mdx` and the entry in `docs.json` |
| [pr-description.md](pr-description.md) | The text of the pull request; add the video link |
| [demo-video.md](demo-video.md) | The script of the demo video |

## Steps

1. Push `main`, wait for CI, and publish the GitHub release `v0.1.3`. That puts the package on PyPI. Check that the
   README there shows the diagram.
2. Record the [demo video](demo-video.md) and upload it.
3. Join <https://discord.gg/pipecat>.
4. Fork and clone the docs repository, then, in the clone:

   ```sh
   git checkout -b telegram-transport
   git apply ../pipecat-telegram/docs-submission/docs.patch
   cp ../pipecat-telegram/docs-submission/telegram.mdx api-reference/server/services/transport/
   npm install && npx mint broken-links && npx mint dev        # check the page
   ```

5. Open the pull request with [this description](pr-description.md).
6. Post the link in `#community-integrations` on Discord.

If Pipecat has had a release since 1.19.0, test with it first, and update the version in the package README,
`telegram.mdx` and `pr-description.md`.

## The changes in docs.patch

`api-reference/server/services/supported-services.mdx`, section Transports, between Tavus and Vonage Video Connector:

```diff
+| [Telegram](/api-reference/server/services/transport/telegram)                   | `uv add pipecat-telegram`                     | Community  |
```

`docs.json`, navigation group Services > Transport, between `tavus` and `vonage`:

```diff
+                      "api-reference/server/services/transport/telegram",
```

## Redirect: left out on purpose

The guide asks for a redirect entry. The docs repository's own [CONTRIBUTING.md][contributing] says the
opposite: "A new page doesn't need a redirect", and not to copy the `/server/...` entries for a new service page. The
SIP, MoQ and Vonage transport pages have none. If a reviewer asks for one, add this after the `tavus` redirect:

```json
{
  "source": "/server/services/transport/telegram",
  "destination": "/api-reference/server/services/transport/telegram"
},
```

[guide]: https://github.com/pipecat-ai/pipecat/blob/main/COMMUNITY_INTEGRATIONS.md
[contributing]: https://github.com/pipecat-ai/docs/blob/main/CONTRIBUTING.md
