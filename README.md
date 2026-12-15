<div align="center">

<img src="https://raw.githubusercontent.com/yuIlariy/vekgram/vek/assets/png/vekgram-icon-256.png" alt="vekgram" width="160">

# vekgram

[![PyPI](https://img.shields.io/pypi/v/vekgram)](https://pypi.org/project/vekgram/)
[![Python](https://img.shields.io/pypi/pyversions/vekgram)](https://pypi.org/project/vekgram/)
[![Downloads](https://img.shields.io/pypi/dm/vekgram)](https://pypi.org/project/vekgram/)
[![License](https://img.shields.io/github/license/yuIlariy/vekgram)](https://github.com/yuIlariy/vekgram/blob/vek/COPYING.lesser)
[![Documentation](https://img.shields.io/badge/docs-vekgram.com-blue)](https://vekgram.com/)

**Elegant, modern and asynchronous Telegram MTProto API framework in Python for users and bots**

Full documentation: [vekgram.com](https://vekgram.com/)

</div>

vekgram is a **drop-in replacement** for Pyrogram, with access to the latest Telegram features including **Gifts, Stories, Topics, Business Accounts**, and more. Import `vekgram`; `from pyrogram import ...` still resolves to the same module rather than a second copy of it, so an existing Pyrogram codebase runs unchanged. Migrating an existing project? Read the [migration guide](https://vekgram.com/topics/migration/).

```python
from vekgram import Client, filters

app = Client("my_account")


@app.on_message(filters.private)
async def hello(client, message):
    await message.reply("Hello from vekgram!")


app.run()
```

`from pyrogram import Client, filters` and `from wzgram import Client, filters` work too — all three names are one module: `wzgram.types.Message is vekgram.types.Message is pyrogram.types.Message`.

### Key Features

- **Drop-in Replacement** — New code says `from vekgram import ...`; existing `from pyrogram import ...` or `from wzgram import ...` codebases migrate with zero changes, since all three names are one module.
- **Up-to-Date** — Bot API 10.5 (November 22, 2026) and the latest TL layer: Gifts, Stories, Topics, Business Accounts, Giveaways, bot settings, widgets, rich messages.
- **Async Natively** — Fully `async`/`await` throughout. Also usable synchronously via `app.run()` for convenience.
- **Type-hinted** — Every type and method is annotated for excellent editor support.
- **Fast** — Boosted by a high-performance cryptography library written in Rust. `vekgram[fast]` uses [WarpCrypto](https://github.com/rjriajul/WarpCrypto) (`warpcrypto`, a core dependency, so it is always installed); `vekgram[swift]` uses [SwiftCrypto](https://github.com/yuIlariy/swiftcrypto) instead.
- **Powerful** — Full access to Telegram's API for any official client action and more.
- **Tuned for bots that move files** — priority download queue (small files jump ahead), split upload/download concurrency budgets, staggered flood-wait retries, slower keepalives on media sessions, and a default rate limiter for bots. All tunable via `VEKGRAM_*` environment variables (see [performance docs](https://vekgram.com/features/performance/)).

### Example with Inline Keyboard

```python
from vekgram import Client, filters
from vekgram.types import InlineKeyboardMarkup, InlineKeyboardButton

app = Client("my_bot")


@app.on_message(filters.command("start"))
async def start(client, message):
    await message.reply(
        "Choose an option:",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton("Website", url="https://example.com"),
                InlineKeyboardButton("Help", callback_data="help"),
            ],
            [InlineKeyboardButton("About", callback_data="about")],
        ])
    )


app.run()
```

### Installing

```bash
pip install vekgram
```

Or in `requirements.txt`:

```text
vekgram[fast]
```

Requires Python 3.10+. `vekgram[fast]` additionally pulls in [uvloop](https://github.com/MagicStack/uvloop) on Linux and macOS (CPython); call `uvloop.install()` yourself to use it (see the [Speedups guide](https://vekgram.com/topics/speedups/)). Because `warpcrypto` is a core dependency, `vekgram[fast]` automatically installs **both uvloop and warpcrypto** out of the box:

```bash
pip install "vekgram[fast]"
```

To run on the SwiftCrypto backend instead, install the `swift` extra — just like `vekgram[fast]` bundles uvloop + warpcrypto, `vekgram[swift]` bundles **uvloop + swiftcrypto**, and vekgram then uses `swiftcrypto` (with `vekgram[fast]` or a plain install it uses `warpcrypto`):

```bash
pip install "vekgram[swift]"
```

Note: vekgram ships the `pyrogram` module. If another installed distribution also provides `pyrogram`, the two shadow each other — uninstall the other distribution first (`pip uninstall <that-distribution>`).

### Development

```bash
# Clone the repo
git clone https://github.com/yuIlariy/vekgram.git
cd vekgram

# Install uv (if not already)
pip install uv

# Create virtual environment with dev dependencies
uv sync --frozen --extra dev

# Generate TL API types
uv run poe api

# Run tests
uv run poe test
```

### Publishing to PyPI

Releases are fully automatic and published with **PyPI Trusted Publishing (OIDC)** — no API token is stored anywhere, and every release file carries a **PEP 740 provenance attestation** (PyPI shows a verified Provenance badge instead of "No provenance found"). Push a version tag (`git tag v3.1.8 && git push origin v3.1.8`) and `.github/workflows/publish.yml` builds the package and uploads via `pypa/gh-action-pypi-publish` — the `id-token: write` permission in the `vekgram` environment lets it exchange the GitHub OIDC token and mint the Sigstore attestation automatically — then creates the GitHub release with the `dist/` assets. The trusted publisher on PyPI is registered for this repository (`yuIlariy/vekgram`), workflow `publish.yml`, environment `vekgram`, any ref. `pip install vekgram` always comes from **PyPI**, not from GitHub releases. One-click release: **Actions → Release → Run workflow** (`.github/workflows/release.yml` bumps `__version__` in `pyrogram/__init__.py`, commits, tags and pushes — which triggers the publish).

### Credits

- [Pyrogram](https://github.com/pyrogram/pyrogram) by **Dan** — the original MTProto framework.
- [wzgram](https://github.com/rjriajul/wzgram) by **rjriajul** — the base of this fork, including [WarpCrypto](https://github.com/rjriajul/WarpCrypto), the Rust crypto backend used by `vekgram[fast]`.
- [SwiftCrypto](https://github.com/yuIlariy/swiftcrypto) by **yuIlariy** — the Rust crypto backend used by `vekgram[swift]`, derived from WarpCrypto (which is originally based on [TgCrypto](https://github.com/delivrance/tgcrypto) by Dan).
- [Kurigram](https://github.com/kurigram-org/kurigram) by **KurimuzonAkuma** and the kurigram-org team — inspiration for several robustness fixes ported into vekgram, notably the `BadMsgNotification` resend classification (resend only wrong `msg_id`/`msg_seqno` codes 16/17/32/33, raise the rest) from kurigram PR #577.
- [TDLib](https://github.com/tdlib/td) by the **tdlib team** — Telegram's official C++ library; its `SessionConnection` `bad_msg_notification` error-code handling (td/mtproto/SessionConnection.cpp) is the reference for the same classification, and its network/retry design informs vekgram's reconnect and flood-wait gates.
- **vekgram** by [yuIlariy](https://t.me/xspes) ([GitHub](https://github.com/yuIlariy)).

### Resources

- [Source code](https://github.com/yuIlariy/vekgram)
- [Issue tracker](https://github.com/yuIlariy/vekgram/issues)
- [Contributing guide](https://github.com/yuIlariy/vekgram/blob/vek/CONTRIBUTING.md)
- [Telegram channel](https://t.me/vekgram) — news, releases, announcements
- [Telegram group](https://t.me/vekgramchat) — questions and discussion
- [Maintainer on Telegram](https://t.me/xspes)
