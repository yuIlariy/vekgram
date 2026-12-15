.. raw:: html

    <div class="vg-hero">
      <div class="vg-hero-badge">MTProto framework for Python &middot; PyPI <code>vekgram</code> &middot; the import stays <code>pyrogram</code></div>
      <h1>vekgram</h1>
      <p class="vg-tagline">An elegant, modern and <strong>asynchronous</strong> Telegram MTProto API framework &mdash; a drop-in replacement tuned for bots that move files.</p>
      <div class="vg-badges">
        <a class="vg-badge vg-badge-link" href="https://pypi.org/project/vekgram/">PyPI</a>
        <a class="vg-badge vg-badge-link" href="https://github.com/yuIlariy/vekgram">GitHub</a>
        <span class="vg-badge">Python 3.10+</span>
        <span class="vg-badge">LGPL-3.0</span>
        <span class="vg-badge">Bot API 10.5 &middot; TL layer 234</span>
      </div>
    </div>

.. code-block:: bash
    :class: vg-install

    pip install -U vekgram           # core — warpcrypto (Rust) is always included
    pip install -U "vekgram[fast]"   # + uvloop on Linux/macOS
    pip install -U "vekgram[swift]"  # + uvloop, crypto backend: swiftcrypto

.. code-block:: python
    :class: vg-hero-code

    from vekgram import Client, filters

    app = Client("my_account")

    @app.on_message(filters.private)
    async def hello(client, message):
        await message.reply("Hello from vekgram!")

    app.run()

.. raw:: html

    <h2 class="vg-section-title">Why vekgram</h2>
    <div class="vg-cards">
      <a class="vg-card" href="topics/migration/">
        <h3>Drop-in replacement</h3>
        <p>Install <code>vekgram</code>, keep <code>from pyrogram import ...</code> — one module under all its import names, so existing Pyrogram code runs unchanged.</p>
      </a>
      <a class="vg-card" href="features/performance/">
        <h3>Built for renamer bots</h3>
        <p>Priority download queue, parallel chunked transfers, resumable downloads, pooled CDN sessions, paced uploads — all tunable via <code>VEKGRAM_*</code> env vars.</p>
      </a>
      <a class="vg-card" href="features/index/">
        <h3>Up to date with Telegram</h3>
        <p>Every parameter of every method and type is checked against Bot API 10.5 and the TL schema at build time: gifts, stories, paid media, business, rich messages.</p>
      </a>
      <a class="vg-card" href="features/session-strings/">
        <h3>Portable sessions</h3>
        <p>Checksummed <code>VK_</code> session strings that survive copy-paste; legacy <code>WZ_</code> and Pyrogram strings still decode.</p>
      </a>
      <a class="vg-card" href="features/listeners/">
        <h3>Conversations without state machines</h3>
        <p>Wait for the next message or button press inline, inside the handler that asked for it.</p>
      </a>
      <a class="vg-card" href="features/rate-limiting/">
        <h3>Built to stay up</h3>
        <p>Opt-in client-side rate limiting, bounded memory on every transfer path, staggered flood-wait retries, and update-gap recovery.</p>
      </a>
    </div>

    <h2 class="vg-section-title">Start here</h2>
    <div class="vg-cards">
      <a class="vg-card" href="intro/install/">
        <h3>Install</h3>
        <p>Dependencies, the <code>fast</code> extra, and platform notes.</p>
        <span class="vg-card-cta">intro/install &rarr;</span>
      </a>
      <a class="vg-card" href="intro/quickstart/">
        <h3>Quickstart</h3>
        <p>First bot in five minutes: sign in, listen, reply.</p>
        <span class="vg-card-cta">intro/quickstart &rarr;</span>
      </a>
      <a class="vg-card" href="topics/migration/">
        <h3>Migrating?</h3>
        <p>Migrating from Pyrogram: what changed, what didn't.</p>
        <span class="vg-card-cta">topics/migration &rarr;</span>
      </a>
      <a class="vg-card" href="topics/speedups/">
        <h3>Speedups</h3>
        <p>uvloop, warpcrypto, and every transfer knob explained.</p>
        <span class="vg-card-cta">topics/speedups &rarr;</span>
      </a>
      <a class="vg-card" href="api/client/">
        <h3>API reference</h3>
        <p>Every method, type, handler, filter and storage engine, documented.</p>
        <span class="vg-card-cta">api/client &rarr;</span>
      </a>
      <a class="vg-card" href="topics/faq/">
        <h3>FAQ</h3>
        <p>Parallel downloads, session strings, errors — the usual questions.</p>
        <span class="vg-card-cta">topics/faq &rarr;</span>
      </a>
    </div>

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Introduction

    intro/install
    intro/quickstart
    topics/migration

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Getting Started

    start/setup
    start/auth
    start/invoking
    start/updates
    start/errors
    start/examples/index

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Features

    features/index

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: API Reference

    api/client
    api/methods/index
    api/types/index
    api/bound-methods/index
    api/handlers
    api/filters
    api/storage
    api/errors

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Concepts

    topics/mtproto-vs-botapi
    topics/message-identifiers
    topics/text-formatting
    topics/serializing

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Updates & Filters

    topics/use-filters
    topics/create-filters
    topics/more-on-updates
    topics/smart-plugins

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Configuration

    topics/client-settings
    topics/storage-engines
    topics/proxy
    topics/scheduling
    topics/test-servers
    topics/synchronous

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Advanced

    topics/advanced-usage
    topics/speedups
    topics/voice-calls
    topics/debugging

.. toctree::
    :hidden:
    :maxdepth: 2
    :caption: Help

    topics/faq

.. _vekgram: https://github.com/yuIlariy/vekgram
