Install Guide
=============

Import ``vekgram``:

.. code-block:: python

    from vekgram import Client, filters

``pyrogram`` still imports, and resolves to the same module rather than a second copy of it,
so ``vekgram.types.Message is pyrogram.types.Message`` and an existing Pyrogram codebase runs
unchanged. Use it only for that — new code should say ``vekgram``.

.. note::

    The *package* is still ``pyrogram``, and that is deliberate: it is what makes vekgram a
    drop-in replacement. Tracebacks, ``repr()`` and the ``.. module::`` targets in this
    documentation all name ``pyrogram``, because that is where the classes live.

vekgram requires **Python 3.10 or newer**. Nothing else has to be installed by hand: the SQLite
driver comes with it as a wheel, and the Rust crypto backend comes with the extra you pick —
``vekgram[fast]`` (warpcrypto) or ``vekgram[swift]`` (swiftcrypto). A plain ``pip install vekgram``
installs no crypto backend and vekgram will say so at import time.


-----

Install
-------

.. code-block:: bash

    $ pip install "vekgram[fast]"     # or "vekgram[swift]" for the swiftcrypto backend

That is the whole thing. Verify it:

.. code-block:: bash

    $ python3 -c "import vekgram; print(vekgram.__version__)"

If a version number prints, you are done.

.. note::

    Both extras install uvloop on Linux and macOS (CPython) plus exactly one Rust crypto
    backend: ``vekgram[fast]`` installs **uvloop + warpcrypto**, ``vekgram[swift]`` installs
    **uvloop + swiftcrypto** and nothing else. See :doc:`/topics/speedups` for how to enable
    uvloop.

.. note::

    vekgram provides the ``pyrogram`` module, so it must not share an environment
    with another distribution that also provides it — the two would shadow each
    other. If such a distribution is already installed, uninstall it first
    (``pip uninstall <that-distribution>``).

Use a virtual environment
-------------------------

Installing into the system Python works until two projects want different versions. A virtual
environment per project avoids that entirely:

.. code-block:: bash

    $ python3 -m venv venv
    $ source venv/bin/activate        # Windows: venv\Scripts\activate
    $ pip install "vekgram[fast]"

Everything installed while it is active stays inside ``venv/``. Deleting that directory
uninstalls it.

Upgrading
---------

.. code-block:: bash

    $ pip install -U vekgram

Telegram's API moves — new layers, new methods, new fields on existing types. Upgrading is
how you get them, and how you get fixes to the transfer and reconnection paths.

Development version
-------------------

The ``vek`` branch is the default branch where work lands before a release:

.. code-block:: bash

    $ pip install -U git+https://github.com/yuIlariy/vekgram.git@vek

It is generally usable and occasionally not. Pin a release for anything you cannot babysit.

Building from source
--------------------

Working *on* vekgram needs one extra step, because ``pyrogram/raw/`` is generated from the TL
schema and is not committed:

.. code-block:: bash

    $ git clone https://github.com/yuIlariy/vekgram.git
    $ cd vekgram
    $ pip install uv
    $ uv sync --frozen --extra dev
    $ uv run poe api            # generates pyrogram/raw/** and the error classes
    $ uv run poe test

``poe api`` is required before anything imports ``pyrogram`` from a fresh checkout. A wheel
built with ``uv run poe build`` runs the generators itself, so an installed vekgram never
needs this.

Troubleshooting
---------------

**"No module named 'pyrogram'" right after installing**
    The install went into a different Python than the one you are running. Check with
    ``python3 -m pip install vekgram`` — that form always matches the interpreter.

**"No module named 'pyrogram.raw'" from a git checkout**
    ``poe api`` has not been run. See above.

**pip starts compiling Rust**
    vekgram itself is pure Python, but its ``warpcrypto`` dependency is a Rust extension. pip
    falls back to building it from source when no wheel matches your Python version, platform
    or libc — which then needs a Rust toolchain. Upgrading pip first is usually enough, since
    an old pip rejects wheel tags it does not understand.

**A conflicting install shadowing vekgram**
    See the note above.
