#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.

"""The publish workflow must produce PEP 740 provenance on PyPI.

PyPI only shows "Provenance" for uploads that carry a Sigstore attestation
bundle minted from a GitHub OIDC token. `pypa/gh-action-pypi-publish` with
`id-token: write` does that; a bare `uv publish` authenticates via OIDC but
uploads no attestation, which is exactly how past releases ended up as
"No provenance found". These pins keep that from regressing.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_publish_workflow_uses_the_provenance_producing_action():
    workflow = (ROOT / ".github" / "workflows" / "publish.yml").read_text(encoding="utf-8")

    assert "pypa/gh-action-pypi-publish@" in workflow, (
        "publish.yml must upload via pypa/gh-action-pypi-publish - it is the step "
        "that mints and uploads the PEP 740 provenance attestation"
    )


def test_publish_workflow_grants_id_token_and_stays_in_the_vekgram_environment():
    workflow = (ROOT / ".github" / "workflows" / "publish.yml").read_text(encoding="utf-8")

    assert "id-token: write" in workflow, (
        "the OIDC token that becomes the provenance attestation needs id-token: write"
    )
    assert "environment: vekgram" in workflow, (
        "the PyPI trusted publisher is registered with environment `vekgram`; "
        "the job must run in it for the OIDC claims to match"
    )


def test_publish_workflow_stores_no_pypi_api_token():
    workflow = (ROOT / ".github" / "workflows" / "publish.yml").read_text(encoding="utf-8")

    for forbidden in ("uv publish", "PYPI_API_TOKEN", "UV_PUBLISH_TOKEN", "password:"):
        assert forbidden not in workflow, (
            f"publish.yml must not use {forbidden!r}: token-based uploads can never "
            "carry provenance, and storing a token is worse than OIDC"
        )


def test_crypto_backend_is_a_core_dependency_so_every_sync_can_import_pyrogram():
    """The docs build imports pyrogram, which needs the Rust crypto backend.

    warpcrypto is a core dependency of vekgram (since the swiftcrypto removal),
    so any `uv sync --frozen` - including the docs build's `--extra docs` one -
    installs it and `import pyrogram` works. Before that, the backend came from
    an extra, and a sync without it made the Sphinx build fail, so no Pages
    artifact was uploaded and vekgram.com silently stopped updating (what
    happened on every push from v4.4.0 through v4.7.1).
    """
    import re

    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    deps = re.search(r'^dependencies = \[(.*?)^\]', pyproject, re.M | re.S).group(1)
    assert '"warpcrypto' in deps, (
        "warpcrypto must be a core dependency: the docs build (and every plain "
        "install) must be able to import pyrogram without picking an extra"
    )
    assert "swiftcrypto" not in pyproject, "swiftcrypto must be gone from pyproject.toml"

    docs_workflow = (ROOT / ".github" / "workflows" / "docs.yml").read_text(encoding="utf-8")
    sync_lines = [
        line for line in docs_workflow.splitlines()
        if "uv sync" in line and "--frozen" in line
    ]
    assert sync_lines, "docs.yml must sync its dependencies with uv --frozen"
    assert not any("--extra swift" in line for line in sync_lines), (
        "the swift extra no longer exists; no workflow may install it"
    )
