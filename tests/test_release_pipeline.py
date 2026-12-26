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


def test_docs_workflow_installs_a_crypto_backend_extra():
    """The docs build imports pyrogram, which needs a crypto backend since v4.4.0.

    `uv sync --frozen --extra docs` alone installs neither warpcrypto nor
    swiftcrypto, so `import pyrogram` raises ImportError, the Sphinx build
    fails, no Pages artifact is uploaded and the deploy job is skipped -
    vekgram.com silently stops updating. That is exactly what happened on
    every push from v4.4.0 through v4.7.1.
    """
    workflow = (ROOT / ".github" / "workflows" / "docs.yml").read_text(encoding="utf-8")

    sync_lines = [
        line for line in workflow.splitlines()
        if "uv sync" in line and "--frozen" in line
    ]

    assert sync_lines, "docs.yml must sync its dependencies with uv --frozen"

    assert any(
        "--extra fast" in line or "--extra swift" in line
        for line in sync_lines
    ), (
        "docs.yml's uv sync must include a crypto backend extra (--extra fast or "
        "--extra swift): since the backend-by-extra change, importing pyrogram "
        "without one raises ImportError, so the docs build - and with it the "
        "vekgram.com deploy - fails"
    )
