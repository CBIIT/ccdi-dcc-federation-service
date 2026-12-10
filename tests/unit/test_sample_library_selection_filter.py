"""library_selection_method filters match every DB spelling behind the API value.

field_mappings reverse-maps "Unspecified" to ["Other", "Unspecified"]: the count bucket
holds both stored spellings, so /sample?library_selection_method=Unspecified (list, its
count, and the summary fallback) must match both. A single-spelling value keeps "=".
"""

from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from app.lib.field_allowlist import FieldAllowlist
from app.repositories.sample import SampleRepository

BOTH_SPELLINGS = ["Other", "Unspecified"]


async def _empty_rows() -> AsyncIterator[dict[str, Any]]:
    for row in []:
        yield row


def _repository() -> tuple[SampleRepository, AsyncMock]:
    session = AsyncMock()

    def run(*args: Any, **kwargs: Any) -> AsyncMock:
        result = AsyncMock()
        result.__aiter__ = Mock(side_effect=lambda: _empty_rows())
        result.single = AsyncMock(return_value=None)
        result.consume = AsyncMock()
        result.data = AsyncMock(return_value=[])
        return result

    session.run = AsyncMock(side_effect=run)
    return SampleRepository(session, Mock(spec=FieldAllowlist)), session


def _library_selection_uses(session: AsyncMock) -> list[tuple[str, Any]]:
    """(comparison, bound value) for every sf.library_selection test in every query run."""
    uses = []
    for call in session.run.call_args_list:
        query = call.args[0] if call.args else call.kwargs.get("cypher", "")
        params = call.args[1] if len(call.args) > 1 else call.kwargs.get("params", {}) or {}
        for name, value in params.items():
            for operator in ("IN", "="):
                if f"sf.library_selection {operator} ${name}" in query:
                    uses.append((operator, value))
    return uses


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "companions",
    [
        {},  # sequencing_file-first list path
        {"tissue_type": "Tumor"},  # general list path (Case 3)
    ],
)
async def test_list_filter_matches_every_spelling_of_unspecified(companions: dict[str, str]) -> None:
    repository, session = _repository()
    await repository.get_samples(
        {"library_selection_method": "Unspecified", **companions},
        offset=0,
        limit=1,
        return_total=True,
    )
    uses = _library_selection_uses(session)
    assert uses, "no sf.library_selection predicate was issued"
    assert all(use == ("IN", BOTH_SPELLINGS) for use in uses), uses


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "companions",
    [
        {},  # summary sequencing_file-only reverse query
        {"tissue_type": "Tumor"},  # summary general path
    ],
)
async def test_summary_filter_matches_every_spelling_of_unspecified(companions: dict[str, str]) -> None:
    repository, session = _repository()
    await repository.get_samples_summary({"library_selection_method": "Unspecified", **companions})
    uses = _library_selection_uses(session)
    assert uses, "no sf.library_selection predicate was issued"
    assert all(use == ("IN", BOTH_SPELLINGS) for use in uses), uses


@pytest.mark.unit
@pytest.mark.asyncio
async def test_single_spelling_value_keeps_equality() -> None:
    repository, session = _repository()
    await repository.get_samples(
        {"library_selection_method": "Poly-A Enriched Genomic Library", "tissue_type": "Tumor"},
        offset=0,
        limit=1,
        return_total=True,
    )
    await repository.get_samples_summary({"library_selection_method": "Poly-A Enriched Genomic Library"})
    uses = _library_selection_uses(session)
    assert uses, "no sf.library_selection predicate was issued"
    assert all(use == ("=", "PolyA") for use in uses), uses
