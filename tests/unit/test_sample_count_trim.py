"""/sample/by/{field}/count must trim DB values before mapping, as the /sample list does.

map_field_value strips a value before mapping it and before the null_mappings check. The
count queries map and filter with exact-match Cypher, so they must see the same trimmed
value; otherwise a padded 'Archer Fusion ' is counted under its raw spelling while the list
shows 'Other', and a padded 'cDNA ' becomes a bucket instead of counting as missing.
"""

from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from neo4j import AsyncSession

from app.core.config import Settings
from app.lib.field_allowlist import FieldAllowlist
from app.repositories.sample import SampleRepository
from app.repositories.sample_count import trimmed_value_collect

TRIMMED_FIELDS = [
    ("library_strategy", "sf.library_strategy"),
    ("library_selection_method", "sf.library_selection"),
    ("library_source_material", "sf.library_source_material"),
    ("specimen_molecular_analyte_type", "sf.library_source_molecule"),
    ("preservation_method", "pf.fixation_embedding_method"),
]


async def _async_gen_from_list(items: list[Any]) -> AsyncIterator[Any]:
    for item in items:
        yield item


@pytest.mark.unit
class TestSampleCountTrimsValues:
    @pytest.fixture
    def mock_session(self) -> AsyncMock:
        return AsyncMock(spec=AsyncSession)

    @pytest.fixture
    def repository(self, mock_session: AsyncMock) -> SampleRepository:
        return SampleRepository(mock_session, Mock(spec=FieldAllowlist), Mock(spec=Settings))

    async def _queries_for(
        self, repository: SampleRepository, mock_session: AsyncMock, field: str
    ) -> list[str]:
        """Run a count and return the Cypher of every query it issued."""
        mock_session.run = AsyncMock(side_effect=lambda *a, **kw: AsyncMock(
            __aiter__=Mock(return_value=_async_gen_from_list([]))
        ))
        await repository.count_samples_by_field(field)
        return [call.args[0] for call in mock_session.run.call_args_list]

    def test_trimmed_value_collect_trims_and_drops_nulls(self) -> None:
        assert trimmed_value_collect("sf.library_strategy") == (
            "[raw IN collect(DISTINCT sf.library_strategy) WHERE raw IS NOT NULL"
            " | trim(toString(raw))]"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("field,node_field", TRIMMED_FIELDS)
    async def test_every_count_query_collects_trimmed_values(
        self,
        repository: SampleRepository,
        mock_session: AsyncMock,
        field: str,
        node_field: str,
    ) -> None:
        queries = await self._queries_for(repository, mock_session, field)
        collecting = [q for q in queries if f"collect(DISTINCT {node_field})" in q]
        # The combined query, plus the total/missing fallback it runs on empty results.
        assert len(collecting) >= 2, queries
        for query in collecting:
            assert trimmed_value_collect(node_field) in query, query
            # No untrimmed collect of the raw property is left behind.
            assert query.count(f"collect(DISTINCT {node_field})") == query.count(
                trimmed_value_collect(node_field)
            ), query
