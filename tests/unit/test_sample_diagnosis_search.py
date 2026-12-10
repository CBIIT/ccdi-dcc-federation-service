"""
Unit tests for the diagnosis-search summary and /sample-diagnosis routing.

List requests go through get_samples(). These tests cover the summary count
helper and the routing that does not call a separate list helper.
"""

import pytest
from unittest.mock import AsyncMock, Mock
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

from app.repositories.sample import SampleRepository
from app.lib.field_allowlist import FieldAllowlist
from app.core.config import Settings


@pytest.mark.unit
class TestDiagnosisSearch:
    """Test diagnosis search functionality."""
    
    @pytest.fixture
    def mock_session(self):
        """Create a mock database session."""
        return AsyncMock()
    
    @pytest.fixture
    def mock_allowlist(self):
        """Create a mock field allowlist."""
        allowlist = Mock(spec=FieldAllowlist)
        allowlist.is_field_allowed = Mock(return_value=True)
        return allowlist
    
    @pytest.fixture
    def mock_settings(self):
        """Create mock settings."""
        settings = Mock(spec=Settings)
        settings.pagination = Mock()
        settings.pagination.max_page_size = 1000
        settings.sample_count_fields = []
        return settings
    
    @pytest.fixture
    def repository(self, mock_session, mock_allowlist, mock_settings):
        """Create repository instance."""
        return SampleRepository(mock_session, mock_allowlist, mock_settings)
    
    async def test_diagnosis_search_without_search_parameter(self, repository, mock_session):
        """Test that when _diagnosis_search is not provided, regular query logic is used."""
        async def async_gen():
            yield {
                "sa": {"sample_id": "SAMP001"},
                "p": {"participant_id": "PART001"},
                "st": {"study_id": "phs001"},
                "sf": {},
                "pf": {},
                "diagnoses": {}
            }
        
        mock_result = AsyncMock()
        mock_result.__aiter__ = Mock(return_value=async_gen())
        mock_result.consume = AsyncMock()
        mock_session.run = AsyncMock(return_value=mock_result)
        
        # Call get_samples without _diagnosis_search - should use regular query logic
        filters = {"disease_phase": "Primary"}
        await repository.get_samples(filters=filters, offset=0, limit=20)
        
        assert mock_session.run.called
        
        # Get the query
        call_args = mock_session.run.call_args
        query = call_args[0][0] if call_args[0] else call_args.kwargs.get('cypher', '')
        
        # Should NOT use diagnosis search query (no MATCH (d:diagnosis) at start)
        # Should use regular query pattern
        assert 'MATCH (d:diagnosis)' not in query or query.index('MATCH (d:diagnosis)') > query.index('MATCH (sa:sample)')
    
    async def test_diagnosis_search_summary_query(self, repository, mock_session):
        """Test diagnosis search summary query structure."""
        mock_result = AsyncMock()
        mock_record = Mock()
        mock_record.__getitem__ = Mock(return_value=100)
        mock_result.single = AsyncMock(return_value=mock_record)
        mock_result.consume = AsyncMock()
        mock_session.run = AsyncMock(return_value=mock_result)
        
        filters = {"_diagnosis_search": "Neuroblastoma"}
        result = await repository._get_samples_summary_diagnosis_search(filters)
        
        assert mock_session.run.called
        
        # Get the query
        call_args = mock_session.run.call_args
        query = call_args[0][0] if call_args[0] else call_args.kwargs.get('cypher', '')
        
        # Verify NO CALL {} subquery
        assert 'CALL {' not in query and 'CALL{' not in query.replace(' ', '')
        
        # Verify it counts distinct (sample_id, study_id) pairs
        assert 'WITH DISTINCT sa.sample_id AS sample_id, st.study_id AS study_id' in query
        assert 'RETURN count(*) AS total_count' in query
    
    async def test_diagnosis_search_summary_empty_search_term(self, repository, mock_session):
        """Test diagnosis search summary with empty search term."""
        filters = {"_diagnosis_search": ""}
        result = await repository._get_samples_summary_diagnosis_search(filters)
        assert result == {"counts": {"total": 0}}
        assert not mock_session.run.called
    
    async def test_diagnosis_search_summary_with_identifiers(self, repository, mock_session):
        """Test diagnosis search summary with identifiers filter."""
        mock_result = AsyncMock()
        mock_record = Mock()
        mock_record.__getitem__ = Mock(return_value=50)
        mock_result.single = AsyncMock(return_value=mock_record)
        mock_result.consume = AsyncMock()
        mock_session.run = AsyncMock(return_value=mock_result)
        
        filters = {"_diagnosis_search": "Neuroblastoma", "identifiers": "SAMP001"}
        result = await repository._get_samples_summary_diagnosis_search(filters)
        
        assert mock_session.run.called
        assert "total" in result.get("counts", {})
    
    async def test_diagnosis_search_summary_with_depositions(self, repository, mock_session):
        """Test diagnosis search summary with depositions filter."""
        mock_result = AsyncMock()
        mock_record = Mock()
        mock_record.__getitem__ = Mock(return_value=25)
        mock_result.single = AsyncMock(return_value=mock_record)
        mock_result.consume = AsyncMock()
        mock_session.run = AsyncMock(return_value=mock_result)
        
        filters = {"_diagnosis_search": "Neuroblastoma", "depositions": "phs001"}
        result = await repository._get_samples_summary_diagnosis_search(filters)
        
        assert mock_session.run.called
        assert "total" in result.get("counts", {})

    @pytest.mark.asyncio
    async def test_summary_diagnosis_search_uses_coalesce_predicate(self, repository, mock_session):
        """Verify _get_samples_summary_diagnosis_search delegates to the shared null-safe predicate."""
        async def async_gen():
            yield {"total_count": 5}

        mock_result = AsyncMock()
        mock_result.__aiter__ = Mock(return_value=async_gen())
        mock_result.consume = AsyncMock()
        mock_session.run = AsyncMock(return_value=mock_result)

        await repository._get_samples_summary_diagnosis_search({"_diagnosis_search": "leukemia"})

        query, params = mock_session.run.call_args[0]
        assert "coalesce(dx.diagnosis" in query
        assert params["diagnosis_search_term_lower"] == "leukemia"
        assert params["diagnosis_search_term_see_comment"] == "see diagnosis_comment"
        # regression guard: if the inline predicate ever returns, it would re-add this key
        assert "diagnosis_search_term" not in params


@pytest.mark.unit
class TestGetSamplesForDiagnosisEndpointRouting:
    """Verify get_samples_for_diagnosis_endpoint delegates through get_samples."""

    @pytest.fixture
    def repository(self):
        mock_session = AsyncMock()
        allowlist = Mock(spec=FieldAllowlist)
        allowlist.is_field_allowed = Mock(return_value=True)
        settings = Mock(spec=Settings)
        settings.pagination = Mock()
        settings.pagination.max_page_size = 1000
        settings.sample_count_fields = []
        return SampleRepository(mock_session, allowlist, settings)

    async def test_diagnosis_category_delegates_to_get_samples(self, repository):
        """diagnosis_category-only requests now use the shared get_samples path."""
        repository.get_samples = AsyncMock(return_value=([], 0))
        filters = {
            "diagnosis_category": "Gliomas",
            "_sample_diagnosis_category_substring": True,
        }

        await repository.get_samples_for_diagnosis_endpoint(
            filters=filters,
            offset=5,
            limit=10,
            base_url="http://test",
        )

        repository.get_samples.assert_awaited_once_with(
            filters=filters,
            offset=5,
            limit=10,
            base_url="http://test",
            return_total=True,
        )

    async def test_diagnosis_search_delegates_to_get_samples(self, repository):
        """_diagnosis_search-only requests now use the shared get_samples path."""
        repository.get_samples = AsyncMock(return_value=([], 0))
        filters = {"_diagnosis_search": "Glioma"}

        await repository.get_samples_for_diagnosis_endpoint(
            filters=filters,
        )

        repository.get_samples.assert_awaited_once_with(
            filters=filters,
            offset=0,
            limit=20,
            base_url=None,
            return_total=True,
        )

    async def test_mixed_filters_also_delegate_to_get_samples(self, repository):
        """Mixed /sample-diagnosis filters still delegate through get_samples."""
        repository.get_samples = AsyncMock(return_value=([], 0))
        filters = {
            "tissue_type": "Tumor",
            "diagnosis_category": "Gliomas",
            "_sample_diagnosis_category_substring": True,
        }

        await repository.get_samples_for_diagnosis_endpoint(
            filters=filters,
        )

        repository.get_samples.assert_awaited_once_with(
            filters=filters,
            offset=0,
            limit=20,
            base_url=None,
            return_total=True,
        )
