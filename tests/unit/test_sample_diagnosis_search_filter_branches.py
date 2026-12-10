"""
Unit tests for uncovered branches in sample_diagnosis_search.py.

Covers filter branches in _get_samples_summary_diagnosis_search.

Filter branches tested: disease_phase (single + list mapping), tumor_grade,
tumor_classification (valid + null-mapped), tumor_tissue_morphology,
age_at_diagnosis (int + invalid), diagnosis_category, identifiers (single + multi),
depositions (single + multi), and combined filters.
"""

import pytest
from unittest.mock import AsyncMock, Mock
from neo4j import AsyncSession

from app.repositories.sample import SampleRepository
from app.lib.field_allowlist import FieldAllowlist
from app.core.config import Settings
from tests.unit.helpers import make_async_result


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_session():
    return AsyncMock(spec=AsyncSession)


@pytest.fixture
def mock_allowlist():
    al = Mock(spec=FieldAllowlist)
    al.is_field_allowed = Mock(return_value=True)
    al.is_allowed = Mock(return_value=True)
    return al


@pytest.fixture
def mock_settings():
    s = Mock(spec=Settings)
    s.pagination = Mock()
    s.pagination.max_page_size = 1000
    s.sample_count_fields = []
    return s


@pytest.fixture
def repository(mock_session, mock_allowlist, mock_settings):
    return SampleRepository(mock_session, mock_allowlist, mock_settings)


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — no diagnosis term
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryNoDiagnosisTerm:
    """Early-exit branch: missing/empty _diagnosis_search."""

    async def test_summary_search_no_diagnosis_term(self, repository, mock_session):
        """Empty filters returns {"counts": {"total": 0}} without touching the session."""
        result = await repository._get_samples_summary_diagnosis_search({})
        assert result == {"counts": {"total": 0}}
        mock_session.run.assert_not_called()

    async def test_summary_search_empty_string_diagnosis_term(self, repository, mock_session):
        """Empty-string _diagnosis_search also short-circuits."""
        result = await repository._get_samples_summary_diagnosis_search({"_diagnosis_search": ""})
        assert result == {"counts": {"total": 0}}
        mock_session.run.assert_not_called()


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — basic call
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryBasicCall:
    """Summary with only a search term hits session.run exactly once."""

    async def test_summary_search_basic(self, repository, mock_session):
        mock_session.run.return_value = make_async_result([{"total_count": 42}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia"}
        )

        mock_session.run.assert_called_once()
        assert result == {"counts": {"total": 42}}

    async def test_summary_returns_zero_on_empty_db_result(self, repository, mock_session):
        """When DB returns no rows, total should be 0."""
        mock_session.run.return_value = make_async_result([])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia"}
        )
        assert result == {"counts": {"total": 0}}


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — disease_phase filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryDiseasePhaseFilter:
    """disease_phase single-value and list-mapping branches."""

    async def test_summary_search_with_disease_phase_single(self, repository, mock_session):
        """disease_phase that reverse-maps to a single string uses = clause."""
        mock_session.run.return_value = make_async_result([{"total_count": 10}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "disease_phase": "Initial Diagnosis"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        # "Initial Diagnosis" has no reverse mapping → treated as-is with = clause
        assert "dx.disease_phase" in query
        assert result["counts"]["total"] == 10

    async def test_summary_search_with_disease_phase_list_mapping(self, repository, mock_session):
        """'Relapse' reverse-maps to ['Recurrent Disease', 'Relapse'] → IN clause."""
        mock_session.run.return_value = make_async_result([{"total_count": 5}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "disease_phase": "Relapse"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        # Should use IN clause, not = clause
        assert "IN $" in query
        # The param value should be the list produced by the reverse mapping
        param_values = list(params.values())
        list_params = [v for v in param_values if isinstance(v, list)]
        assert any(
            set(lp) == {"Recurrent Disease", "Relapse"} for lp in list_params
        ), f"Expected ['Recurrent Disease', 'Relapse'] in params, got: {params}"
        assert result["counts"]["total"] == 5

    async def test_summary_search_database_only_disease_phase_returns_zero(
        self, repository, mock_session
    ):
        """A database-only disease_phase value (e.g., 'Recurrent Disease') short-circuits to 0."""
        # "Recurrent Disease" is in forward mappings but NOT in reverse_mappings →
        # is_database_only_value returns True → early return without calling session
        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "disease_phase": "Recurrent Disease"}
        )
        assert result == {"counts": {"total": 0}}
        mock_session.run.assert_not_called()


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — tumor_grade filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryTumorGradeFilter:

    async def test_summary_search_with_tumor_grade(self, repository, mock_session):
        mock_session.run.return_value = make_async_result([{"total_count": 7}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "tumor_grade": "Grade 1"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "dx.tumor_grade" in query
        assert "Grade 1" in params.values()
        assert result["counts"]["total"] == 7


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — tumor_classification filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryTumorClassificationFilter:

    async def test_summary_search_with_tumor_classification_valid(self, repository, mock_session):
        mock_session.run.return_value = make_async_result([{"total_count": 3}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "tumor_classification": "Primary"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        assert "sa.tumor_spatial_extent IN" in query
        assert result["counts"]["total"] == 3

    async def test_summary_search_with_invalid_tumor_classification(
        self, repository, mock_session
    ):
        """DB-only tumor_classification values return early without calling session."""
        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "tumor_classification": "Local"}
        )
        assert result == {"counts": {"total": 0}}
        mock_session.run.assert_not_called()


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — tumor_tissue_morphology filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryTumorTissueMorphologyFilter:

    async def test_summary_search_with_tumor_tissue_morphology(self, repository, mock_session):
        mock_session.run.return_value = make_async_result([{"total_count": 2}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "tumor_tissue_morphology": "8000/0"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "dx.tumor_tissue_morphology" in query
        assert "8000/0" in params.values()
        assert result["counts"]["total"] == 2


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — age_at_diagnosis filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryAgeAtDiagnosisFilter:

    async def test_summary_search_with_age_at_diagnosis_int(self, repository, mock_session):
        """Numeric string is converted to int and injected into the query."""
        mock_session.run.return_value = make_async_result([{"total_count": 4}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "age_at_diagnosis": "5"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "toInteger(dx.age_at_diagnosis)" in query
        assert 5 in params.values(), f"Expected int 5 in params, got: {params}"
        assert result["counts"]["total"] == 4

    async def test_summary_search_with_age_at_diagnosis_invalid(self, repository, mock_session):
        """Non-numeric age_at_diagnosis falls through to the raw string value."""
        mock_session.run.return_value = make_async_result([{"total_count": 0}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "age_at_diagnosis": "not_a_number"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        params: dict = call_args[0][1]

        # Invalid conversion: raw string stays in params
        assert "not_a_number" in params.values()


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — diagnosis_category filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryDiagnosisCategoryFilter:

    async def test_summary_search_with_diagnosis_category(self, repository, mock_session):
        mock_session.run.return_value = make_async_result([{"total_count": 8}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "diagnosis_category": "Leukemia"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "dx.diagnosis_category" in query
        assert "CONTAINS" in query
        assert params.get("diag_category_contains_term") == "Leukemia"
        assert result["counts"]["total"] == 8

    async def test_summary_search_with_empty_diagnosis_category_skipped(
        self, repository, mock_session
    ):
        """Whitespace-only diagnosis_category is skipped (no filter appended)."""
        mock_session.run.return_value = make_async_result([{"total_count": 1}])

        await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "diagnosis_category": "   "}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        assert "dx.diagnosis_category" not in query

    async def test_summary_diagnosis_category_only_runs_query(self, repository, mock_session):
        """Category-only (no search term): /sample-diagnosis?diagnosis_category= summary."""
        mock_session.run.return_value = make_async_result([{"total_count": 3}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"diagnosis_category": "Glioma"}
        )

        mock_session.run.assert_called_once()
        query = mock_session.run.call_args[0][0]
        params = mock_session.run.call_args[0][1]
        assert "CONTAINS" in query
        assert params.get("diag_category_contains_term") == "Glioma"
        assert result["counts"]["total"] == 3


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — identifiers filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryIdentifiersFilter:

    async def test_summary_search_with_identifiers_single(self, repository, mock_session):
        """Single identifier string uses = clause in WHERE."""
        mock_session.run.return_value = make_async_result([{"total_count": 1}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "identifiers": "SAMPLE1"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "sa.sample_id" in query
        assert "SAMPLE1" in params.values()
        assert result["counts"]["total"] == 1

    async def test_summary_search_with_identifiers_multi(self, repository, mock_session):
        """|| separated identifiers are split into a list and use IN clause."""
        mock_session.run.return_value = make_async_result([{"total_count": 2}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "identifiers": "SAMPLE1||SAMPLE2"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "sa.sample_id IN $" in query
        list_params = [v for v in params.values() if isinstance(v, list)]
        assert any(
            set(lp) == {"SAMPLE1", "SAMPLE2"} for lp in list_params
        ), f"Expected ['SAMPLE1', 'SAMPLE2'] in params, got: {params}"
        assert result["counts"]["total"] == 2


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — depositions filter
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryDepositionsFilter:

    async def test_summary_search_with_depositions_single(self, repository, mock_session):
        """Single deposition uses = clause."""
        mock_session.run.return_value = make_async_result([{"total_count": 11}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "depositions": "STUDY1"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "sid" in query
        assert "STUDY1" in params.values()
        assert result["counts"]["total"] == 11

    async def test_summary_search_with_depositions_multi(self, repository, mock_session):
        """|| separated depositions are split into list and use IN clause."""
        mock_session.run.return_value = make_async_result([{"total_count": 20}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "depositions": "STUDY1||STUDY2"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "sid IN $" in query
        list_params = [v for v in params.values() if isinstance(v, list)]
        assert any(
            set(lp) == {"STUDY1", "STUDY2"} for lp in list_params
        ), f"Expected ['STUDY1', 'STUDY2'] in params, got: {params}"
        assert result["counts"]["total"] == 20

    async def test_summary_search_with_depositions_pipe_single_element(
        self, repository, mock_session
    ):
        """|| string with only one real element after split falls into the single-element branch."""
        mock_session.run.return_value = make_async_result([{"total_count": 6}])

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia", "depositions": "STUDY1||"}
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        params: dict = call_args[0][1]

        # After stripping blanks, only one element remains → single = clause
        assert "STUDY1" in params.values()


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — error path
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryErrorHandling:

    async def test_summary_returns_zero_on_db_exception(self, repository, mock_session):
        """Exception during session.run is caught and returns {"counts": {"total": 0}}."""
        mock_session.run.side_effect = Exception("DB exploded")

        result = await repository._get_samples_summary_diagnosis_search(
            {"_diagnosis_search": "leukemia"}
        )

        assert result == {"counts": {"total": 0}}


# ---------------------------------------------------------------------------
# _get_samples_summary_diagnosis_search — all filters combined
# ---------------------------------------------------------------------------

@pytest.mark.unit
class TestSummaryAllFiltersCombined:

    async def test_summary_search_all_filters_combined(self, repository, mock_session):
        """All optional filters combined: one session.run call, query contains all clauses."""
        mock_session.run.return_value = make_async_result([{"total_count": 99}])

        result = await repository._get_samples_summary_diagnosis_search(
            {
                "_diagnosis_search": "leukemia",
                "disease_phase": "Initial Diagnosis",
                "tumor_grade": "Grade 2",
                "tumor_classification": "Primary",
                "tumor_tissue_morphology": "9590/3",
                "age_at_diagnosis": "10",
                "diagnosis_category": "Leukemia",
                "identifiers": "SAMP001||SAMP002",
                "depositions": "STUDY1",
            }
        )

        mock_session.run.assert_called_once()
        call_args = mock_session.run.call_args
        query: str = call_args[0][0]
        params: dict = call_args[0][1]

        assert "dx.disease_phase" in query
        assert "dx.tumor_grade" in query
        assert "sa.tumor_spatial_extent IN" in query
        assert "dx.tumor_tissue_morphology" in query
        assert "toInteger(dx.age_at_diagnosis)" in query
        assert "dx.diagnosis_category" in query
        assert "sa.sample_id" in query
        assert "sid" in query

        assert "Grade 2" in params.values()
        assert "9590/3" in params.values()
        assert 10 in params.values()
        assert "Leukemia" in params.values()
        assert params.get("diag_category_contains_term") == "Leukemia"

        assert result["counts"]["total"] == 99
