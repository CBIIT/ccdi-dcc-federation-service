"""Sample metadata.unharmonized.dcc_* filters match the raw property."""

from unittest.mock import AsyncMock, Mock

import pytest

from app.lib.field_allowlist import FieldAllowlist
from app.repositories.sample import SampleRepository
from app.repositories.sample_helpers import SD_CAT_MARKER, SampleHelpers
from app.repositories.sample_unharmonized_filters import (
    canonical_dcc_filter_name,
    dcc_match_condition,
)


def _repository():
    session = AsyncMock()
    result = AsyncMock()
    result.__aiter__ = Mock(return_value=async_iter_empty())
    result.consume = AsyncMock()
    session.run = AsyncMock(return_value=result)
    allowlist = Mock(spec=FieldAllowlist)
    return SampleRepository(session, allowlist), session


async def async_iter_empty():
    if False:
        yield None


def _query(session):
    call = session.run.call_args
    return call.args[0] if call.args else call.kwargs.get("cypher", "")


def _params(session):
    call = session.run.call_args
    return call.args[1] if len(call.args) > 1 else call.kwargs.get("params", {})


@pytest.mark.unit
def test_numbered_diagnosis_category_key_is_the_same_filter():
    assert canonical_dcc_filter_name(
        "metadata.unharmonized.dcc_diagnosis_category_2"
    ) == ("dcc_diagnosis_category")
    assert (
        canonical_dcc_filter_name("metadata.unharmonized.dcc_diagnosis_category_2 OR 1")
        is None
    )


@pytest.mark.unit
def test_categorize_routes_the_six_fields_and_leaves_other_keys_alone():
    categorized = SampleHelpers._categorize_filters(
        {
            "metadata.unharmonized.dcc_library_strategy": "Archer Fusion",
            "metadata.unharmonized.dcc_fixation_embedding_method": "Cytospin Slide",
            "metadata.unharmonized.dcc_disease_phase": "Prior Primary",
            "metadata.unharmonized.dcc_diagnosis_category_1": "Adenomas",
            "metadata.unharmonized.batch_id": "x",
        }
    )
    assert categorized["sequencing_file"]["dcc_library_strategy"] == "Archer Fusion"
    assert categorized["pathology_file"]["dcc_fixation_embedding_method"] == "Cytospin Slide"
    assert categorized["diagnosis"]["dcc_disease_phase"] == "Prior Primary"
    assert categorized["diagnosis"]["dcc_diagnosis_category"] == "Adenomas"
    assert categorized["sample"] == {}


@pytest.mark.unit
def test_diagnosis_category_filter_splits_semicolon_delimited_values():
    params = {}
    condition = dcc_match_condition(
        "dcc_diagnosis_category", "d", "Gliomas", "param_1", params
    )
    assert "split(toString(token), ';')" in condition
    assert "toLower(trim(part)) IN $param_1" in condition
    assert "valueType(d.diagnosis_category) = 'LIST'" in condition
    assert params["param_1"] == ["gliomas"]


@pytest.mark.unit
def test_match_is_case_insensitive_raw_property_and_blank_matches_nothing():
    params = {}
    condition = dcc_match_condition(
        "dcc_library_strategy", "sf", "Archer Fusion||Other", "param_1", params
    )
    assert "toLower(trim(toString(sf.library_strategy))) IN $param_1" == condition
    assert params["param_1"] == ["archer fusion", "other"]
    assert (
        dcc_match_condition("dcc_disease_phase", "d", " || ", "param_2", {}) == "false"
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_library_strategy_filter_uses_the_raw_value():
    repository, session = _repository()
    await repository.get_samples(
        {"metadata.unharmonized.dcc_library_strategy": "Archer Fusion"},
        return_total=False,
    )
    query = _query(session)
    params = _params(session)
    assert "toLower(trim(toString(sf.library_strategy))) IN $param_1" in query
    assert params["param_1"] == ["archer fusion"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_disease_phase_filter_uses_the_raw_diagnosis_property():
    repository, session = _repository()
    await repository.get_samples(
        {"metadata.unharmonized.dcc_disease_phase": "Prior Primary"},
        return_total=False,
    )
    query = _query(session)
    assert "toLower(trim(toString(d.disease_phase))) IN $param_1" in query
    assert _params(session)["param_1"] == ["prior primary"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_fallback_applies_the_same_raw_match():
    repository, session = _repository()
    await repository.get_samples_summary(
        {"metadata.unharmonized.dcc_library_strategy": "Archer Fusion"}
    )
    query = _query(session)
    assert "toLower(trim(toString(sf.library_strategy))) IN $param_1" in query
    assert "has_matching_sf" in query
    assert _params(session)["param_1"] == ["archer fusion"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_blank_dcc_value_returns_zero_without_querying():
    """A blank dcc_ value matches nothing on the list side, so the summary is 0 too."""
    repository, session = _repository()
    result = await repository.get_samples_summary(
        {"metadata.unharmonized.dcc_disease_phase": " || "}
    )
    assert result == {"counts": {"total": 0}}
    session.run.assert_not_called()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_search_puts_dcc_phase_on_the_search_diagnosis_node():
    """With _diagnosis_search, dcc_disease_phase is ANDed with the search on the same diagnosis."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "_diagnosis_search": "glioma",
            "metadata.unharmonized.dcc_disease_phase": "Relapse",
        }
    )
    query = _query(session)
    assert ["relapse"] in _params(session).values()
    match_lines = [line for line in query.splitlines() if "AS has_matching_diagnosis" in line]
    assert match_lines, query
    assert "toLower(trim(toString(d.disease_phase))) IN" in match_lines[0]
    assert "diagnosis_search_term_lower" in match_lines[0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_phase_and_category_share_one_diagnosis_check():
    """dcc_disease_phase and dcc_diagnosis_category must be satisfied by the same diagnosis node."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "metadata.unharmonized.dcc_disease_phase": "Relapse",
            "metadata.unharmonized.dcc_diagnosis_category_1": "Gliomas",
        }
    )
    query = _query(session)
    checks = [
        line
        for line in query.splitlines()
        if "size([d IN all_diagnoses WHERE d IS NOT NULL AND (" in line
        and "d.disease_phase" in line
    ]
    assert len(checks) == 1, query
    assert "d.diagnosis_category" in checks[0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_harmonized_phase_and_dcc_category_share_one_diagnosis_check():
    """A harmonized diagnosis filter and a dcc diagnosis filter match the same diagnosis node,
    as the /sample list does, so the summary total cannot exceed the list total."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "disease_phase": "Relapse",
            "metadata.unharmonized.dcc_diagnosis_category": "Neuroblastoma",
        }
    )
    query = _query(session)
    # Count occurrences, not lines: separate checks can sit on one WHERE line.
    assert query.count("size([d IN all_diagnoses WHERE") == 1, query
    checks = _lines_with(query, "size([d IN all_diagnoses WHERE")
    assert "d.disease_phase" in checks[0]
    assert "d.diagnosis_category" in checks[0]
    assert f"${_param_holding(_params(session), 'Neuroblastoma')}" in checks[0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_general_path_diagnosis_predicate_is_balanced():
    """diagnosis on the general summary path unwraps to balanced Cypher.

    The predicate ends in "))", so stripping every trailing ")" (rstrip) left the
    all_diagnoses check two parentheses short and Memgraph rejected the query.
    """
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            # preservation_method keeps this off the diagnosis-heavy fast path.
            "preservation_method": "FFPE",
            "diagnosis": "Ewing sarcoma",
        }
    )
    query = _query(session)
    checks = _lines_with(query, "size([d IN all_diagnoses WHERE")
    assert len(checks) == 1, query
    check = checks[0]
    assert "d.diagnosis = $" in check
    assert "'see diagnosis_comment'" in check
    assert "trim(toString(d.diagnosis_comment)) = $" in check
    assert check.count("(") == check.count(")"), check
    assert query.count("(") == query.count(")")


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "companions",
    [
        {},
        {"disease_phase": "Relapse"},
        {"tumor_grade": "G3"},
        {"tissue_type": "Tumor"},
    ],
)
async def test_summary_diagnosis_filter_is_applied(companions):
    """diagnosis must reach a summary query that filters on it.

    The diagnosis-heavy fast path builds no diagnosis predicate, so routing diagnosis
    there returned 0 (alone) or dropped the filter (with phase/grade/tissue).
    """
    repository, session = _repository()
    await repository.get_samples_summary({"diagnosis": "Ewing sarcoma", **companions})
    query = _query(session)
    param = _param_holding(_params(session), "Ewing sarcoma")
    assert f"${param}" in query, query
    assert "'see diagnosis_comment'" in query, query


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_harmonized_diagnosis_filters_share_one_diagnosis_check():
    """Two harmonized diagnosis filters on the general summary path match one diagnosis node."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            # sex keeps this off the diagnosis-heavy fast path.
            "sex": "F",
            "disease_phase": "Relapse",
            "tumor_grade": "G3",
        }
    )
    query = _query(session)
    # Count occurrences, not lines: separate checks can sit on one WHERE line.
    assert query.count("size([d IN all_diagnoses WHERE") == 1, query
    checks = _lines_with(query, "size([d IN all_diagnoses WHERE")
    assert "d.disease_phase" in checks[0]
    assert "d.tumor_grade" in checks[0]


@pytest.mark.unit
def test_repeated_dcc_key_is_rejected_but_different_keys_are_allowed():
    """A repeated dcc_ key would keep only the last value, so it is a 400 (like harmonized keys)."""
    from fastapi import Request
    from starlette.datastructures import QueryParams

    from app.api.v1.deps import get_sample_filters
    from app.models.errors import InvalidParametersError

    repeated = Mock(spec=Request)
    repeated.query_params = QueryParams(
        "metadata.unharmonized.dcc_disease_phase=Relapse"
        "&metadata.unharmonized.dcc_disease_phase=Unknown"
    )
    with pytest.raises(InvalidParametersError):
        get_sample_filters(request=repeated)

    two_keys = Mock(spec=Request)
    two_keys.query_params = QueryParams(
        "metadata.unharmonized.dcc_disease_phase=Relapse"
        "&metadata.unharmonized.dcc_diagnosis_category_1=Gliomas"
    )
    filters = get_sample_filters(request=two_keys)
    assert filters["metadata.unharmonized.dcc_disease_phase"] == "Relapse"
    assert filters["metadata.unharmonized.dcc_diagnosis_category_1"] == "Gliomas"


def _param_holding(params, value):
    """Name of the param whose value matches ``value`` (case-insensitive, list or scalar)."""
    wanted = value.lower()
    for name, held in params.items():
        values = held if isinstance(held, list) else [held]
        if any(isinstance(one, str) and one.lower() == wanted for one in values):
            return name
    raise AssertionError(f"no param holds {value!r}: {params}")


def _lines_with(query, *fragments):
    return [line for line in query.splitlines() if all(f in line for f in fragments)]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_preservation_only_filter_uses_the_raw_pathology_property():
    """dcc_fixation_embedding_method alone takes the pathology-file-first path."""
    repository, session = _repository()
    await repository.get_samples(
        {"metadata.unharmonized.dcc_fixation_embedding_method": "Cytospin Slide"},
        return_total=False,
    )
    query = _query(session)
    param = _param_holding(_params(session), "Cytospin Slide")
    assert _lines_with(query, "pf.fixation_embedding_method", f"${param}"), query


@pytest.mark.unit
@pytest.mark.asyncio
async def test_case3_sequencing_dcc_filter_is_anded_into_the_sf_condition():
    """A dcc sequencing-file filter plus a diagnosis filter goes through Case 3."""
    repository, session = _repository()
    await repository.get_samples(
        {
            "metadata.unharmonized.dcc_library_strategy": "Archer Fusion",
            "metadata.unharmonized.dcc_disease_phase": "Relapse",
        },
        return_total=False,
    )
    query = _query(session)
    params = _params(session)
    sf_param = _param_holding(params, "Archer Fusion")
    d_param = _param_holding(params, "Relapse")
    assert _lines_with(query, "sf.library_strategy", f"${sf_param}"), query
    assert _lines_with(query, "d.disease_phase", f"${d_param}"), query


@pytest.mark.unit
@pytest.mark.asyncio
async def test_case3_preservation_dcc_filter_is_on_the_pathology_match():
    repository, session = _repository()
    await repository.get_samples(
        {
            "metadata.unharmonized.dcc_fixation_embedding_method": "Cytospin Slide",
            "metadata.unharmonized.dcc_disease_phase": "Relapse",
        },
        return_total=False,
    )
    query = _query(session)
    pf_param = _param_holding(_params(session), "Cytospin Slide")
    assert _lines_with(query, "pf.fixation_embedding_method", f"${pf_param}"), query


@pytest.mark.unit
def test_numbered_diagnosis_category_keys_merge_into_one_list():
    categorized = SampleHelpers._categorize_filters(
        {
            "metadata.unharmonized.dcc_diagnosis_category_1": "Gliomas",
            "metadata.unharmonized.dcc_diagnosis_category_2": "Adenomas",
            "metadata.unharmonized.dcc_diagnosis_category_3": "Lymphomas",
        }
    )
    assert categorized["diagnosis"]["dcc_diagnosis_category"] == [
        "Gliomas",
        "Adenomas",
        "Lymphomas",
    ]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_two_diagnosis_category_keys_each_get_their_own_predicate():
    """Two numbered keys are AND'd: one diagnosis_category predicate per value."""
    repository, session = _repository()
    await repository.get_samples(
        {
            "metadata.unharmonized.dcc_diagnosis_category_1": "Gliomas",
            "metadata.unharmonized.dcc_diagnosis_category_2": "Adenomas",
        },
        return_total=False,
    )
    query = _query(session)
    params = _params(session)
    first = _param_holding(params, "Gliomas")
    second = _param_holding(params, "Adenomas")
    assert first != second
    assert _lines_with(query, "d.diagnosis_category", f"${first}"), query
    assert _lines_with(query, "d.diagnosis_category", f"${second}"), query


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_fallback_applies_preservation_dcc_filter():
    repository, session = _repository()
    await repository.get_samples_summary(
        {"metadata.unharmonized.dcc_fixation_embedding_method": "Cytospin Slide"}
    )
    query = _query(session)
    pf_param = _param_holding(_params(session), "Cytospin Slide")
    assert _lines_with(query, "pf.fixation_embedding_method", f"${pf_param}"), query


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_dcc_sf_filter_is_anded_with_one_harmonized_sf_filter():
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "metadata.unharmonized.dcc_library_strategy": "Archer Fusion",
            "library_strategy": "WGS",
        }
    )
    query = _query(session)
    dcc_param = _param_holding(_params(session), "Archer Fusion")
    checks = _lines_with(query, "AS has_matching_sf")
    assert len(checks) == 1, query
    assert "sf.library_strategy = $" in checks[0]
    assert f"${dcc_param}" in checks[0]
    assert ") AND (" in checks[0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_dcc_sf_filter_is_anded_with_harmonized_sf_filters():
    """One sequencing file must match every harmonized filter; the dcc filter ANDs with that."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "metadata.unharmonized.dcc_library_strategy": "Archer Fusion",
            "library_strategy": "WGS",
            "library_source_material": "Bulk Cells",
        }
    )
    query = _query(session)
    dcc_param = _param_holding(_params(session), "Archer Fusion")
    checks = _lines_with(query, "AS has_matching_sf")
    assert len(checks) == 1, query
    match_expr = checks[0].split(" AS has_matching_sf")[0]
    # One file must satisfy both harmonized predicates. The OR inside
    # library_strategy is that field's reverse-map pair, not a join of filters.
    assert ")) AND (sf.library_source_material" in match_expr
    assert " OR (sf." not in match_expr
    assert f"${dcc_param}" in match_expr
    assert ") AND (" in match_expr


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_fallback_single_harmonized_sf_filter():
    """One harmonized sequencing-file filter is applied on its own in the fallback."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {"preservation_method": "FFPE", "library_strategy": "WGS"}
    )
    checks = _lines_with(_query(session), "AS has_matching_sf")
    assert len(checks) == 1
    match_expr = checks[0].split(" AS has_matching_sf")[0]
    assert "sf.library_strategy = $" in match_expr
    assert "library_source_material" not in match_expr
    assert "library_selection" not in match_expr


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_fallback_ands_harmonized_sf_filters():
    """With a non-sequencing filter, harmonized sequencing-file filters still AND."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "preservation_method": "FFPE",
            "library_strategy": "WGS",
            "library_source_material": "Bulk Cells",
        }
    )
    checks = _lines_with(_query(session), "AS has_matching_sf")
    assert len(checks) == 1
    match_expr = checks[0].split(" AS has_matching_sf")[0]
    assert ")) AND (sf.library_source_material" in match_expr
    assert " OR (sf." not in match_expr


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "companions",
    [
        {},
        {"tissue_type": "Tumor"},
        {"disease_phase": "Relapse"},
    ],
)
async def test_summary_sample_diagnosis_category_uses_exact_token_match(companions):
    """/sample diagnosis_category in the summary matches list tokens exactly, as the list does.

    With no summary branch it fell through to sa.diagnosis_category (a diagnosis-node
    property), so the fallback total was always 0.
    """
    repository, session = _repository()
    await repository.get_samples_summary({"diagnosis_category": "Gliomas", **companions})
    query = _query(session)
    params = _params(session)
    assert "sa.diagnosis_category" not in query, query
    assert query.count("size([d IN all_diagnoses WHERE") == 1, query
    check = _lines_with(query, "size([d IN all_diagnoses WHERE")[0]
    assert "IN $diag_category_filters" in check
    assert "CONTAINS" not in check
    if "disease_phase" in companions:
        assert f"${_param_holding(params, 'Relapse')}" in check
    assert params["diag_category_filters"] == ["gliomas"]
    assert query.count("(") == query.count(")")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_sample_diagnosis_category_uses_substring_match():
    """/sample-diagnosis (marker set) diagnosis_category uses the list's substring match.

    tissue_type sends it to the general path, where both the category and the internal
    marker key used to fall through to sa.<key> = $p.
    """
    repository, session = _repository()
    await repository.get_samples_summary(
        {"diagnosis_category": "Glioma", SD_CAT_MARKER: True, "tissue_type": "Tumor"}
    )
    query = _query(session)
    params = _params(session)
    assert f"sa.{SD_CAT_MARKER}" not in query, query
    assert "sa.diagnosis_category" not in query, query
    check = _lines_with(query, "size([d IN all_diagnoses WHERE")[0]
    assert "CONTAINS toLower($diag_category_contains_term)" in check
    assert "diag_category_filters" not in query
    assert params["diag_category_contains_term"] == "Glioma"
    assert query.count("(") == query.count(")")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_summary_diagnosis_category_joins_search_on_same_diagnosis_node():
    """In search mode the category check joins the search predicate (one diagnosis node)."""
    repository, session = _repository()
    await repository.get_samples_summary(
        {
            "_diagnosis_search": "astro",
            "diagnosis_category": "Glioma",
            SD_CAT_MARKER: True,
            "tissue_type": "Tumor",
        }
    )
    query = _query(session)
    assert f"sa.{SD_CAT_MARKER}" not in query, query
    assert "sa.diagnosis_category" not in query, query
    search_lines = _lines_with(query, "AS has_matching_diagnosis")
    assert len(search_lines) == 1, query
    assert "$diagnosis_search_term_lower" in search_lines[0]
    assert "CONTAINS toLower($diag_category_contains_term)" in search_lines[0]
    assert query.count("(") == query.count(")")
