"""Every sample path shows every diagnosis node of the sample.

A sample can have several diagnosis nodes. The response fields built from them:
  - diagnosis (+ comment): one entry per node, duplicates (same value and comment) removed;
  - diagnosis_category / dcc_diagnosis_category_*: tokens merged across nodes;
  - disease_phase, tumor_grade, age_at_diagnosis: one value, read from the FIRST node.

Filters decide which samples are returned, never which diagnoses are shown. On a
diagnosis-filtered path the matching nodes come first, so the single-value fields still
come from a node that satisfied the filter.
"""

from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from app.lib.field_allowlist import FieldAllowlist
from app.models.dto import Sample
from app.repositories.sample import SampleRepository
from app.repositories.sample_converters import _build_diagnosis_result

SAMPLE = {"sample_id": "S1"}
STUDY = {"study_id": "phs000001"}
PARTICIPANT = {"participant_id": "P1"}
DIAG_A = {"diagnosis": "Neuroblastoma", "diagnosis_category": ["Neuroblastoma"], "disease_phase": "Initial Diagnosis"}
DIAG_B = {"diagnosis": "Wilms Tumor", "diagnosis_category": ["Renal tumors"], "disease_phase": "Initial Diagnosis"}


def _repository(rows: list[dict[str, Any]]) -> tuple[SampleRepository, AsyncMock]:
    """Repository whose every query returns ``rows``."""
    session = AsyncMock()

    async def iterate() -> AsyncIterator[dict[str, Any]]:
        for row in rows:
            yield row

    def run(*args: Any, **kwargs: Any) -> AsyncMock:
        result = AsyncMock()
        result.__aiter__ = Mock(side_effect=lambda: iterate())
        result.single = AsyncMock(return_value=None)
        result.consume = AsyncMock()
        result.data = AsyncMock(return_value=rows)
        return result

    session.run = AsyncMock(side_effect=run)
    return SampleRepository(session, Mock(spec=FieldAllowlist)), session


def _row(diagnoses: Any) -> dict[str, Any]:
    return {"sa": SAMPLE, "p": PARTICIPANT, "st": STUDY, "sf": None, "pf": None, "diagnoses": diagnoses}


def _diagnosis_values(sample: Sample) -> list[str]:
    return [entry.value for entry in sample.metadata.diagnosis or []]


def _queries(session: AsyncMock) -> list[str]:
    return [call.args[0] if call.args else call.kwargs.get("cypher", "") for call in session.run.call_args_list]


# --- converter: dedup of the per-node diagnosis list -------------------------------------


@pytest.mark.unit
def test_duplicate_diagnosis_entries_are_shown_once() -> None:
    entries, _, _, _ = _build_diagnosis_result([
        {"diagnosis": "Neoplasm, NOS", "diagnosis_comment": None},
        {"diagnosis": "Neoplasm, NOS ", "diagnosis_comment": None},
    ])

    assert [(entry.value, entry.comment) for entry in entries] == [("Neoplasm, NOS", None)]


@pytest.mark.unit
def test_same_diagnosis_with_different_comments_is_kept_twice() -> None:
    entries, _, _, _ = _build_diagnosis_result([
        {"diagnosis": "Neoplasm, NOS", "diagnosis_comment": "left"},
        {"diagnosis": "Neoplasm, NOS", "diagnosis_comment": "right"},
    ])

    assert [(entry.value, entry.comment) for entry in entries] == [
        ("Neoplasm, NOS", "left"),
        ("Neoplasm, NOS", "right"),
    ]


# --- paths that used to keep only the first diagnosis node ------------------------------


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({"depositions": "phs000001"}, id="depositions-early-pagination"),
        pytest.param({"identifiers": "S1", "depositions": "phs000001"}, id="early-pagination-with-filters"),
        pytest.param({"library_strategy": "WGS"}, id="sequencing-file-reverse"),
        pytest.param({"preservation_method": "FFPE"}, id="pathology-file-reverse"),
    ],
)
async def test_list_paths_show_every_diagnosis_node(filters: dict[str, Any]) -> None:
    repo, session = _repository([_row([DIAG_A, DIAG_B])])

    samples = await repo.get_samples(filters, offset=0, limit=10)

    assert len(samples) == 1
    assert _diagnosis_values(samples[0]) == ["Neuroblastoma", "Wilms Tumor"]
    assert samples[0].metadata.diagnosis_category is not None
    assert not any("head(collect(DISTINCT d))" in query for query in _queries(session))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sample_by_identifier_shows_every_diagnosis_node() -> None:
    repo, _ = _repository([_row([DIAG_A, DIAG_B])])

    sample = await repo.get_sample_by_identifier("CCDI-DCC", "phs000001", "S1")

    assert sample is not None
    assert _diagnosis_values(sample) == ["Neuroblastoma", "Wilms Tumor"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sample_by_identifier_ignores_null_diagnosis_rows() -> None:
    repo, _ = _repository([_row([None, DIAG_B])])

    sample = await repo.get_sample_by_identifier("CCDI-DCC", "phs000001", "S1")

    assert sample is not None
    assert _diagnosis_values(sample) == ["Wilms Tumor"]
    assert sample.metadata.disease_phase is not None


# --- diagnosis-filtered Case 3 (also /sample-diagnosis) ---------------------------------


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({"disease_phase": "Relapse"}, id="diagnosis-filter"),
        pytest.param({"diagnosis_category": "Neuroblastoma"}, id="diagnosis-category-filter"),
        pytest.param({"_diagnosis_search": "blast"}, id="diagnosis-search"),
    ],
)
async def test_diagnosis_filtered_list_adds_non_matching_nodes_after_matching_ones(filters: dict[str, Any]) -> None:
    repo, session = _repository([])

    await repo.get_samples(filters, offset=0, limit=10)

    list_query = next(q for q in _queries(session) if "SKIP $offset" in q)
    paginate_at = list_query.index("SKIP $offset")
    after_pagination = list_query[paginate_at:]
    # Inclusion still uses only the matching nodes, collected before pagination ...
    assert "all_diagnoses" in list_query[:paginate_at]
    # ... and every diagnosis node of the paged samples is added afterwards, matching first.
    assert "OPTIONAL MATCH (d_all:diagnosis)-[:of_diagnosis]->(sa)" in after_pagination
    assert "matched_diagnoses + [x IN other_diagnoses WHERE NOT x IN matched_diagnoses]" in after_pagination


@pytest.mark.unit
@pytest.mark.asyncio
async def test_diagnosis_filtered_list_reads_single_values_from_the_matching_node() -> None:
    matching = {**DIAG_B, "disease_phase": "Relapse"}
    # The query returns matching nodes first; the converter must keep that order.
    repo, _ = _repository([_row([matching, DIAG_A])])

    samples = await repo.get_samples({"disease_phase": "Relapse"}, offset=0, limit=10)

    assert len(samples) == 1
    assert samples[0].metadata.disease_phase.value == "Relapse"
    assert _diagnosis_values(samples[0]) == ["Wilms Tumor", "Neuroblastoma"]


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({}, id="unfiltered-case1"),
        pytest.param({"tissue_type": "Tumor", "library_strategy": "WGS"}, id="case3-no-diagnosis-filter"),
        pytest.param({"disease_phase": "Relapse"}, id="case3-diagnosis-filter"),
    ],
)
async def test_diagnosis_nodes_are_not_returned_as_map_projections(filters: dict[str, Any]) -> None:
    """Memgraph 3.12 repeats the first element's map in [d IN ds | {a: d.x, b: d.y}]."""
    repo, session = _repository([])

    await repo.get_samples(filters, offset=0, limit=10)

    for query in _queries(session):
        assert "| {diagnosis:" not in query


# --- harmonized diagnosis_category comes from the same node as the single values ---------


@pytest.mark.unit
def test_category_comes_from_first_node_even_when_a_later_node_has_a_native_token() -> None:
    matched = {"diagnosis": "AML", "diagnosis_category": ["Myeloid leukemias"], "disease_phase": "Relapse"}
    other = {"diagnosis": "NB", "diagnosis_category": ["Neuroblastoma"], "disease_phase": "Relapse"}

    _, head_d, category, unharmonized = _build_diagnosis_result([matched, other])

    assert head_d is matched
    assert category is not None and category.value == "Myeloid Leukemia"
    shown = {entry["value"] for entry in (unharmonized or {}).values()}
    assert "Neuroblastoma" in shown  # the other node's token is still shown


@pytest.mark.unit
def test_category_falls_back_to_other_nodes_when_first_node_has_none() -> None:
    first = {"diagnosis": "X", "diagnosis_category": ["Not Reported"]}
    other = {"diagnosis": "NB", "diagnosis_category": ["Neuroblastoma"]}

    _, _, category, unharmonized = _build_diagnosis_result([first, other])

    assert category is not None and category.value == "Neuroblastoma"
    shown = [entry["value"] for entry in (unharmonized or {}).values()]
    assert shown == ["Not Reported"]


@pytest.mark.unit
def test_first_native_in_first_node_still_wins_over_its_own_alias() -> None:
    first = {"diagnosis": "X", "diagnosis_category": ["Myeloid leukemias", "Neuroblastoma"]}

    _, _, category, _ = _build_diagnosis_result([first])

    assert category is not None and category.value == "Neuroblastoma"


# --- early pagination with filters: one row per (sample, study) before SKIP/LIMIT ---------


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({"identifiers": "S1||S2", "tissue_type": "Tumor"}, id="identifiers-tissue-type"),
        pytest.param({"identifiers": "S1", "depositions": "phs000001"}, id="identifiers-depositions"),
    ],
)
async def test_early_pagination_dedupes_sample_study_pairs_before_paging(filters: dict[str, Any]) -> None:
    """st2_list + st1_list is a concatenation: a sample reaching one study via both
    cell_line and participant yields the same sid twice, so the page must dedupe first."""
    repo, session = _repository([])

    await repo.get_samples(filters, offset=0, limit=10)

    list_query = next(q for q in _queries(session) if "SKIP $offset" in q and "UNWIND combined AS sid" in q)
    before_paging = list_query[list_query.index("UNWIND combined AS sid"):list_query.index("SKIP $offset")]
    assert "WITH DISTINCT sa, st" in before_paging


# --- deterministic node order (collect() order is not guaranteed) -------------------------

from app.repositories.sample_converters import diagnosis_dicts_from_record  # noqa: E402

NODE_1 = {"guid": "g1", "diagnosis": "One", "diagnosis_category": ["Myeloid leukemias"], "disease_phase": "Initial Diagnosis"}
NODE_2 = {"guid": "g2", "diagnosis": "Two", "diagnosis_category": ["Neuroblastoma"], "disease_phase": "Relapse"}
NODE_3 = {"guid": "g3", "diagnosis": "Three", "diagnosis_category": ["Gliomas"], "disease_phase": "Progression"}


@pytest.mark.unit
@pytest.mark.parametrize("collected", [[NODE_1, NODE_2, NODE_3], [NODE_3, NODE_1, NODE_2], [NODE_2, NODE_3, NODE_1]])
def test_diagnosis_nodes_are_ordered_by_guid_whatever_the_collect_order(collected: list[dict[str, Any]]) -> None:
    ordered = diagnosis_dicts_from_record(collected)

    assert [d["guid"] for d in ordered] == ["g1", "g2", "g3"]


@pytest.mark.unit
@pytest.mark.parametrize("collected", [[NODE_3, NODE_2, NODE_1], [NODE_2, NODE_3, NODE_1]])
def test_matching_nodes_stay_first_and_each_group_is_ordered_by_guid(collected: list[dict[str, Any]]) -> None:
    # First two nodes matched the filter (NODE_3, NODE_2 in some order), NODE_1 did not.
    ordered = diagnosis_dicts_from_record(collected, matched_count=2)

    assert [d["guid"] for d in ordered] == ["g2", "g3", "g1"]


@pytest.mark.unit
def test_nodes_without_guid_go_last() -> None:
    no_guid = {"diagnosis": "NoGuid"}

    ordered = diagnosis_dicts_from_record([no_guid, NODE_2])

    assert [d["diagnosis"] for d in ordered] == ["Two", "NoGuid"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_list_and_by_id_pick_the_same_first_node_whatever_the_collect_order() -> None:
    list_repo, _ = _repository([_row([NODE_3, NODE_2, NODE_1])])
    by_id_repo, _ = _repository([_row([NODE_2, NODE_1, NODE_3])])

    listed = (await list_repo.get_samples({}, offset=0, limit=10))[0]
    single = await by_id_repo.get_sample_by_identifier("CCDI-DCC", "phs000001", "S1")

    assert listed.metadata.disease_phase.value == single.metadata.disease_phase.value == "Initial Diagnosis"
    assert listed.metadata.diagnosis_category.value == single.metadata.diagnosis_category.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_diagnosis_filtered_query_returns_how_many_nodes_matched() -> None:
    repo, session = _repository([])

    await repo.get_samples({"disease_phase": "Relapse"}, offset=0, limit=10)

    list_query = next(q for q in _queries(session) if "SKIP $offset" in q)
    assert "size(matched_diagnoses) AS matched_diagnosis_count" in list_query
    assert "RETURN sa, p, st, sf, pf, diagnoses, matched_diagnosis_count" in list_query


@pytest.mark.unit
@pytest.mark.asyncio
async def test_diagnosis_filtered_rows_keep_matching_nodes_first_after_ordering() -> None:
    row = {**_row([NODE_3, NODE_2, NODE_1]), "matched_diagnosis_count": 1}  # only NODE_3 matched
    repo, _ = _repository([row])

    samples = await repo.get_samples({"disease_phase": "Progression"}, offset=0, limit=10)

    assert samples[0].metadata.disease_phase.value == "Progression"
    assert _diagnosis_values(samples[0]) == ["Three", "One", "Two"]


# --- rows inside a page keep the pagination order -------------------------------------------


def _page_row(sample_id: str, study_id: str) -> dict[str, Any]:
    return {"sa": {"sample_id": sample_id}, "p": PARTICIPANT, "st": {"study_id": study_id},
            "sf": None, "pf": None, "diagnoses": [DIAG_A]}


# Deliberately shuffled, as Memgraph returns them after an aggregation following LIMIT.
SHUFFLED_PAGE = [_page_row("S3", "phs1"), _page_row("S1", "phs2"), _page_row("S10", "phs1"),
                 _page_row("S1", "phs1"), _page_row("S2", "phs1")]
PAGE_ORDER = [("S1", "phs1"), ("S1", "phs2"), ("S10", "phs1"), ("S2", "phs1"), ("S3", "phs1")]


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        pytest.param({}, id="unfiltered-case1"),
        pytest.param({"tissue_type": "Tumor"}, id="sample-filter-case1"),
        pytest.param({"depositions": "phs1"}, id="depositions-early-pagination"),
        pytest.param({"identifiers": "S1", "depositions": "phs1"}, id="early-pagination-with-filters"),
        pytest.param({"library_strategy": "WGS"}, id="sequencing-file-reverse"),
        pytest.param({"preservation_method": "FFPE"}, id="pathology-file-reverse"),
        pytest.param({"tissue_type": "Tumor", "library_strategy": "WGS"}, id="case3-no-diagnosis-filter"),
        pytest.param({"disease_phase": "Initial Diagnosis"}, id="case3-diagnosis-filter"),
        pytest.param({"_diagnosis_search": "blast"}, id="case3-diagnosis-search"),
    ],
)
async def test_page_rows_come_back_in_pagination_order(filters: dict[str, Any]) -> None:
    """Aggregations after LIMIT do not keep ORDER BY order; the page is re-sorted by the
    pagination key (sample_id, study_id as strings) in Python, not with a Cypher ORDER BY."""
    repo, session = _repository(SHUFFLED_PAGE)

    samples = await repo.get_samples(filters, offset=0, limit=10)

    assert [(s.id.name, s.id.namespace.name) for s in samples] == PAGE_ORDER
    list_query = next(q for q in _queries(session) if "SKIP $offset" in q and "RETURN sa, p, st" in q)
    assert not list_query.rstrip().endswith("toString(st.study_id)")  # no extra DB sort


@pytest.mark.unit
@pytest.mark.asyncio
async def test_page_order_is_kept_when_the_total_is_returned_too() -> None:
    repo, _ = _repository(SHUFFLED_PAGE)

    result = await repo.get_samples({"depositions": "phs1"}, offset=0, limit=10, return_total=True)

    samples = result[0] if isinstance(result, tuple) else result
    assert [(s.id.name, s.id.namespace.name) for s in samples] == PAGE_ORDER
