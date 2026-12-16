"""
Unit tests for FileRepository Cypher query patterns (_build_count_query, get_files branches).
"""

import pytest
from unittest.mock import AsyncMock, Mock, patch
from neo4j import AsyncSession

from app.config_data.file_node_registry import FileNodeConfig, FILE_NODE_REGISTRY
from app.repositories.file import FileRepository, _ZERO_COUNT_SENTINEL
from app.lib.field_allowlist import FieldAllowlist
from app.models.errors import UnsupportedFieldError


def make_repo(config=None):
    session = AsyncMock(spec=AsyncSession)
    allowlist = Mock(spec=FieldAllowlist)
    return FileRepository(session, allowlist, config or FILE_NODE_REGISTRY[1]), session


def _empty_async_result():
    async def async_gen():
        return
        yield

    mock_result = AsyncMock()
    mock_result.__aiter__ = Mock(return_value=async_gen())
    mock_result.consume = AsyncMock()
    return mock_result


@pytest.mark.unit
class TestBuildCountQuery:
    """_build_count_query must mirror get_files filter logic (four patterns + sentinel)."""

    @pytest.mark.asyncio
    async def test_invalid_file_type_returns_sentinel(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"file_type": "NOT_A_TYPE"})
        assert cypher is _ZERO_COUNT_SENTINEL
        assert params == {}

    @pytest.mark.asyncio
    async def test_depositions_or_uses_in_clause(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query(
            {"depositions": "phs002431 || phs002517"}
        )
        assert "st.study_id IN" in cypher
        assert "MATCH (st:study)" in cypher
        in_params = [v for v in params.values() if isinstance(v, list)]
        assert ["phs002431", "phs002517"] in in_params

    @pytest.mark.asyncio
    async def test_depositions_only_reverse_traversal_pattern(self):
        """Pattern 2b streams the files and counts them; it must not collect them into a list.

        A single deposition can reach ~758K files. Materialising them needed ~768MB;
        streaming needs <=128MB and is ~2x faster. Collecting the scalar guids instead is
        worse still (~1280MB) -- the guids materialise as strings, and count(DISTINCT
        <string>) hashes strings rather than node ids.
        """
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"depositions": "phs002431"})

        assert "MATCH (st:study)" in cypher
        assert "st.study_id =" in cypher
        assert params and "phs002431" in params.values()

        # Streams both study paths, deduping once at the count.
        assert "CALL {" in cypher
        assert "UNION ALL" in cypher
        assert "RETURN count(DISTINCT sf) as total_count" in cypher

        # The file set must never be materialised -- neither as nodes nor as guids.
        assert "collect(" not in cypher
        assert "sf_list_path2" not in cypher
        assert "sf_list_path1" not in cypher

        # Both study paths must remain, or the count silently drops files.
        assert ":of_consent_group]-(:consent_group)" in cypher
        assert ":of_cell_line]-(:cell_line)" in cypher

    @pytest.mark.asyncio
    async def test_file_type_only_uses_multihop_count(self):
        # Pattern 2 (file filters only) keeps the collect form — bounded by the file
        # filter, it does not OOM and is faster than EXISTS on selective filters.
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"file_type": "BAM"})
        assert "toLower(sf.file_type)" in cypher
        assert "RETURN count(DISTINCT sf)" in cypher
        assert "MATCH (st:study)" not in cypher.split("RETURN")[0] or "coalesce" in cypher
        assert params.get("param_1") == ["bam", "ubam"]

    @pytest.mark.asyncio
    async def test_file_type_and_depositions_pattern_one(self):
        # Pattern 1 (file filters + depositions) keeps the collect form (see Pattern 2).
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query(
            {"file_type": "FASTQ", "depositions": "phs001"}
        )
        assert "toLower(sf.file_type)" in cypher
        assert "st2.study_id =" in cypher
        assert "st1.study_id =" in cypher
        assert "RETURN count(DISTINCT sf)" in cypher

    @pytest.mark.asyncio
    async def test_get_files_invalid_file_type_returns_empty_without_db(self):
        """Invalid file_type enum short-circuits in get_files — no session.run."""
        repo, session = make_repo()
        session.run = AsyncMock()

        files = await repo.get_files({"file_type": "NOT_A_REAL_TYPE"}, offset=0, limit=10)

        assert files == []
        session.run.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_files_rejects_null_and_db_only_type_filters(self):
        repo, session = make_repo()
        session.run = AsyncMock()

        for bad in ("null", "bam", "Parquet"):
            files = await repo.get_files({"file_type": bad}, offset=0, limit=10)
            assert files == []
        session.run.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_filters_streaming_exists_count(self):
        # Pattern 3 (hot /file path): stream every sf and count those with any study
        # path via EXISTS. The prior collect + count(DISTINCT sf) form built a hash set
        # of all ~1.5M matched sf nodes and OOMed the snapshot (>7.65 GiB); EXISTS
        # short-circuits per file and needs no DISTINCT.
        repo, _ = make_repo()
        cypher, _ = await repo._build_count_query({})
        assert f"MATCH (sf:{repo.config.node_label})" in cypher
        assert cypher.count("EXISTS {") == 2
        assert "participant" in cypher
        assert "cell_line" in cypher
        assert "RETURN count(sf)" in cypher
        assert "count(DISTINCT sf)" not in cypher
        assert "collect(" not in cypher

    @pytest.mark.asyncio
    async def test_single_md5sum_filter(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"md5sum": "deadbeef"})
        assert "sf.md5sum =" in cypher
        assert "checksum_value" not in cypher
        assert "deadbeef" in params.values()

    @pytest.mark.asyncio
    async def test_multiple_md5sums_use_in_clause(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"md5sum": "aaa||bbb"})
        assert "sf.md5sum IN" in cypher
        assert "checksum_value" not in cypher
        assert ["aaa", "bbb"] in list(params.values())

    @pytest.mark.asyncio
    async def test_maf_config_in_count_cypher(self):
        maf = FileNodeConfig("methylation_array_file", "of_methylation_array_file")
        repo, _ = make_repo(maf)
        cypher, _ = await repo._build_count_query({"depositions": "phs001"})
        assert "methylation_array_file" in cypher
        assert "of_methylation_array_file" in cypher
        assert "sequencing_file" not in cypher

    @pytest.mark.asyncio
    async def test_file_size_string_coerced_to_int(self):
        repo, _ = make_repo()
        _, params = await repo._build_count_query({"file_size": "'70925'"})
        assert params.get("param_1") == 70925


@pytest.mark.unit
class TestGetFilesCypherPatterns:
    """get_files() query shape for each optimization pattern."""

    @pytest.mark.asyncio
    async def test_no_filters_simple_pagination_pattern(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({}, offset=0, limit=20)
        cypher = session.run.call_args[0][0]
        assert f"MATCH (sf:{repo.config.node_label})" in cypher
        assert "SKIP $offset" in cypher
        assert "LIMIT $limit" in cypher

    @pytest.mark.asyncio
    async def test_depositions_only_early_pagination_from_study(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"depositions": "phs002431"}, offset=5, limit=10)
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "MATCH (st:study)" in cypher
        # Both study paths, so the list matches count_for_pagination Pattern 2b (counts both).
        # Regression: dropping cell_line here made the list under-return vs the count.
        assert "of_consent_group" in cypher   # participant/consent path
        assert "of_cell_line" in cypher        # cell_line fallback path
        # Paginate on the unique file guid (grouping), carrying one representative study_id.
        assert "WITH file_guid, min(sid) AS study_id" in cypher
        # Regression: must NOT paginate on the (guid, study_id) pair (duplicates shared files).
        assert "st.study_id AS study_id" not in cypher
        assert "of_sequencing_file" in cypher
        assert params["offset"] == 5
        assert params["limit"] == 10

    @pytest.mark.asyncio
    async def test_maf_depositions_only_uses_maf_relationship(self):
        maf = FileNodeConfig("methylation_array_file", "of_methylation_array_file")
        repo, session = make_repo(maf)
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"depositions": "phs001"}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        assert "of_methylation_array_file" in cypher
        assert "methylation_array_file" in cypher
        assert "of_sequencing_file" not in cypher

    @pytest.mark.asyncio
    async def test_file_type_and_depositions_combined_pattern(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"file_type": "BAM", "depositions": "phs002431"},
            offset=0,
            limit=20,
        )
        cypher = session.run.call_args[0][0]
        assert "toLower(sf.file_type)" in cypher
        assert "st2.study_id" in cypher
        assert "MATCH (sf:sequencing_file)" in cypher

    @pytest.mark.asyncio
    async def test_file_type_bai_reverse_maps_alias_db_values(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_type": "BAI"}, offset=0, limit=10)
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "toLower(sf.file_type) IN" in cypher
        assert set(params["param_1"]) == {"bai", "bam_index"}

    @pytest.mark.asyncio
    async def test_file_type_only_optimized_pattern(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_type": "FASTQ"}, offset=0, limit=10)
        cypher = session.run.call_args[0][0]
        assert "toLower(sf.file_type)" in cypher
        assert "MATCH (sf:sequencing_file)" in cypher
        assert "MATCH (st:study)" not in cypher.split("OPTIONAL")[0]

    @pytest.mark.asyncio
    async def test_file_filter_only_enforces_study_path_before_pagination(self):
        """File-filter-only branch must exclude files with no study path (matches count query).

        Regression: the branch dropped the study-existence invariant, leaking ~10% orphan
        files (null study) while _build_count_query still excluded them -> count/list divergence.
        Restored via an EXISTS semi-join over both study paths, applied before pagination.
        """
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_type": "FASTQ"}, offset=0, limit=10)
        cypher = session.run.call_args[0][0]
        # Study-path guard present via EXISTS subquery over both traversal paths.
        assert "EXISTS {" in cypher
        assert "of_consent_group" in cypher  # participant/consent path
        assert "of_cell_line" in cypher       # cell_line fallback path
        # Guard is applied before the scalar-guid pagination.
        assert cypher.index("EXISTS {") < cypher.index("WITH DISTINCT sf.guid")

    @pytest.mark.asyncio
    async def test_no_filters_enforces_study_path_before_pagination(self):
        """No-filter branch must paginate only study-reachable files (matches count query).

        Regression: the no-filter branch paginated every sequencing_file with a guid but
        _build_count_query Pattern 3 counts only study-reachable files -> count/list
        divergence: `all` and the Link `last` under-reported by ~187K files, which were
        still returned with an empty namespace. Fixed by applying the same EXISTS study
        guard (both traversal paths) before the scalar-guid pagination.
        """
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({}, offset=0, limit=10)
        cypher = session.run.call_args[0][0]
        # Both study-path EXISTS subqueries present on the no-filter (file_page) scan.
        assert cypher.count("EXISTS {") == 2
        assert "of_consent_group" in cypher  # participant/consent path
        assert "of_cell_line" in cypher       # cell_line fallback path
        # Guard applied before the scalar-guid pagination (file_page is the no-filter var).
        assert cypher.index("EXISTS {") < cypher.index("WITH file_page.guid")
        assert cypher.index("EXISTS {") < cypher.index("SKIP $offset")

    @pytest.mark.asyncio
    async def test_md5sum_filter_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"md5sum": "abc123"}, offset=0, limit=10)
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "sf.md5sum" in cypher
        assert "abc123" in params.values()

    @pytest.mark.asyncio
    async def test_depositions_or_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"depositions": "phs001 || phs002"}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "st.study_id IN" in cypher
        assert ["phs001", "phs002"] in list(params.values())

    @pytest.mark.asyncio
    async def test_unharmonized_file_name_list_filter(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_file_name": ["A.BAM", "b.Bam"]},
            offset=0,
            limit=10,
        )
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher
        assert params.get("param_1") == ["a.bam", "b.bam"]


@pytest.mark.unit
class TestGetFileByIdentifierCypher:
    @pytest.mark.asyncio
    async def test_uses_config_node_label(self):
        maf = FileNodeConfig("methylation_array_file", "of_methylation_array_file")
        repo, session = make_repo(maf)
        mock_result = AsyncMock()
        mock_result.__aiter__ = Mock(return_value=_empty_async_result().__aiter__())
        mock_result.consume = AsyncMock()
        session.run = AsyncMock(return_value=mock_result)

        await repo.get_file_by_identifier("CCDI-DCC", "phs001", "file-uuid")

        cypher = session.run.call_args[0][0]
        assert "methylation_array_file" in cypher
        assert "of_methylation_array_file" in cypher
        assert session.run.call_args[0][1]["name"] == "file-uuid"
        assert session.run.call_args[0][1]["namespace"] == "phs001"

    @pytest.mark.asyncio
    async def test_returns_file_when_record_present(self):
        repo, session = make_repo()

        async def one_row():
            yield {
                "sf": {
                    "guid": "f1",
                    "file_type": "BAM",
                    "file_name": "f1.bam",
                    "md5sum": "abc",
                },
                "samples": [{"sample_id": "S1"}],
                "st": {"study_id": "phs002431"},
            }

        mock_result = AsyncMock()
        mock_result.__aiter__ = Mock(return_value=one_row())
        session.run = AsyncMock(return_value=mock_result)

        file_obj = await repo.get_file_by_identifier("CCDI-DCC", "phs002431", "f1")

        assert file_obj is not None
        assert file_obj.id["name"] == "f1"
        assert file_obj.id["namespace"]["name"] == "phs002431"


def _count_field_mock_values(values: list) -> AsyncMock:
    """Build one AsyncMock result for single-pass count_files_by_field session.run."""
    values_mock = AsyncMock()
    values_mock.__aiter__.return_value = values
    values_mock.consume = AsyncMock()
    return values_mock


@pytest.mark.unit
class TestCountFilesByFieldWithFilters:
    """count_files_by_field paths when base_where_conditions is non-empty."""

    @pytest.mark.asyncio
    async def test_type_count_with_file_type_filter_uses_optimized_pattern(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values(
                [{"value": "bam", "count": 9}, {"value": "unknown", "count": 1}]
            )
        )

        result = await repo.count_files_by_field("type", {"file_type": "BAM"})

        assert result["total"] == 10
        assert result["missing"] == 1
        assert result["values"][0]["value"] == "BAM"
        assert result["values"][0]["count"] == 9
        assert session.run.call_count == 1
        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "toLower(sf.file_type) IN" in cypher
        assert "MATCH (sf:sequencing_file)" in cypher
        assert "RETURN CASE WHEN field_val IS NULL THEN null ELSE toString(field_val) END as value" in cypher
        assert params["param_1"] == ["bam", "ubam"]

    @pytest.mark.asyncio
    async def test_type_count_merges_alias_db_values_into_api_bucket(self):
        """bai + bam_index raw counts aggregate into a single BAI bucket."""
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values(
                [
                    {"value": "bai", "count": 2},
                    {"value": "bam_index", "count": 3},
                    {"value": "unknown", "count": 1},
                ]
            )
        )

        result = await repo.count_files_by_field("type", {})

        assert result["total"] == 6
        assert result["missing"] == 1  # unknown
        assert len(result["values"]) == 1
        assert result["values"][0]["value"] == "BAI"
        assert result["values"][0]["count"] == 5
        assert session.run.call_count == 1

    @pytest.mark.asyncio
    async def test_type_count_merges_renamed_file_types_into_api_buckets(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values(
                [
                    {"value": "bam", "count": 4},
                    {"value": "ubam", "count": 1},
                    {"value": "parquet", "count": 2},
                    {"value": "cloupe", "count": 3},
                    {"value": "cnn", "count": 1},
                    {"value": "cnr", "count": 1},
                    {"value": "mzid", "count": 5},
                ]
            )
        )

        result = await repo.count_files_by_field("type", {})

        by_value = {item["value"]: item["count"] for item in result["values"]}
        assert by_value == {
            "BAM": 5,
            "Binary Format": 5,
            "Plain Text Data Format": 2,
            "mzIdentML": 5,
        }
        assert result["missing"] == 0

    @pytest.mark.asyncio
    async def test_type_count_bai_filter_reverse_maps_aliases(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values([{"value": "bai", "count": 4}])
        )

        result = await repo.count_files_by_field("type", {"file_type": "BAI"})

        assert result["total"] == 4
        params = session.run.call_args_list[0][0][1]
        assert set(params["param_1"]) == {"bai", "bam_index"}

    @pytest.mark.asyncio
    async def test_type_count_rejects_null_and_db_only_filters(self):
        repo, session = make_repo()
        session.run = AsyncMock()

        for bad in ("null", "bam", "Parquet"):
            result = await repo.count_files_by_field("type", {"file_type": bad})
            assert result == {"total": 0, "missing": 0, "values": []}
        session.run.assert_not_called()

    @pytest.mark.asyncio
    async def test_type_count_with_unharmonized_file_name_filter(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values([{"value": "FASTQ", "count": 3}])
        )

        await repo.count_files_by_field(
            "type",
            {"metadata.unharmonized.dcc_file_name": ["a.bam", "b.bam"]},
        )

        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher
        assert ["a.bam", "b.bam"] in params.values()

    @pytest.mark.asyncio
    async def test_type_count_with_scalar_unharmonized_filter(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values([{"value": "BAM", "count": 1}])
        )

        await repo.count_files_by_field(
            "type",
            {"metadata.unharmonized.dcc_file_name": "solo.bam"},
        )

        cypher = session.run.call_args_list[0][0][0]
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher

    @pytest.mark.asyncio
    async def test_type_count_null_raw_values_count_as_missing(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values(
                [
                    {"value": "fastq", "count": 3},
                    {"value": None, "count": 1},
                    {"value": "null", "count": 1},
                ]
            )
        )

        result = await repo.count_files_by_field("type", {"file_type": "FASTQ"})

        assert result["total"] == 5
        assert result["missing"] == 2
        assert result["values"] == [{"value": "FASTQ", "count": 3}]

    @pytest.mark.asyncio
    async def test_type_count_with_scalar_file_size_filter(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values([{"value": "BAM", "count": 2}])
        )

        await repo.count_files_by_field("type", {"file_size": 4096})

        cypher = session.run.call_args_list[0][0][0]
        assert "sf.file_size =" in cypher
        assert "MATCH (sf:sequencing_file)" in cypher
        assert session.run.call_count == 1


@pytest.mark.unit
class TestBuildCountQueryEdgeCases:
    """_build_count_query filter parsing edge cases."""

    @pytest.mark.asyncio
    async def test_empty_depositions_treated_as_no_depositions_filter(self):
        # Empty depositions ("  ||  ") is treated as no depositions filter — the
        # resulting query uses PATTERN 3 (no study_id WHERE clause), not PATTERN 2b.
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"depositions": "  ||  "})
        assert "study_id" not in cypher
        assert not any("study_id" in str(v) for v in params.values())

    @pytest.mark.asyncio
    async def test_empty_md5sum_omits_checksum_clause(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"md5sum": "||"})
        assert "checksum_value" not in cypher
        assert "md5sum" not in str(params)

    @pytest.mark.asyncio
    async def test_unharmonized_scalar_field_in_count_query(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query(
            {"metadata.unharmonized.dcc_file_name": "only.bam"}
        )
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher
        assert ["only.bam"] in params.values()

    @pytest.mark.asyncio
    async def test_file_size_list_uses_in_clause_in_count_query(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query({"file_size": [100, 200]})
        assert "sf.file_size IN" in cypher
        assert [100, 200] in params.values()

    @pytest.mark.asyncio
    async def test_file_size_non_numeric_string_kept_as_string(self):
        repo, _ = make_repo()
        _, params = await repo._build_count_query({"file_size": "not-a-number"})
        assert params.get("param_1") == "not-a-number"

    @pytest.mark.asyncio
    async def test_unharmonized_list_in_build_count_query(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query(
            {"metadata.unharmonized.dcc_file_name": ["a.bam", "b.bam"]}
        )
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher
        assert ["a.bam", "b.bam"] in params.values()


@pytest.mark.unit
class TestGetFilesFilterEdgeCases:
    """get_files() filter parsing and query branches."""

    @pytest.mark.asyncio
    async def test_whitespace_only_depositions_uses_simple_list_pattern(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"depositions": " || "}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        assert "MATCH (st:study)" not in cypher.split("SKIP")[0]

    @pytest.mark.asyncio
    async def test_empty_md5sum_does_not_add_checksum_where(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"md5sum": "||"}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        assert "checksum_value" not in cypher

    @pytest.mark.asyncio
    async def test_file_size_string_coerced_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_size": "'1024'"}, offset=0, limit=5)
        params = session.run.call_args[0][1]
        assert params.get("param_1") == 1024

    @pytest.mark.asyncio
    async def test_file_size_scalar_filter_in_cypher(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_size": 5000}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        assert "sf.file_size =" in cypher

    @pytest.mark.asyncio
    async def test_multiple_md5sums_use_in_clause_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"md5sum": "aaa||bbb"}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "sf.md5sum IN" in cypher
        assert ["aaa", "bbb"] in params.values()

    @pytest.mark.asyncio
    async def test_unharmonized_scalar_equals_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_file_name": "X.BAM"},
            offset=0,
            limit=5,
        )
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher
        assert params["param_1"] == ["x.bam"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "query_value, expected",
        [
            # Trailing space: the response shows the trimmed name, so the filter trims too.
            ("x.bam ", ["x.bam"]),
            # || means any of, as for dcc_data_category; blanks around || are dropped.
            ("A.bam||b.BAM", ["a.bam", "b.bam"]),
            (" a.bam || b.bam ||", ["a.bam", "b.bam"]),
        ],
    )
    async def test_unharmonized_file_name_trims_and_splits_values(self, query_value, expected):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_file_name": query_value},
            offset=0,
            limit=5,
        )
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        assert "toLower(trim(toString(sf.file_name))) IN $param_1" in cypher
        assert params["param_1"] == expected

    @pytest.mark.asyncio
    async def test_unharmonized_blank_file_name_matches_nothing(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_file_name": " || "},
            offset=0,
            limit=5,
        )
        cypher = session.run.call_args[0][0]
        assert "sf.file_name" not in cypher
        assert "false" in cypher

    @pytest.mark.asyncio
    async def test_file_size_list_filter_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_size": [100, 200]}, offset=0, limit=5)
        cypher = session.run.call_args[0][0]
        assert "sf.file_size IN" in cypher

    @pytest.mark.asyncio
    async def test_file_size_invalid_string_stays_string_in_get_files(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files({"file_size": "nope"}, offset=0, limit=5)
        params = session.run.call_args[0][1]
        assert params.get("param_1") == "nope"


@pytest.mark.unit
class TestGetFilesRetry:
    """get_files() empty-result and error retry paths."""

    def _file_row(self):
        return {
            "sf": {
                "guid": "f1.bam",
                "file_type": "BAM",
                "file_name": "f1.bam",
                "md5sum": "abc",
            },
            "samples": [{"sample_id": "S1"}],
            "st": {"study_id": "phs002431"},
        }

    def _async_result_from_rows(self, rows: list):
        async def gen():
            for row in rows:
                yield row

        mock = AsyncMock()
        mock.__aiter__ = Mock(return_value=gen())
        mock.consume = AsyncMock()
        return mock

    @pytest.mark.asyncio
    async def test_retries_when_first_query_returns_no_rows(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            side_effect=[
                self._async_result_from_rows([]),
                self._async_result_from_rows([self._file_row()]),
            ]
        )

        with patch("app.repositories.file.asyncio.sleep", new=AsyncMock()):
            files = await repo.get_files({}, offset=0, limit=10)

        assert len(files) == 1
        assert files[0].id["name"] == "f1.bam"
        assert session.run.call_count == 2

    @pytest.mark.asyncio
    async def test_retries_after_session_error_then_succeeds(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            side_effect=[
                RuntimeError("transient"),
                self._async_result_from_rows([self._file_row()]),
            ]
        )

        with patch("app.repositories.file.asyncio.sleep", new=AsyncMock()):
            files = await repo.get_files({}, offset=0, limit=10)

        assert len(files) == 1
        assert session.run.call_count == 2

    @pytest.mark.asyncio
    async def test_raises_after_max_retries_on_persistent_error(self):
        repo, session = make_repo()
        session.run = AsyncMock(side_effect=RuntimeError("persistent"))

        with patch("app.repositories.file.asyncio.sleep", new=AsyncMock()):
            with pytest.raises(RuntimeError, match="persistent"):
                await repo.get_files({}, offset=0, limit=10)

        assert session.run.call_count == 3



@pytest.mark.unit
class TestCountFilesByFieldNoFilters:
    """count_files_by_field() with no file-level filters (simple pattern)."""

    @pytest.mark.asyncio
    async def test_type_count_no_filters_uses_simple_pattern(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values(
                [{"value": "fastq", "count": 3}, {"value": None, "count": 2}]
            )
        )

        result = await repo.count_files_by_field("type", {})

        assert result["total"] == 5
        assert result["missing"] == 2
        assert result["values"] == [{"value": "FASTQ", "count": 3}]
        assert session.run.call_count == 1
        cypher = session.run.call_args_list[0][0][0]
        assert f"MATCH (sf:{repo.config.node_label})-[:{repo.config.rel_name}]->(sa:sample)" in cypher
        assert "RETURN CASE WHEN field_val IS NULL THEN null ELSE toString(field_val) END as value" in cypher
        # No separate mappable IN filter on the single-pass query
        assert "toLower(sf.file_type) IN $param_" not in cypher

    @pytest.mark.asyncio
    async def test_type_count_no_filters_retries_on_empty_totals(self):
        repo, session = make_repo()
        empty = _count_field_mock_values([])
        success = _count_field_mock_values([{"value": "bam", "count": 2}])
        session.run = AsyncMock(side_effect=[empty, success])

        with patch("app.repositories.file.asyncio.sleep", new=AsyncMock()):
            result = await repo.count_files_by_field("type", {})

        assert result["total"] == 2
        assert session.run.call_count == 2

    @pytest.mark.asyncio
    async def test_type_count_with_list_filter_on_db_field(self):
        repo, session = make_repo()
        session.run = AsyncMock(
            return_value=_count_field_mock_values([{"value": "BAM", "count": 1}])
        )

        await repo.count_files_by_field("type", {"md5sum": ["hash1", "hash2"]})

        cypher = session.run.call_args_list[0][0][0]
        assert "sf.md5sum IN" in cypher


@pytest.mark.unit
class TestCountFilesByDepositionsFilters:
    """_count_files_by_depositions filter building."""

    @pytest.mark.asyncio
    async def test_scalar_unharmonized_filter_on_depositions_count(self):
        repo, session = make_repo()
        total = AsyncMock()
        total.__aiter__.return_value = [{"total": 1}]
        missing = AsyncMock()
        missing.__aiter__.return_value = [{"missing": 0}]
        values = AsyncMock()
        values.__aiter__.return_value = [{"value": "phs001", "count": 1}]
        session.run = AsyncMock(side_effect=[total, missing, values])

        await repo._count_files_by_depositions(
            {"metadata.unharmonized.dcc_file_name": "x.bam"}
        )

        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "toLower(trim(toString(sf.file_name))) IN" in cypher
        assert params["param_1"] == ["x.bam"]

    @pytest.mark.asyncio
    async def test_scalar_file_field_filter_on_depositions_count(self):
        repo, session = make_repo()
        total = AsyncMock()
        total.__aiter__.return_value = [{"total": 2}]
        missing = AsyncMock()
        missing.__aiter__.return_value = [{"missing": 0}]
        values = AsyncMock()
        values.__aiter__.return_value = [{"value": "phs002431", "count": 2}]
        session.run = AsyncMock(side_effect=[total, missing, values])

        await repo._count_files_by_depositions({"file_type": "BAM"})

        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "toLower(sf.file_type) IN" in cypher
        assert params["param_1"] == ["bam", "ubam"]

    @pytest.mark.asyncio
    async def test_depositions_count_bai_filter_reverse_maps_aliases(self):
        repo, session = make_repo()
        total = AsyncMock()
        total.__aiter__.return_value = [{"total": 2}]
        missing = AsyncMock()
        missing.__aiter__.return_value = [{"missing": 0}]
        values = AsyncMock()
        values.__aiter__.return_value = [{"value": "phs002431", "count": 2}]
        session.run = AsyncMock(side_effect=[total, missing, values])

        await repo._count_files_by_depositions({"file_type": "BAI"})

        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "toLower(sf.file_type) IN" in cypher
        assert set(params["param_1"]) == {"bai", "bam_index"}

    @pytest.mark.asyncio
    async def test_depositions_count_rejects_null_type_filter(self):
        repo, session = make_repo()
        session.run = AsyncMock()

        for bad in ("null", "Parquet"):
            result = await repo._count_files_by_depositions({"file_type": bad})
            assert result == {"total": 0, "missing": 0, "values": []}
        session.run.assert_not_called()

    @pytest.mark.asyncio
    async def test_list_file_field_filter_on_depositions_count(self):
        repo, session = make_repo()
        total = AsyncMock()
        total.__aiter__.return_value = [{"total": 1}]
        missing = AsyncMock()
        missing.__aiter__.return_value = [{"missing": 0}]
        values = AsyncMock()
        values.__aiter__.return_value = [{"value": "phs001", "count": 1}]
        session.run = AsyncMock(side_effect=[total, missing, values])

        await repo._count_files_by_depositions({"md5sum": ["a", "b"]})

        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "sf.md5sum IN" in cypher
        assert params["param_1"] == ["a", "b"]

    @pytest.mark.asyncio
    async def test_scalar_non_type_filter_on_depositions_count(self):
        repo, session = make_repo()
        total = AsyncMock()
        total.__aiter__.return_value = [{"total": 1}]
        missing = AsyncMock()
        missing.__aiter__.return_value = [{"missing": 0}]
        values = AsyncMock()
        values.__aiter__.return_value = [{"value": "phs001", "count": 1}]
        session.run = AsyncMock(side_effect=[total, missing, values])

        await repo._count_files_by_depositions({"file_size": 4096})

        cypher = session.run.call_args_list[0][0][0]
        params = session.run.call_args_list[0][0][1]
        assert "sf.file_size =" in cypher
        assert params["param_1"] == 4096


@pytest.mark.unit
class TestFileRepositoryHelpers:
    def test_map_file_type_to_enum_empty_string_returns_none(self):
        repo, _ = make_repo()
        assert repo._map_file_type_to_enum("   ") is None
        assert repo._map_file_type_to_enum(None) is None


def _category_predicate(cypher: str) -> str:
    """The shared data_category predicate, including its valueType guard.

    ``)`` also closes ``valueType(...)`` and ``toLower(trim(toString(dc)))``, so the
    predicate ends at the ``)`` after ``WHERE toLower(trim(toString(dc))) IN $param``.
    """
    start = cypher.index("ANY(dc IN CASE")
    marker = "WHERE toLower(trim(toString(dc))) IN $"
    at = cypher.index(marker, start)
    end = cypher.index(")", at + len(marker)) + 1
    return cypher[start:end]


def _assert_consent_before_cell_line(cypher: str) -> None:
    """Consent study list is the first coalesce argument; cell_line is the fallback."""
    import re

    pairs = re.findall(
        r"coalesce\((st\d+)_list\[0\], (st\d+)_list\[0\]\)",
        cypher,
    )
    assert pairs, cypher
    for preferred, fallback in pairs:
        preferred_at = cypher.index(f"({preferred}:study)")
        fallback_at = cypher.index(f"({fallback}:study)")
        assert preferred_at < fallback_at
        assert "consent_group" in cypher[preferred_at - 220 : preferred_at]
        assert "cell_line" in cypher[fallback_at - 160 : fallback_at]


@pytest.mark.unit
class TestDataCategoryFilter:
    @pytest.mark.asyncio
    async def test_element_match_is_parameterized(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_data_category": "Clinical"},
            offset=0,
            limit=10,
        )
        cypher = session.run.call_args[0][0]
        params = session.run.call_args[0][1]
        predicate = _category_predicate(cypher)
        assert (
            "ANY(dc IN CASE WHEN valueType(sf.data_category) = 'LIST' "
            "THEN sf.data_category ELSE [coalesce(sf.data_category, '')] END "
            "WHERE toLower(trim(toString(dc))) IN $param_1)"
        ) == predicate
        # "st." would make get_files treat this as a study condition.
        assert "st." not in predicate
        assert params["param_1"] == ["clinical"]
        assert "Clinical" not in cypher
        # The predicate stays on the file, ahead of the study traversal.
        assert cypher.index(predicate) < cypher.index("OPTIONAL MATCH")

    @pytest.mark.asyncio
    async def test_or_splits_on_double_pipe(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_data_category": "Sequencing||Clinical"},
            offset=0,
            limit=10,
        )
        params = session.run.call_args[0][1]
        assert params["param_1"] == ["sequencing", "clinical"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("blank", ["", "   ", "||", " || "])
    async def test_blank_data_category_matches_nothing(self, blank):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        filters = {"metadata.unharmonized.dcc_data_category": blank}
        await repo.get_files(filters, offset=0, limit=10)
        list_cypher = session.run.call_args[0][0]
        assert " WHERE false" in list_cypher
        assert "data_category" not in list_cypher

        counted, _ = make_repo()
        count_cypher, _ = await counted._build_count_query(filters)
        assert " WHERE false" in count_cypher
        assert "data_category" not in count_cypher

    @pytest.mark.asyncio
    async def test_blank_data_category_with_depositions_stays_on_the_file(self):
        """A blank category plus depositions must not fall through to the study-only pattern."""
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        filters = {
            "metadata.unharmonized.dcc_data_category": " || ",
            "depositions": "phs002431",
        }
        await repo.get_files(filters, offset=0, limit=10)
        list_cypher = session.run.call_args[0][0]
        assert " WHERE false" in list_cypher
        assert "data_category" not in list_cypher
        assert list_cypher.index("WHERE false") < list_cypher.index("OPTIONAL MATCH")
        rel = repo.config.rel_name
        assert f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:participant)" in list_cypher
        _assert_consent_before_cell_line(list_cypher)

        counted, _ = make_repo()
        count_cypher, _ = await counted._build_count_query(filters)
        # data_category counts stream with EXISTS; the blank predicate is WHERE false.
        assert " WHERE false" in count_cypher
        assert "data_category" not in count_cypher
        assert count_cypher.index("WHERE false") < count_cypher.index("EXISTS {")
        # Consent path is checked before the cell_line fallback.
        rel = counted.config.rel_name
        consent = f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:participant)"
        cell_line = f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:cell_line)"
        assert count_cypher.index(consent) < count_cypher.index(cell_line)

    @pytest.mark.asyncio
    async def test_response_study_paths_start_at_the_file(self):
        """Cell-line fallback must not rebind a sample variable dropped by WITH."""
        cases = [{}, {"file_type": "BAM"}, {"file_type": "BAM", "depositions": "phs002431"}]
        for filters in cases:
            repo, session = make_repo()
            session.run = AsyncMock(return_value=_empty_async_result())
            await repo.get_files(filters, offset=0, limit=10)
            cypher = session.run.call_args[0][0]
            rel = repo.config.rel_name
            from_file = f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:cell_line)"
            consent_from_file = (
                f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:participant)"
            )
            assert from_file in cypher
            assert consent_from_file in cypher
            assert "(sa2)-[:of_sample]->(:cell_line)" not in cypher
            assert "(sa3)-[:of_sample]->(:cell_line)" not in cypher
            assert "(sa4)-[:of_sample]->(:cell_line)" not in cypher
            _assert_consent_before_cell_line(cypher)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "filters",
        [{}, {"depositions": "phs002431"}, {"file_type": "BAM"}],
    )
    async def test_list_and_count_use_the_same_predicate(self, filters):
        listed, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        combined = {**filters, "metadata.unharmonized.dcc_data_category": "Clinical"}
        await listed.get_files(combined, offset=0, limit=10)
        list_cypher = session.run.call_args[0][0]

        counted, _ = make_repo()
        count_cypher, _ = await counted._build_count_query(combined)
        predicate = _category_predicate(list_cypher)
        assert predicate == _category_predicate(count_cypher)
        assert "st." not in predicate
        assert "valueType(sf.data_category) = 'LIST'" in predicate


@pytest.mark.unit
class TestDataCategoryCountForm:
    """data_category counts stream with EXISTS; file_type-only counts keep the collect form."""

    @pytest.mark.asyncio
    async def test_category_only_count_streams(self):
        repo, _ = make_repo()
        cypher, _ = await repo._build_count_query(
            {"metadata.unharmonized.dcc_data_category": "Sequencing"}
        )
        assert "RETURN count(sf) AS total_count" in cypher
        assert "count(DISTINCT sf)" not in cypher
        assert "collect(" not in cypher
        assert "EXISTS {" in cypher
        assert "st.study_id" not in cypher

    @pytest.mark.asyncio
    async def test_category_with_single_deposition_streams_on_study(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query(
            {"metadata.unharmonized.dcc_data_category": "Sequencing", "depositions": "phs002517"}
        )
        assert "RETURN count(sf) AS total_count" in cypher
        assert "collect(" not in cypher
        assert "st.study_id = $" in cypher
        assert "phs002517" in params.values()

    @pytest.mark.asyncio
    async def test_category_with_multiple_depositions_uses_in(self):
        repo, _ = make_repo()
        cypher, params = await repo._build_count_query(
            {"metadata.unharmonized.dcc_data_category": "Sequencing", "depositions": "phs001 || phs002"}
        )
        assert "RETURN count(sf) AS total_count" in cypher
        assert "st.study_id IN $" in cypher
        assert ["phs001", "phs002"] in list(params.values())

    @pytest.mark.asyncio
    async def test_category_with_file_type_streams(self):
        repo, _ = make_repo()
        cypher, _ = await repo._build_count_query(
            {"metadata.unharmonized.dcc_data_category": "Sequencing", "file_type": "BAM"}
        )
        assert "RETURN count(sf) AS total_count" in cypher
        assert "toLower(sf.file_type) IN $" in cypher
        assert "collect(" not in cypher

    @pytest.mark.asyncio
    async def test_category_count_guards_both_study_paths(self):
        repo, _ = make_repo()
        cypher, _ = await repo._build_count_query(
            {"metadata.unharmonized.dcc_data_category": "Sequencing"}
        )
        rel = repo.config.rel_name
        consent = f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:participant)"
        cell_line = f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:cell_line)"
        assert consent in cypher and cell_line in cypher
        assert cypher.index(consent) < cypher.index(cell_line)

    @pytest.mark.asyncio
    async def test_file_type_count_keeps_collect_form(self):
        repo, _ = make_repo()
        cypher, _ = await repo._build_count_query({"file_type": "BAM"})
        assert "RETURN count(DISTINCT sf)" in cypher
        assert "collect(" in cypher

    @pytest.mark.asyncio
    async def test_file_type_with_depositions_keeps_collect_form(self):
        repo, _ = make_repo()
        cypher, _ = await repo._build_count_query(
            {"file_type": "BAM", "depositions": "phs002431"}
        )
        assert "RETURN count(DISTINCT sf)" in cypher
        assert "collect(" in cypher


@pytest.mark.unit
class TestCategoryDepositionListForm:
    """data_category + depositions filters with EXISTS before pagination. The page fetch stays."""

    @pytest.mark.asyncio
    async def test_category_and_depositions_filters_with_exists(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"metadata.unharmonized.dcc_data_category": "Sequencing", "depositions": "phs002517"},
            offset=0,
            limit=20,
        )
        cypher = session.run.call_args[0][0]
        rel = repo.config.rel_name
        consent = (
            f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:participant)"
            "-[:of_participant]->(:consent_group)-[:of_consent_group]->(st:study) "
            "WHERE st.study_id = $param_"
        )
        cell_line = (
            f"(sf)-[:{rel}]->(:sample)-[:of_sample]->(:cell_line)"
            "-[:of_cell_line]->(st:study) WHERE st.study_id = $param_"
        )
        assert consent in cypher
        assert cell_line in cypher
        # The guard is the filter stage, ahead of pagination. The page fetch still coalesces.
        assert cypher.index("EXISTS {") < cypher.index("WITH DISTINCT sf.guid")
        assert "st2_list" not in cypher
        assert "coalesce(st3_list[0], st4_list[0])" in cypher
        assert "SKIP $offset" in cypher

    @pytest.mark.asyncio
    async def test_category_and_several_depositions_use_in(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {
                "metadata.unharmonized.dcc_data_category": "Sequencing",
                "depositions": "phs002517 || phs002790",
            },
            offset=0,
            limit=10,
        )
        cypher = session.run.call_args[0][0]
        assert cypher.count("WHERE st.study_id IN $") >= 2
        assert "st2_list" not in cypher

    @pytest.mark.asyncio
    async def test_file_type_and_depositions_keeps_collect_form(self):
        repo, session = make_repo()
        session.run = AsyncMock(return_value=_empty_async_result())
        await repo.get_files(
            {"file_type": "BAM", "depositions": "phs002517"},
            offset=0,
            limit=20,
        )
        cypher = session.run.call_args[0][0]
        assert "collect(DISTINCT st2)" in cypher
        assert "EXISTS {" not in cypher
