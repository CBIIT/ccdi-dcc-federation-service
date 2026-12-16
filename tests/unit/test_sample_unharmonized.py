"""Sample unharmonized entry builder (FEDERATION-768)."""

import json
import logging

import pytest

from app.core import sample_unharmonized
from app.core.sample_unharmonized import (
    build_sample_unharmonized_entry,
    clear_sample_unharmonized_cache,
    is_sample_attrs_passthrough,
    sample_attrs_passthrough_keys,
)

BASE = "https://clinicalcommons.ccdi.cancer.gov"


@pytest.fixture(autouse=True)
def _clear_cache():
    clear_sample_unharmonized_cache()
    yield
    clear_sample_unharmonized_cache()


def _use_config(monkeypatch, tmp_path, data):
    path = tmp_path / "attrs.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setattr(sample_unharmonized, "_CONFIG_PATH", path)
    clear_sample_unharmonized_cache()


def test_transformed_value_builds_entry_with_raw_url():
    assert build_sample_unharmonized_entry(
        "specimen_molecular_analyte_type", "Circulating cell-free DNA", "DNA"
    ) == {
        "value": "Circulating cell-free DNA",
        "details": {
            "method": "Mapped",
            "harmonizer": "DomainExpert",
            "url": (
                f"{BASE}/exploreFiles?"
                "library_source_molecule=Circulating%20cell-free%20DNA"
            ),
        },
    }


def test_filled_file_url_is_rebuilt_with_raw_value():
    # file has ...disease_phase=Prior+Primary; link still uses the raw DB spelling.
    entry = build_sample_unharmonized_entry("disease_phase", "Prior Primary", "Unknown")
    assert entry["details"]["url"] == (
        f"{BASE}/exploreParticipants?disease_phase=Prior%20Primary"
    )


def test_url_encodes_spaces_as_percent20():
    entry = build_sample_unharmonized_entry(
        "library_selection_method", "PolyA", "Poly-A Enriched Genomic Library"
    )
    assert entry["details"]["url"] == (
        f"{BASE}/exploreFiles?library_selection=PolyA"
    )


def test_attrs_passthrough_still_emits_entry():
    # Attrs membership alone is enough (Restriction Digest / Fixation / …).
    entry = build_sample_unharmonized_entry(
        "library_selection_method",
        "Restriction Digest",
        "Restriction Digest",
    )
    assert entry is not None
    assert entry["value"] == "Restriction Digest"
    assert entry["details"]["harmonizer"] == "diagnosis_classification_system"
    assert "method" not in entry["details"]
    assert entry["details"]["url"].endswith("library_selection=Restriction%20Digest")

    fixation = build_sample_unharmonized_entry(
        "preservation_method", "Fixation", "Fixation"
    )
    assert fixation == {
        "value": "Fixation",
        "details": {"method": "Mapped", "harmonizer": "DomainExpert"},
    }


def test_sample_attrs_passthrough_keys_exclude_mapped_attrs():
    # Unchanged attrs keys are aggregate-exclusions; mapped attrs keys are not.
    selection = sample_attrs_passthrough_keys("library_selection_method")
    assert "Restriction Digest" in selection
    assert "cDNA Oligo dT" in selection
    assert "Random PCR" not in selection  # harmonized library_selection_method value
    assert "PolyA" not in selection  # maps → Poly-A Enriched Genomic Library

    assert "Fixation" in sample_attrs_passthrough_keys("preservation_method")
    assert sample_attrs_passthrough_keys("library_source_material") == ()


def test_is_rejected_harmonized_filter_value():
    from app.core.field_mappings import is_database_only_value
    from app.core.sample_unharmonized import is_rejected_harmonized_filter_value

    assert is_rejected_harmonized_filter_value(
        "library_selection_method", "Restriction Digest", is_database_only_value
    )
    assert is_rejected_harmonized_filter_value(
        "library_strategy", "scRNA-Seq", is_database_only_value
    )
    assert is_rejected_harmonized_filter_value(
        "preservation_method", "Fixation", is_database_only_value
    )
    assert is_rejected_harmonized_filter_value(
        "preservation_method", "Cytospin Slide", is_database_only_value
    )
    assert not is_rejected_harmonized_filter_value(
        "library_selection_method", "Hybrid Selection", is_database_only_value
    )
    assert not is_rejected_harmonized_filter_value(
        "preservation_method", "Unknown", is_database_only_value
    )
    assert is_rejected_harmonized_filter_value(
        "disease_phase", "anything", lambda _field, _value: True
    )


def test_is_sample_attrs_passthrough():
    assert is_sample_attrs_passthrough(
        "library_selection_method", "Restriction Digest"
    )
    assert is_sample_attrs_passthrough(
        "library_selection_method", " Restriction Digest "
    )
    assert not is_sample_attrs_passthrough(
        "library_selection_method", "Hybrid Selection"
    )
    assert not is_sample_attrs_passthrough("library_selection_method", None)
    assert not is_sample_attrs_passthrough("library_selection_method", 1)


def test_transformed_not_in_attrs_emits_default_mapped():
    assert build_sample_unharmonized_entry(
        "library_strategy", "ATAC-seq", "ATAC-Seq"
    ) == {"value": "ATAC-seq", "details": {"method": "Mapped"}}


def test_empty_file_url_gives_entry_without_url():
    assert build_sample_unharmonized_entry(
        "preservation_method", "Cytospin Slide", "Unknown"
    ) == {
        "value": "Cytospin Slide",
        "details": {"method": "Mapped", "harmonizer": "DomainExpert"},
    }


def test_null_method_is_omitted():
    entry = build_sample_unharmonized_entry(
        "library_strategy", "Archer Fusion", "Other"
    )
    assert entry["details"] == {
        "harmonizer": "DomainExpert",
        "url": f"{BASE}/exploreFiles?library_strategy=Archer%20Fusion",
    }


def test_null_harmonized_value_still_uses_raw_in_url():
    # cDNA maps to null; URL still fills with the raw DB value.
    assert build_sample_unharmonized_entry("library_selection_method", "cDNA", None) == {
        "value": "cDNA",
        "details": {
            "harmonizer": "diagnosis_classification_system",
            "url": f"{BASE}/exploreFiles?library_selection=cDNA",
        },
    }


def test_gate_rejects():
    # Not in attrs + no transform → silent.
    assert (
        build_sample_unharmonized_entry(
            "library_selection_method", "Totally Unknown PV", "Totally Unknown PV"
        )
        is None
    )
    assert build_sample_unharmonized_entry("diagnosis_category", "Gliomas", "x") is None
    assert build_sample_unharmonized_entry("disease_phase", None, "Unknown") is None
    assert (
        build_sample_unharmonized_entry("disease_phase", ["Prior Primary"], "Unknown")
        is None
    )


def test_transform_not_in_attrs_still_emits():
    assert build_sample_unharmonized_entry(
        "disease_phase", "Not In File", "Unknown"
    ) == {"value": "Not In File", "details": {"method": "Mapped"}}
    assert build_sample_unharmonized_entry(
        "library_selection_method", "polya", "x"
    ) == {"value": "polya", "details": {"method": "Mapped"}}


def test_raw_value_is_stripped_before_match():
    assert (
        build_sample_unharmonized_entry("disease_phase", " Prior Primary ", "Unknown")[
            "value"
        ]
        == "Prior Primary"
    )


def test_whitespace_strip_then_attrs_match_emits():
    # Leading/trailing spaces are stripped before the attrs key match.
    entry = build_sample_unharmonized_entry(
        "preservation_method", "Fixation ", "Fixation"
    )
    assert entry is not None
    assert entry["value"] == "Fixation"


def test_case_only_mapping_counts_as_transformation():
    # CZ 2026-11-09: an explicit field_mappings rule counts even when only case changes.
    entry = build_sample_unharmonized_entry(
        "library_selection_method", "Not Applicable", "Not applicable"
    )
    assert entry is not None
    assert entry["details"]["url"].endswith("library_selection=Not%20Applicable")


def test_placeholders_and_optional_keys(monkeypatch, tmp_path):
    _use_config(
        monkeypatch,
        tmp_path,
        {
            "disease_phase": {
                "A": {
                    "value": "A",
                    "details": {"method": "string", "harmonizer": "", "url": "string"},
                    "comment": "c",
                    "owned": True,
                },
                "B": {
                    "value": "B",
                    "details": {"method": "string", "harmonizer": "", "url": "string"},
                    "comment": "string",
                    "owned": "yes",
                },
            }
        },
    )
    assert build_sample_unharmonized_entry("disease_phase", "A", "Unknown") == {
        "value": "A",
        "comment": "c",
        "owned": True,
    }
    assert build_sample_unharmonized_entry("disease_phase", "B", "Unknown") == {
        "value": "B"
    }


def test_non_object_level1_field_is_skipped_with_warning(monkeypatch, tmp_path, caplog):
    _use_config(
        monkeypatch,
        tmp_path,
        {"disease_phase": ["not", "an", "object"], "library_strategy": {}},
    )
    with caplog.at_level(logging.WARNING):
        assert (
            build_sample_unharmonized_entry("disease_phase", "Prior Primary", "Unknown")
            is None
        )
    assert any("disease_phase" in record.message for record in caplog.records)


def test_url_without_equals_warns_once(monkeypatch, tmp_path, caplog):
    _use_config(
        monkeypatch,
        tmp_path,
        {
            "disease_phase": {
                "Prior Primary": {
                    "value": "Prior Primary",
                    "details": {"url": "https://example.org/page"},
                },
                "Synchronous": {
                    "value": "Synchronous",
                    "details": {"url": "https://example.org/page"},
                },
            }
        },
    )
    with caplog.at_level(logging.WARNING):
        first = build_sample_unharmonized_entry(
            "disease_phase", "Prior Primary", "Unknown"
        )
        second = build_sample_unharmonized_entry(
            "disease_phase", "Synchronous", "Unknown"
        )
    assert first["details"]["url"] == "https://example.org/page"
    assert second["details"]["url"] == "https://example.org/page"
    warnings = [
        record.message
        for record in caplog.records
        if "https://example.org/page" in record.message
    ]
    assert len(warnings) == 1


def test_url_without_equals_passes_through_with_warning(monkeypatch, tmp_path, caplog):
    _use_config(
        monkeypatch,
        tmp_path,
        {
            "disease_phase": {
                "Prior Primary": {
                    "value": "Prior Primary",
                    "details": {"url": "https://example.org/page"},
                }
            }
        },
    )
    with caplog.at_level(logging.WARNING):
        entry = build_sample_unharmonized_entry(
            "disease_phase", "Prior Primary", "Unknown"
        )
    assert entry["details"]["url"] == "https://example.org/page"
    assert any(
        "https://example.org/page" in record.message for record in caplog.records
    )


def test_missing_file_warns_but_transform_still_emits(monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(sample_unharmonized, "_CONFIG_PATH", tmp_path / "missing.json")
    clear_sample_unharmonized_cache()
    with caplog.at_level(logging.WARNING):
        assert build_sample_unharmonized_entry(
            "disease_phase", "Prior Primary", "Unknown"
        ) == {"value": "Prior Primary", "details": {"method": "Mapped"}}
    assert caplog.records


def test_malformed_json_warns_but_transform_still_emits(monkeypatch, tmp_path, caplog):
    path = tmp_path / "attrs.json"
    path.write_text("{not json", encoding="utf-8")
    monkeypatch.setattr(sample_unharmonized, "_CONFIG_PATH", path)
    clear_sample_unharmonized_cache()
    with caplog.at_level(logging.WARNING):
        assert build_sample_unharmonized_entry(
            "disease_phase", "Prior Primary", "Unknown"
        ) == {"value": "Prior Primary", "details": {"method": "Mapped"}}
    assert caplog.records


def test_top_level_list_warns_but_transform_still_emits(monkeypatch, tmp_path, caplog):
    path = tmp_path / "attrs.json"
    path.write_text("[]", encoding="utf-8")
    monkeypatch.setattr(sample_unharmonized, "_CONFIG_PATH", path)
    clear_sample_unharmonized_cache()
    with caplog.at_level(logging.WARNING):
        assert build_sample_unharmonized_entry(
            "disease_phase", "Prior Primary", "Unknown"
        ) == {"value": "Prior Primary", "details": {"method": "Mapped"}}
    assert caplog.records


def test_non_object_entry_is_skipped_others_work(monkeypatch, tmp_path, caplog):
    _use_config(
        monkeypatch,
        tmp_path,
        {
            "disease_phase": {
                "A": "bad",
                "B": {"value": "B", "details": {"harmonizer": "H"}},
            }
        },
    )
    with caplog.at_level(logging.WARNING):
        assert build_sample_unharmonized_entry("disease_phase", "A", "Unknown") is None
        entry = build_sample_unharmonized_entry("disease_phase", "B", "Unknown")
    assert entry == {"value": "B", "details": {"harmonizer": "H"}}
    assert any("A" in record.message for record in caplog.records)


def test_unknown_level1_key_is_ignored_with_warning(monkeypatch, tmp_path, caplog):
    _use_config(
        monkeypatch,
        tmp_path,
        {
            "diagnosis_category": {"Gliomas": {"value": "Gliomas"}},
            "disease_phase": {
                "Prior Primary": {
                    "value": "Prior Primary",
                    "details": {"harmonizer": "H"},
                }
            },
        },
    )
    with caplog.at_level(logging.WARNING):
        entry = build_sample_unharmonized_entry(
            "disease_phase", "Prior Primary", "Unknown"
        )
    assert entry == {"value": "Prior Primary", "details": {"harmonizer": "H"}}
    assert any("diagnosis_category" in record.message for record in caplog.records)
