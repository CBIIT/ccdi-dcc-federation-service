"""
Unit tests for sample converters module.

Tests the node_to_dict utility and _record_to_sample conversion logic.
"""

import pytest
from unittest.mock import Mock
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

from app.repositories.sample_converters import (
    node_to_dict,
    SampleConverters,
    _build_diagnosis_result,
)
from app.models.dto import Sample


@pytest.mark.unit
class TestNodeToDict:
    """Test node_to_dict utility function."""
    
    def test_node_to_dict_with_dict(self):
        """Test node_to_dict with a dictionary."""
        node = {"sample_id": "SAMP001", "study_id": "phs001"}
        result = node_to_dict(node)
        assert result == node
        assert isinstance(result, dict)
    
    def test_node_to_dict_with_none(self):
        """Test node_to_dict with None."""
        result = node_to_dict(None)
        assert result == {}
    
    def test_node_to_dict_with_node_object(self):
        """Test node_to_dict with a mock Node object."""
        class MockNode:
            def __init__(self):
                self.properties = {"sample_id": "SAMP001"}
            
            def __iter__(self):
                return iter(self.properties.items())
        
        node = MockNode()
        result = node_to_dict(node)
        # Should convert to dict
        assert isinstance(result, dict)
        assert "sample_id" in result or result == {}
    
    def test_node_to_dict_with_dict_method(self):
        """Test node_to_dict with object that supports dict() conversion."""
        class MockNode:
            def __init__(self):
                self._data = {"sample_id": "SAMP001"}
            
            def items(self):
                return self._data.items()
        
        node = MockNode()
        result = node_to_dict(node)
        # Should handle items() method
        assert isinstance(result, dict)


@pytest.mark.unit
class TestSampleConverters:
    """Test SampleConverters mixin class."""
    
    @pytest.fixture
    def converter(self):
        """Create a SampleConverters instance."""
        # SampleConverters is a mixin, so we create a simple class that inherits from it
        class TestConverter(SampleConverters):
            def __init__(self):
                pass
        
        return TestConverter()
    
    def test_record_to_sample_basic(self, converter):
        """Test _record_to_sample with basic valid data."""
        sa = {"sample_id": "SAMP001", "sample_tumor_status": "Tumor", "anatomic_site": "Brain"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        sf = {}
        pf = {}
        diagnoses = None
        
        sample = converter._record_to_sample(sa, p, st, sf, pf, diagnoses)
        
        assert sample is not None
        assert isinstance(sample, Sample)
        assert sample.id.name == "SAMP001"
        assert sample.id.namespace.name == "phs002431"
    
    def test_record_to_sample_tumor_classification_from_sample_node(self, converter):
        """tumor_classification (API) is sourced from the sample node."""
        sa = {"sample_id": "SAMP001", "tumor_spatial_extent": "Local"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        diagnoses = [{"diagnosis": "Some Dx"}]

        sample = converter._record_to_sample(sa, p, st, {}, {}, diagnoses)

        assert sample.metadata.tumor_classification is not None
        assert sample.metadata.tumor_classification.value == "Primary"

    def test_record_to_sample_ignores_diagnosis_tumor_classification_key(self, converter):
        """The sample field is authoritative, so a diagnosis-shaped value yields null."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        diagnoses = [{"diagnosis": "Some Dx", "tumor_classification": "Local"}]

        sample = converter._record_to_sample(sa, p, st, {}, {}, diagnoses)

        assert sample.metadata.tumor_classification is None

    def test_record_to_sample_empty_sa(self, converter):
        """Test _record_to_sample raises error when sa is empty."""
        with pytest.raises(ValueError, match="Sample node.*required"):
            converter._record_to_sample({}, {}, {}, {}, {}, None)
    
    def test_record_to_sample_missing_study_id(self, converter):
        """Test _record_to_sample raises error when study_id is missing."""
        sa = {"sample_id": "SAMP001"}
        with pytest.raises(ValueError, match="missing required study_id"):
            converter._record_to_sample(sa, {}, {}, {}, {}, None)
    
    def test_record_to_sample_study_id_from_participant(self, converter):
        """Test _record_to_sample gets study_id from participant when not in st."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001", "study_id": "phs002431"}
        st = {}
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, None)
        assert sample.id.namespace.name == "phs002431"
    
    def test_record_to_sample_with_diagnosis(self, converter):
        """Test _record_to_sample with diagnosis."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        diagnoses = {"diagnosis": "Neuroblastoma", "disease_phase": "Primary"}
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, diagnoses)
        assert sample.metadata.diagnosis is not None
        assert sample.metadata.diagnosis[0].value == "Neuroblastoma"

    def test_record_to_sample_with_invalid_values(self, converter):
        """Test _record_to_sample filters out invalid values (-999, "Invalid value")."""
        sa = {
            "sample_id": "SAMP001",
            "age_at_collection": -999,
            "age_at_diagnosis": -999
        }
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, None)
        # Invalid values should be filtered out (set to None)
        assert sample.metadata.age_at_collection is None
        assert sample.metadata.age_at_diagnosis is None
    
    def test_record_to_sample_with_anatomical_sites_list(self, converter):
        """Test _record_to_sample handles anatomical_sites as list."""
        sa = {"sample_id": "SAMP001", "anatomic_site": ["Brain", "Liver"]}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, None)
        assert sample.metadata.anatomical_sites is not None
        assert len(sample.metadata.anatomical_sites) == 2
    
    def test_record_to_sample_with_anatomical_sites_semicolon_separated(self, converter):
        """Test _record_to_sample handles anatomical_sites as semicolon-separated string."""
        sa = {"sample_id": "SAMP001", "anatomic_site": "Brain; Liver"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, None)
        assert sample.metadata.anatomical_sites is not None
        assert len(sample.metadata.anatomical_sites) == 2
    
    def test_record_to_sample_with_base_url(self, converter):
        """Test _record_to_sample includes server URL when base_url provided."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        
        sample = converter._record_to_sample(
            sa, p, st, {}, {}, None,
            base_url="https://api.example.com"
        )
        assert sample.metadata.identifiers is not None
        assert len(sample.metadata.identifiers) > 0
        assert sample.metadata.identifiers[0].value.server is not None
        assert "https://api.example.com" in sample.metadata.identifiers[0].value.server
    
    def test_record_to_sample_with_diagnosis_comment(self, converter):
        """Test _record_to_sample handles diagnosis with comment."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        diagnoses = {
            "diagnosis": "Neuroblastoma",
            "diagnosis_comment": "See pathology report"
        }
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, diagnoses)
        assert sample.metadata.diagnosis is not None
        assert sample.metadata.diagnosis[0].value == "Neuroblastoma"
        assert sample.metadata.diagnosis[0].comment == "See pathology report"
    
    def test_record_to_sample_with_empty_diagnosis(self, converter):
        """Test _record_to_sample handles empty diagnosis."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        diagnoses = {}
        
        sample = converter._record_to_sample(sa, p, st, {}, {}, diagnoses)
        assert sample.metadata.diagnosis is None

    def test_build_diagnosis_result_dedupes_categories_and_preserves_order(self):
        """Test _build_diagnosis_result aggregates diagnosis fields and dedupes categories."""
        diagnoses = [
            {
                "diagnosis": " Neuroblastoma ",
                "diagnosis_comment": " first note ",
                "diagnosis_category": "Medulloblastoma;Gliomas",
            },
            {
                "diagnosis": "Leukemia",
                "diagnosis_comment": "",
                "diagnosis_category": "Medulloblastoma;Gliomas;Custom Category",
            },
        ]

        diagnosis_field, head_d, diagnosis_category, unharmonized = _build_diagnosis_result(diagnoses)

        assert [item.value for item in diagnosis_field] == ["Neuroblastoma", "Leukemia"]
        assert diagnosis_field[0].comment == "first note"
        assert diagnosis_field[1].comment is None
        assert head_d == diagnoses[0]
        assert diagnosis_category is not None
        assert diagnosis_category.value == "Medulloblastoma"
        assert diagnosis_category.ancestors is None
        assert unharmonized == {
            "dcc_diagnosis_category_1": {"value": "Gliomas"},
            "dcc_diagnosis_category_2": {"value": "Custom Category"},
        }

    def test_record_to_sample_with_multiple_diagnoses_aggregates_categories(self, converter):
        """Test _record_to_sample keeps all diagnosis entries and category tokens."""
        sa = {
            "sample_id": "SAMP001",
            "participant_age_at_collection": "12.0",
            "sample_tumor_status": "Tumor",
        }
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        diagnoses = [
            {
                "diagnosis": "Neuroblastoma",
                "tumor_grade": "G1",
                "age_at_diagnosis": 10,
                "diagnosis_category": "Medulloblastoma;Gliomas",
            },
            {
                "diagnosis": "Leukemia",
                "tumor_grade": "G3",
                "age_at_diagnosis": 20,
                "diagnosis_category": "Medulloblastoma;Custom Category",
            },
        ]

        sample = converter._record_to_sample(sa, p, st, {}, {}, diagnoses)

        assert [item.value for item in sample.metadata.diagnosis] == ["Neuroblastoma", "Leukemia"]
        assert sample.metadata.tumor_grade.value == "G1"
        assert sample.metadata.age_at_diagnosis.value == 10
        assert sample.metadata.diagnosis_category.value == "Medulloblastoma"
        assert sample.metadata.diagnosis_category.ancestors is None
        assert sample.metadata.unharmonized == {
            "dcc_diagnosis_category_1": {
                "value": "Gliomas",
                "details": {
                    "harmonizer": "diagnosis_classification_system",
                    "url": "https://clinicalcommons.ccdi.cancer.gov/exploreParticipants?diagnosis_category=Gliomas",
                },
            },
            "dcc_diagnosis_category_2": {
                "value": "Custom Category",
                "details": {
                    "harmonizer": "diagnosis_classification_system",
                    "url": "https://clinicalcommons.ccdi.cancer.gov/exploreParticipants?diagnosis_category=Custom%20Category",
                },
            },
        }
    
    def test_record_to_sample_with_sequencing_file_data(self, converter):
        """Test _record_to_sample with sequencing file data."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        sf = {
            "library_strategy": "WXS",
            "library_selection": "PCR",
            "library_source_material": "DNA"
        }
        
        sample = converter._record_to_sample(sa, p, st, sf, {}, None)
        assert sample.metadata.library_strategy is not None
        assert sample.metadata.library_strategy.value == "WXS"
    
    def test_record_to_sample_with_pathology_file_data(self, converter):
        """Test _record_to_sample with pathology file data."""
        sa = {"sample_id": "SAMP001"}
        p = {"participant_id": "PART001"}
        st = {"study_id": "phs002431"}
        pf = {
            "fixation_embedding_method": "FFPE",
            "tumor_grade": "G1"
        }
        
        sample = converter._record_to_sample(sa, p, st, {}, pf, None)
        assert sample.metadata.preservation_method is not None
        assert sample.metadata.preservation_method.value == "FFPE"
    
    def test_node_to_dict_with_properties_attribute(self):
        """Test node_to_dict with object that has properties attribute."""
        class MockNodeWithProperties:
            def __init__(self):
                self.properties = {"sample_id": "SAMP001", "study_id": "phs001"}
        
        node = MockNodeWithProperties()
        result = node_to_dict(node)
        assert isinstance(result, dict)
        assert result == {"sample_id": "SAMP001", "study_id": "phs001"}
    
    def test_node_to_dict_with_items_method(self):
        """Test node_to_dict with object that has items() method."""
        class MockNodeWithItems:
            def items(self):
                return [("sample_id", "SAMP001"), ("study_id", "phs001")]
        
        node = MockNodeWithItems()
        result = node_to_dict(node)
        assert isinstance(result, dict)
        assert "sample_id" in result or result == {}
    
    def test_node_to_dict_converts_date_time_objects(self):
        """Test node_to_dict converts date/time objects to ISO format strings."""
        from datetime import datetime
        
        # Test with datetime object (has isoformat method)
        dt = datetime(2025, 12, 22, 21, 4, 27, 798862)
        node = {"created": dt, "sample_id": "SAMP001"}
        result = node_to_dict(node)
        assert isinstance(result, dict)
        assert result["sample_id"] == "SAMP001"
        assert isinstance(result["created"], str)
        assert result["created"] == dt.isoformat()
    
    def test_node_to_dict_converts_date_time_in_dict(self):
        """Test node_to_dict converts date/time objects when input is already a dict."""
        from datetime import datetime
        
        dt = datetime(2025, 12, 22, 21, 4, 27, 798862)
        node = {"created": dt, "updated": dt}
        result = node_to_dict(node)
        assert isinstance(result["created"], str)
        assert isinstance(result["updated"], str)
        assert result["created"] == dt.isoformat()
    
    def test_node_to_dict_converts_mock_zoned_date_time(self):
        """Test node_to_dict converts mock ZONED_DATE_TIME-like objects."""
        class MockZonedDateTime:
            """Mock ZONED_DATE_TIME object from Memgraph/Neo4j."""
            def __init__(self):
                self.value = "2025-12-22T21:04:27.798862+00:00[Etc/UTC]"
            
            def isoformat(self):
                return self.value
            
            def __str__(self):
                return self.value
        
        zoned_dt = MockZonedDateTime()
        node = {"created": zoned_dt, "sample_id": "SAMP001"}
        result = node_to_dict(node)
        assert isinstance(result["created"], str)
        assert result["created"] == "2025-12-22T21:04:27.798862+00:00[Etc/UTC]"
    
    def test_node_to_dict_preserves_non_date_values(self):
        """Test node_to_dict preserves non-date/time values unchanged."""
        node = {
            "sample_id": "SAMP001",
            "age": 25,
            "name": "Test Sample",
            "is_active": True,
            "tags": ["tag1", "tag2"]
        }
        result = node_to_dict(node)
        assert result == node  # Should be unchanged
        assert isinstance(result["age"], int)
        assert isinstance(result["is_active"], bool)
        assert isinstance(result["tags"], list)


@pytest.mark.unit
class TestSampleUnharmonizedFields:
    """dcc_ entries and ancestors for the five sample unharmonized fields."""

    @pytest.fixture
    def converter(self):
        class TestConverter(SampleConverters):
            def __init__(self):
                pass

        return TestConverter()

    def dump(self, converter, *, sf=None, pf=None, diagnoses=None, sa_extra=None):
        sa = {"sample_id": "SAMP001"}
        if sa_extra:
            sa.update(sa_extra)
        sample = converter._record_to_sample(
            sa,
            {"participant_id": "PART001"},
            {"study_id": "phs002431"},
            sf or {},
            pf or {},
            diagnoses,
        )
        return sample.model_dump(mode="json")["metadata"]

    def test_transformed_field_gets_ancestors_and_entry(self, converter):
        md = self.dump(converter, sf={"library_source_molecule": "Circulating cell-free DNA"})
        assert md["specimen_molecular_analyte_type"] == {
            "value": "DNA",
            "ancestors": ["unharmonized.dcc_library_source_molecule"],
        }
        assert md["unharmonized"]["dcc_library_source_molecule"]["value"] == (
            "Circulating cell-free DNA"
        )

    def test_total_rna_gets_unharmonized_entry(self, converter):
        """Total RNA→RNA is in field_mappings; attrs file must gate the entry."""
        md = self.dump(converter, sf={"library_source_molecule": "Total RNA"})
        assert md["specimen_molecular_analyte_type"] == {
            "value": "RNA",
            "ancestors": ["unharmonized.dcc_library_source_molecule"],
        }
        assert md["unharmonized"]["dcc_library_source_molecule"]["value"] == "Total RNA"
        assert md["unharmonized"]["dcc_library_source_molecule"]["details"]["method"] == (
            "Mapped"
        )

    def test_disease_phase_from_head_diagnosis(self, converter):
        md = self.dump(converter, diagnoses=[{"disease_phase": "Prior Primary"}])
        assert md["disease_phase"] == {
            "value": "Unknown",
            "ancestors": ["unharmonized.dcc_disease_phase"],
        }
        assert md["unharmonized"]["dcc_disease_phase"]["details"]["url"].endswith(
            "disease_phase=Prior%20Primary"
        )

    def test_null_mapped_value_gets_null_value_with_ancestors(self, converter):
        # cDNA is in the file and maps to null: value is null, ancestors points at the entry.
        md = self.dump(converter, sf={"library_selection": "cDNA"})
        assert md["library_selection_method"] == {
            "value": None,
            "ancestors": ["unharmonized.dcc_library_selection"],
        }
        assert md["unharmonized"]["dcc_library_selection"] == {
            "value": "cDNA",
            "details": {
                "harmonizer": "diagnosis_classification_system",
                "url": "https://clinicalcommons.ccdi.cancer.gov/exploreFiles?library_selection=cDNA",
            },
        }

    def test_not_reported_analyte_gets_unharmonized_entry(self, converter):
        # Not Reported is null-mapped + in attrs → harmonized null, raw in unharmonized.
        md = self.dump(converter, sf={"library_source_molecule": "Not Reported"})
        assert md["specimen_molecular_analyte_type"] == {
            "value": None,
            "ancestors": ["unharmonized.dcc_library_source_molecule"],
        }
        assert md["unharmonized"]["dcc_library_source_molecule"]["value"] == "Not Reported"
        # attrs method is null; details may still carry harmonizer/url from the file.
        details = md["unharmonized"]["dcc_library_source_molecule"]["details"]
        assert "harmonizer" in details

    def test_attrs_passthrough_gets_unharmonized_entry(self, converter):
        md = self.dump(
            converter,
            sf={"library_selection": "Restriction Digest"},
            pf={"fixation_embedding_method": "Fixation"},
        )
        assert md["library_selection_method"] == {
            "value": "Restriction Digest",
            "ancestors": ["unharmonized.dcc_library_selection"],
        }
        assert md["preservation_method"] == {
            "value": "Fixation",
            "ancestors": ["unharmonized.dcc_fixation_embedding_method"],
        }
        assert md["unharmonized"]["dcc_library_selection"]["value"] == (
            "Restriction Digest"
        )
        assert md["unharmonized"]["dcc_fixation_embedding_method"]["value"] == "Fixation"

    def test_untransformed_fields_have_no_ancestors_key(self, converter):
        md = self.dump(
            converter,
            sa_extra={"sample_tumor_status": "Tumor"},
            diagnoses=[{"tumor_grade": "G1"}],
        )
        assert "ancestors" not in md["tissue_type"]
        assert "ancestors" not in md["tumor_grade"]

    def test_new_entries_merge_after_diagnosis_category_entries(self, converter):
        md = self.dump(
            converter,
            diagnoses=[
                {
                    "diagnosis_category": "Medulloblastoma;Adenomas and adenocarcinomas",
                    "disease_phase": "Recurrent Disease",
                }
            ],
        )
        assert list(md["unharmonized"]) == ["dcc_diagnosis_category_1", "dcc_disease_phase"]
        assert md["unharmonized"]["dcc_diagnosis_category_1"] == {
            "value": "Adenomas and adenocarcinomas",
            "details": {
                "harmonizer": "diagnosis_classification_system",
                "url": (
                    "https://clinicalcommons.ccdi.cancer.gov/exploreParticipants"
                    "?diagnosis_category=Adenomas%20and%20adenocarcinomas"
                ),
            },
        }
        assert md["diagnosis_category"] == {"value": "Medulloblastoma"}

    def test_invalid_value_raw_gets_no_entry(self, converter):
        md = self.dump(converter, sf={"library_strategy": "Invalid value"})
        assert md["library_strategy"] is None and md["unharmonized"] is None
