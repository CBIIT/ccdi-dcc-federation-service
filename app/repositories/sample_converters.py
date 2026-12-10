"""
Sample repository data conversion methods.

This module contains methods for converting database records to Sample objects.
These methods are provided as a mixin class that can be inherited by SampleRepository.
"""

from typing import Any, Dict, List, Optional, Tuple
from app.core.logging import get_logger
from app.core.diagnosis_category import (
    build_sample_diagnosis_category_fields,
    iter_diagnosis_category_raw_tokens,
)
from app.core.field_mappings import map_field_value
from app.core.sample_unharmonized import (
    SAMPLE_UNHARMONIZED_FIELDS,
    SAMPLE_UNHARMONIZED_KEYS,
    build_sample_unharmonized_entry,
    is_sample_attrs_passthrough,
)
from app.core.unharmonized_details import (
    attach_unharmonized_details,
    clear_untransformed_category_methods,
    strip_category_ownership_fields,
)
from app.core.serialization import convert_date_time_to_string
from app.models.dto import DiagnosisField, Sample, SampleDiagnosisCategoryField

logger = get_logger(__name__)


def node_to_dict(node):
    """Convert a Node object to a dictionary.

    Utility function to convert Neo4j/Memgraph Node objects to dictionaries.
    Used throughout the repository for consistent node conversion.

    Handles date/time objects (ZONED_DATE_TIME, LocalDateTime, etc.) by converting
    them to ISO format strings to prevent serialization errors.

    Args:
        node: Node object from Neo4j/Memgraph, dict, or None

    Returns:
        Dictionary representation of the node, or empty dict if None
        Date/time properties are converted to ISO format strings
    """
    if node is None:
        return {}
    if isinstance(node, dict):
        return {k: convert_date_time_to_string(v) for k, v in node.items()}

    # Try dict() conversion first (works for Neo4j/Memgraph Node objects)
    try:
        node_dict = dict(node)
        return {k: convert_date_time_to_string(v) for k, v in node_dict.items()}
    except (TypeError, ValueError):
        # Fall back to accessing properties
        if hasattr(node, 'properties'):
            props = node.properties
            if isinstance(props, dict):
                return {k: convert_date_time_to_string(v) for k, v in props.items()}
            return props
        elif hasattr(node, 'items'):
            node_dict = dict(node.items())
            return {k: convert_date_time_to_string(v) for k, v in node_dict.items()}
        else:
            return {}


def _diagnosis_order_key(diagnosis: Dict[str, Any]) -> Tuple[bool, str]:
    """Order by guid; nodes without a guid go last (stable among themselves)."""
    guid = diagnosis.get("guid")
    return (guid is None, str(guid) if guid is not None else "")


def diagnosis_dicts_from_record(
    value: Any, matched_count: Optional[int] = None
) -> Optional[List[Dict[str, Any]]]:
    """Convert a record's ``diagnoses`` value (list of nodes/maps, one node, or None) to dicts.

    collect() order is not guaranteed, and the first dict supplies the single-value
    fields and the harmonized diagnosis_category, so the dicts are ordered by guid.
    ``matched_count``: the first N entries matched a diagnosis filter; each group is
    ordered on its own and the matching group stays first.
    Null and empty entries are dropped; returns None when nothing is left.
    """
    if value is None:
        return None
    items = value if isinstance(value, list) else [value]
    pairs = [(index, node_to_dict(item)) for index, item in enumerate(items) if item is not None]
    split = matched_count if isinstance(matched_count, int) and matched_count > 0 else 0
    matched = [d for index, d in pairs if d and index < split]
    others = [d for index, d in pairs if d and index >= split]
    dicts = sorted(matched, key=_diagnosis_order_key) + sorted(others, key=_diagnosis_order_key)
    return dicts or None

def _build_diagnosis_result(
    diagnoses: Any,
) -> Tuple[
    Optional[List[DiagnosisField]],
    Optional[Dict[str, Any]],
    Optional[SampleDiagnosisCategoryField],
    Optional[Dict[str, Any]],
]:
    """Process diagnoses into Sample field structures.

    Accepts a single dict, a list of dicts, or None.
    Returns (diagnosis_field, head_d, diagnosis_category, unharmonized).
    head_d is the first valid diagnosis dict — scalar fields (disease_phase, tumor_grade,
    age_at_diagnosis, tumor_classification) are read from it by the caller.

    Every Cypher path that feeds ``_record_to_sample`` passes ALL diagnosis nodes of
    the sample, so list and single-sample responses agree. Three field groups:

    - ``diagnosis`` (+ comment): one entry per node; entries with the same stripped
      value and comment are shown once.
    - ``diagnosis_category``: ONE harmonized value, picked from ``head_d``'s tokens
      (native, then alias), falling back to the other nodes (on filtered paths also
      non-matching ones) only when ``head_d`` has none. Every other token (all nodes,
      deduplicated) goes to
      ``dcc_diagnosis_category_*``.
    - single-value fields (disease_phase, tumor_grade, age_at_diagnosis): read from
      ``head_d``, the FIRST dict. ``diagnosis_dicts_from_record`` orders dicts by guid
      (matching nodes first on diagnosis-filtered queries), so the choice is stable
      and, when filtered, comes from a node that satisfied the filter.
    """
    if isinstance(diagnoses, dict):
        diagnoses = [diagnoses]
    diagnoses_list: List[Dict[str, Any]] = [d for d in (diagnoses or []) if isinstance(d, dict) and d]
    head_d: Optional[Dict[str, Any]] = diagnoses_list[0] if diagnoses_list else None

    diag_entries: List[DiagnosisField] = []
    seen_entries: set[Tuple[str, Optional[str]]] = set()
    all_raw_cats: List[str] = []

    for d in diagnoses_list:
        if not isinstance(d, dict):
            continue
        val = d.get("diagnosis")
        comment = d.get("diagnosis_comment")
        if val and str(val).strip():
            entry_key = (
                str(val).strip(),
                str(comment).strip() if comment and str(comment).strip() else None,
            )
            if entry_key not in seen_entries:
                seen_entries.add(entry_key)
                diag_entries.append(DiagnosisField(value=entry_key[0], comment=entry_key[1]))
        raw_cat = d.get("diagnosis_category")
        if raw_cat is not None and str(raw_cat).strip():
            all_raw_cats.extend(iter_diagnosis_category_raw_tokens(raw_cat))

    # The harmonized category comes from head_d's tokens when it has one, so it belongs
    # to the same node as the single-value fields (a matching node on filtered paths).
    head_token_count = (
        len(iter_diagnosis_category_raw_tokens(head_d.get("diagnosis_category"))) if head_d else 0
    )
    regular_dict, unharmonized = build_sample_diagnosis_category_fields(
        all_raw_cats, primary_count=head_token_count
    )
    diagnosis_category = (
        SampleDiagnosisCategoryField(**regular_dict) if regular_dict else None
    )

    return (
        diag_entries if diag_entries else None,
        head_d,
        diagnosis_category,
        unharmonized,
    )


class SampleConverters:
    """Mixin class providing data conversion methods for SampleRepository."""

    def _record_to_sample(
        self,
        sa: Dict[str, Any],
        p: Dict[str, Any],
        st: Dict[str, Any],
        sf: Dict[str, Any],
        pf: Dict[str, Any],
        diagnoses: Optional[List[Dict[str, Any]]],
        base_url: Optional[str] = None
    ) -> Sample:
        """
        Convert database records to a Sample object with proper field mappings.

        Args:
            sa: Sample node dictionary
            p: Participant node dictionary
            st: Study node dictionary
            sf: Sequencing file node dictionary
            pf: Pathology file node dictionary
            diagnoses: All diagnosis node dictionaries of the sample, ordered by guid (matching
                nodes first on diagnosis-filtered paths), or None

        Returns:
            Sample object with proper structure
        """
        from app.models.dto import (
            SampleIdentifier, NamespaceIdentifier, SubjectId,
            SampleMetadata,
        )

        # Build sample ID: namespace from study, name from sample_id
        # Handle case where sa might be empty or None
        if not sa:
            logger.warning("Sample node (sa) is empty or None, skipping record")
            raise ValueError("Sample node (sa) is required but was empty or None")

        # Try to get study_id from multiple sources
        study_id = ""
        if st and isinstance(st, dict):
            study_id = st.get("study_id", "")

        # If study_id is still empty, try to get it from the sample node itself
        if not study_id and sa and isinstance(sa, dict):
            study_id = sa.get("study_id", "")

        # If still empty, try to get it from participant
        if not study_id and p and isinstance(p, dict):
            study_id = p.get("study_id", "")

        sample_id = sa.get("sample_id", "") if isinstance(sa, dict) else ""

        # If sample_id is not available, try other possible fields
        if not sample_id:
            sample_id = sa.get("id", "") if isinstance(sa, dict) else ""
        if not sample_id:
            sample_id = sa.get("name", "") if isinstance(sa, dict) else ""

        # Validate required fields - both study_id and sample_id are required
        if not study_id or not study_id.strip():
            logger.warning(
                "Sample record missing study_id (namespace), skipping",
                sa_keys=list(sa.keys()) if isinstance(sa, dict) else [],
                st_keys=list(st.keys()) if st and isinstance(st, dict) else [],
                p_keys=list(p.keys()) if p and isinstance(p, dict) else [],
                sample_id=sample_id
            )
            raise ValueError(f"Sample record missing required study_id (namespace). Sample ID: {sample_id}")

        if not sample_id or not sample_id.strip():
            logger.warning(
                "Sample node missing sample_id field, skipping",
                sa_keys=list(sa.keys()) if isinstance(sa, dict) else [],
                study_id=study_id
            )
            raise ValueError(f"Sample record missing required sample_id. Study ID: {study_id}")

        # Create namespace and sample identifier
        # Pass as dictionary to avoid Pydantic validation issues
        sample_identifier = SampleIdentifier(
            namespace={
                "organization": "CCDI-DCC",
                "name": study_id.strip()
            },
            name=sample_id.strip()
        )

        # Build subject reference: name from participant, namespace from study
        subject = None
        if p and isinstance(p, dict) and st and isinstance(st, dict):
            participant_id = str(p.get("participant_id", ""))
            if not participant_id or participant_id == "":
                participant_id = str(p.get("id", "")) if isinstance(p, dict) else ""
            if participant_id:
                subject_namespace = NamespaceIdentifier(
                    organization="CCDI-DCC",
                    name=study_id
                )
                subject = SubjectId(
                    namespace=subject_namespace,
                    name=participant_id
                )

        # Build metadata with proper field mappings
        def _null_if_invalid(value):
            """Replace 'Invalid value' with None, and -999 with None."""
            if value is None:
                return None
            if isinstance(value, (int, float)) and value == -999:
                return None
            if isinstance(value, str) and value.strip().lower() == "invalid value":
                return None
            # Handle arrays/lists - filter out "Invalid value" entries
            if isinstance(value, (list, tuple)):
                filtered = [v for v in value if v is not None and str(v).strip().lower() != "invalid value"]
                # Return None if all values were invalid, otherwise return the filtered list
                return filtered if filtered else None
            return value

        def _null_if_neg999(value):
            """Replace -999 with None, return value as-is (not converted to string)."""
            if value is None:
                return None
            if isinstance(value, (int, float)) and value == -999:
                return None
            return value  # Return as-is, not as string

        # Get depositions from study - format as objects with kind and value
        depositions = None
        if st and isinstance(st, dict) and st.get("study_id"):
            study_id = st.get("study_id")
            if study_id:
                depositions = [{"kind": "dbGaP", "value": study_id}]

        diagnosis_field, head_d, diagnosis_category_field, unharmonized_field = (
            _build_diagnosis_result(diagnoses)
        )

        # Helper function to wrap value in ValueField if not None and not empty
        def _wrap_value(value, ancestors: Optional[List[str]] = None):
            """Wrap value in ValueField if not None and not empty, otherwise return None."""
            if value is None:
                return None
            # Convert to string and check if it's empty or just whitespace
            str_value = str(value).strip()
            if not str_value:
                return None
            from app.models.dto import ValueField
            return ValueField(value=str_value, ancestors=ancestors)

        def _wrap_list_value(value_list):
            """Wrap list of values in list of ValueField objects if not None and not empty, otherwise return None."""
            if value_list is None or not isinstance(value_list, list) or len(value_list) == 0:
                return None
            from app.models.dto import ValueField
            # Filter out empty strings and create ValueField for each valid value
            wrapped = [ValueField(value=str(v).strip()) for v in value_list if v is not None and str(v).strip()]
            return wrapped if wrapped else None

        # Helper function to wrap integer value in IntegerValueField if not None
        def _wrap_integer_value(value):
            """Wrap integer value in IntegerValueField if not None, otherwise return None."""
            if value is None:
                return None
            # Convert to int, handling both int and float values
            try:
                int_value = int(float(value))  # Convert float to int (e.g., 10.0 -> 10)
                from app.models.dto import IntegerValueField
                return IntegerValueField(value=int_value)
            except (ValueError, TypeError):
                return None

        # Helper function to handle anatomical_sites (may be array or string)
        def _process_anatomical_sites(value):
            """Process anatomical_sites - handle arrays and strings, return list of all valid values."""
            if value is None:
                return None
            result = []
            # If it's an array/list, process each value
            if isinstance(value, (list, tuple)):
                for v in value:
                    if v is not None and str(v).strip() != "" and str(v).strip().lower() != "invalid value":
                        result.append(str(v).strip())
            # If it's a string, check if it's semicolon-separated or a single value
            elif isinstance(value, str):
                value_stripped = value.strip()
                if value_stripped and value_stripped.lower() != "invalid value":
                    # Check if it contains semicolons (semicolon-separated values)
                    if ';' in value_stripped:
                        # Split by semicolon and process each part
                        parts = value_stripped.split(';')
                        for part in parts:
                            part_stripped = part.strip()
                            if part_stripped and part_stripped.lower() != "invalid value":
                                result.append(part_stripped)
                    else:
                        # Single value
                        result.append(value_stripped)
            else:
                # For other types, convert to string and check
                value_str = str(value).strip() if value else ""
                if value_str and value_str.lower() != "invalid value":
                    result.append(value_str)
            # Return None if no valid values, otherwise return the list
            return result if result else None

        # Build identifiers - reference the subject (participant)
        identifiers = None
        # Ensure we have study_id from st if not already set
        if not study_id and st and isinstance(st, dict):
            study_id = st.get("study_id", "")

        if p and isinstance(p, dict) and study_id and sample_id:
            participant_id = str(p.get("participant_id", ""))
            if not participant_id or participant_id == "":
                participant_id = str(p.get("id", "")) if isinstance(p, dict) else ""

            if participant_id and study_id and sample_id:
                from app.models.dto import IdentifierField, IdentifierValue

                # Build server URL - format: /api/v1/sample/CCDI-DCC/{study_id}/{sample_id}
                # Note: This format doesn't include entity type, matching user's example
                server_url = None
                if base_url:
                    server_url = f"{base_url}/api/v1/sample/CCDI-DCC/{study_id}/{sample_id}"

                identifier_value = IdentifierValue(
                    namespace={
                        "organization": "CCDI-DCC",
                        "name": study_id
                    },
                    name=sample_id,
                    type="Linked",
                    server=server_url
                )
                identifiers = [IdentifierField(value=identifier_value)]
            else:
                logger.debug(
                    "Cannot build identifier - missing participant_id, study_id, or sample_id",
                    has_participant_id=bool(participant_id),
                    has_study_id=bool(study_id),
                    has_sample_id=bool(sample_id),
                    p_keys=list(p.keys()) if isinstance(p, dict) else []
                )
        else:
            logger.debug(
                "Cannot build identifier - missing participant, study, or sample_id",
                has_p=bool(p),
                p_is_dict=isinstance(p, dict) if p else False,
                has_st=bool(st),
                study_id=study_id,
                sample_id=sample_id
            )

        disease_phase_value = head_d.get("disease_phase") if head_d else None
        tumor_grade_value = head_d.get("tumor_grade") if head_d else None
        age_at_diagnosis_value = head_d.get("age_at_diagnosis") if head_d else None
        tumor_classification_value = sa.get("tumor_spatial_extent") if sa else None

        anatomical_sites_value = sa.get("anatomic_site") if sa else None
        library_selection_value = sf.get("library_selection") if sf else None
        library_strategy_value = sf.get("library_strategy") if sf else None
        library_source_material_value = sf.get("library_source_material") if sf else None
        specimen_molecular_analyte_type_value = sf.get("library_source_molecule") if sf else None
        preservation_method_value = pf.get("fixation_embedding_method") if pf else None
        age_at_collection_value = sa.get("participant_age_at_collection") if sa else None
        tissue_type_value = sa.get("sample_tumor_status") if sa else None

        # diagnosis_category_field / unharmonized_field built by _build_diagnosis_result
        # (singular SampleDiagnosisCategoryField + dcc_diagnosis_category_* map).

        # Harmonize each of the five fields once. An entry is attached only when
        # the received-file gate says the raw value was transformed.
        raw_for_unharmonized = {
            "library_selection_method": _null_if_invalid(library_selection_value),
            "library_strategy": _null_if_invalid(library_strategy_value),
            "preservation_method": _null_if_invalid(preservation_method_value),
            "specimen_molecular_analyte_type": _null_if_invalid(specimen_molecular_analyte_type_value),
            "disease_phase": _null_if_invalid(disease_phase_value),
        }
        harmonized_for: Dict[str, Optional[str]] = {}
        new_unharmonized: Dict[str, Any] = {}
        for field in SAMPLE_UNHARMONIZED_FIELDS:
            raw = raw_for_unharmonized[field]
            harmonized = map_field_value(field, raw)
            entry = build_sample_unharmonized_entry(field, raw, harmonized)
            if entry is not None:
                new_unharmonized[SAMPLE_UNHARMONIZED_KEYS[field]] = entry
            # Attrs passthrough: raw lives only under dcc_*; harmonized field is null.
            if is_sample_attrs_passthrough(field, raw):
                harmonized = None
            harmonized_for[field] = harmonized

        merged_unharmonized = dict(unharmonized_field or {})
        merged_unharmonized.update(new_unharmonized)
        if merged_unharmonized:
            merged_unharmonized = attach_unharmonized_details(
                "samples", merged_unharmonized
            )
            # /sample and /sample-diagnosis: details.method "Mapped" only on alias entries.
            clear_untransformed_category_methods(
                merged_unharmonized, "dcc_diagnosis_category_"
            )
            strip_category_ownership_fields(
                merged_unharmonized, "dcc_diagnosis_category_"
            )

        # Build metadata with field mappings applied
        metadata = SampleMetadata(
            # Null mapped / attrs-passthrough → None (raw only under unharmonized.dcc_*).
            disease_phase=_wrap_value(
                harmonized_for["disease_phase"],
                ["unharmonized.dcc_disease_phase"] if "dcc_disease_phase" in new_unharmonized else None,
            ),
            anatomical_sites=_wrap_list_value(_process_anatomical_sites(anatomical_sites_value)),
            library_selection_method=_wrap_value(
                harmonized_for["library_selection_method"],
                ["unharmonized.dcc_library_selection"] if "dcc_library_selection" in new_unharmonized else None,
            ),
            library_strategy=_wrap_value(
                harmonized_for["library_strategy"],
                ["unharmonized.dcc_library_strategy"] if "dcc_library_strategy" in new_unharmonized else None,
            ),
            library_source_material=_wrap_value(map_field_value("library_source_material", _null_if_invalid(library_source_material_value))),
            preservation_method=_wrap_value(
                harmonized_for["preservation_method"],
                ["unharmonized.dcc_fixation_embedding_method"] if "dcc_fixation_embedding_method" in new_unharmonized else None,
            ),
            tumor_grade=_wrap_value(_null_if_invalid(tumor_grade_value)),
            specimen_molecular_analyte_type=_wrap_value(
                harmonized_for["specimen_molecular_analyte_type"],
                ["unharmonized.dcc_library_source_molecule"] if "dcc_library_source_molecule" in new_unharmonized else None,
            ),
            tissue_type=_wrap_value(_null_if_invalid(tissue_type_value)),
            tumor_classification=_wrap_value(map_field_value("tumor_classification", _null_if_invalid(tumor_classification_value))),
            age_at_diagnosis=_wrap_integer_value(_null_if_neg999(age_at_diagnosis_value)),
            age_at_collection=_wrap_integer_value(_null_if_neg999(age_at_collection_value)),
            tumor_tissue_morphology=None,  # Not in the provided mapping
            depositions=depositions,
            diagnosis=diagnosis_field,
            identifiers=identifiers,
            diagnosis_category=diagnosis_category_field,
            unharmonized=merged_unharmonized or None,
        )

        # Create Sample object
        sample = Sample(
            id=sample_identifier,
            subject=subject,
            metadata=metadata
        )

        return sample
