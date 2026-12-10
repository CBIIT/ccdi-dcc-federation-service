"""
Helper methods for SampleRepository.

This module contains static helper methods for filter validation,
categorization, and other utility functions.
"""

from typing import Dict, Any, List, Optional
from app.core.logging import get_logger
from app.core.field_mappings import (
    reverse_map_field_value,
    is_null_mapped_value,
    is_database_only_value,
    load_sequencing_file_enum,
    load_sample_enum
)
from app.repositories.sample_unharmonized_filters import (
    canonical_dcc_filter_name,
    dcc_filter_category,
)

logger = get_logger(__name__)

# Marker injected by deps.py for /sample-diagnosis requests so that
# Case 3 uses CONTAINS semantics for diagnosis_category instead of exact-token.
# Routing guards must check this marker — not bare "diagnosis_category" — to
# preserve /sample token semantics on non-diagnosis endpoints.
SD_CAT_MARKER = "_sample_diagnosis_category_substring"


def sequencing_file_by_index(files_expr: str) -> str:
    """Cypher expression for the sequencing file with the smallest guid.

    ``files_expr`` is a Cypher list (a ``collect(...)`` or a list variable).
    Null nodes are ignored. An empty list yields null. guid is part of the
    loaded data and is unique per sequencing file, so the same sample keeps
    the same file across reloads. Filters still match any sequencing file;
    this only chooses which file supplies library_selection, library_strategy,
    library_source_material, and library_source_molecule.
    """
    return (
        "reduce(picked = null, f IN "
        f"[n IN ({files_expr}) WHERE n IS NOT NULL | n] | "
        "CASE WHEN picked IS NULL OR f.guid < picked.guid THEN f ELSE picked END)"
    )

# Filters compatible with the diagnosis-search summary helper.
# `/sample-diagnosis` list requests go through `get_samples()` / Case 3.
# The summary path still routes to `_get_samples_summary_diagnosis_search`.
DIAGNOSIS_SEARCH_COMPATIBLE_FILTERS = frozenset({
    "identifiers", "depositions",
    "_diagnosis_search", "disease_phase",
    "tumor_grade", "tumor_classification",
    "tumor_tissue_morphology", "age_at_diagnosis",
    "diagnosis_category", SD_CAT_MARKER,
})


class SampleHelpers:
    """Mixin class providing helper methods for SampleRepository."""
    
    @staticmethod
    def _reverse_map_library_selection_method_static(api_value: Any) -> str | list[str] | None:
        """Reverse map API value to database value(s) for library_selection_method.

        Used for filtering - maps API values back to DB values.
        Uses centralized field mappings from config_data/field_mappings.json.
        Returns every DB spelling when the mapping lists several (e.g. "Unspecified" ->
        ["Other", "Unspecified"]): the count bucket holds all of them, so the filter must
        match all of them (callers use IN for a list, = for a string).
        """
        result = reverse_map_field_value("library_selection_method", api_value)
        if isinstance(result, list):
            return list(result) if result else None
        return result if isinstance(result, str) else None
    
    @staticmethod
    def _categorize_filters(filters: Dict[str, Any]) -> Dict[str, Any]:
        """
        Categorize filters by node type.
        
        Returns:
            Dictionary with keys: sample, study, diagnosis, sequencing_file, pathology_file
            Each value is a dict of filter_key -> filter_value
        """
        # Define filter categories
        sample_filters = {"tissue_type", "anatomical_sites", "age_at_collection", "identifiers", "tumor_classification"}
        study_filters = {"depositions"}
        diagnosis_filters = {
            "disease_phase",
            "tumor_grade",
            "tumor_tissue_morphology",
            "age_at_diagnosis",
            "diagnosis",
            "_diagnosis_search",
            "diagnosis_category",
            SD_CAT_MARKER,
        }
        sequencing_file_filters = {"library_selection_method", "library_strategy", "library_source_material", "specimen_molecular_analyte_type"}
        pathology_file_filters = {"preservation_method"}
        
        categorized = {
            "sample": {},
            "study": {},
            "diagnosis": {},
            "sequencing_file": {},
            "pathology_file": {}
        }
        
        for key, value in filters.items():
            dcc_name = canonical_dcc_filter_name(key)
            if dcc_name:
                bucket = categorized[dcc_filter_category(dcc_name)]
                if dcc_name in bucket:
                    current = bucket[dcc_name]
                    if isinstance(current, list):
                        current.append(value)
                    else:
                        bucket[dcc_name] = [current, value]
                else:
                    bucket[dcc_name] = value
                continue
            if key in sample_filters:
                categorized["sample"][key] = value
            elif key in study_filters:
                categorized["study"][key] = value
            elif key in diagnosis_filters:
                categorized["diagnosis"][key] = value
            elif key in sequencing_file_filters:
                categorized["sequencing_file"][key] = value
            elif key in pathology_file_filters:
                categorized["pathology_file"][key] = value
            else:
                logger.warning(f"Unknown filter key '{key}' — not assigned to any category and will be ignored")

        return categorized
    
    @staticmethod
    def _validate_tissue_type_filter(
        value: Any,
        param_name: str,
        params: Dict[str, Any],
        with_conditions: List[Any]
    ) -> Optional[bool]:
        """
        Validate tissue_type filter value against sample_tumor_status enum.
        
        This helper function centralizes the tissue_type validation logic that was
        duplicated across get_samples and get_samples_summary methods.
        
        Args:
            value: Filter value (string or list of strings)
            param_name: Parameter name for Cypher query
            params: Parameters dictionary to update
            with_conditions: List of WHERE conditions to update
            
        Returns:
            None if validation fails (caller should return empty results)
            True if validation succeeds (condition and param have been added)
        """
        # Validate against sample_tumor_status enum
        valid_values = load_sample_enum("sample_tumor_status")
        if valid_values:
            # Handle both string and list values (defensive programming)
            if isinstance(value, list):
                # If it's a list, validate each value
                invalid_values = [v for v in value if v not in valid_values]
                if invalid_values:
                    # At least one value is invalid - return empty results immediately
                    logger.info(
                        "tissue_type filter contains invalid enum values - returning empty results",
                        tissue_type_value=value,
                        invalid_values=invalid_values,
                        valid_values=valid_values
                    )
                    return None
                # All values are valid - use IN clause for list
                # No need to filter NULL/empty/-999 - enum validation ensures only valid values
                with_conditions.append(f"sa.sample_tumor_status IN ${param_name}")
                params[param_name] = value
            else:
                # Single string value
                if value not in valid_values:
                    # Value doesn't match any enum value - return empty results immediately
                    logger.info(
                        "tissue_type filter value does not match any enum value - returning empty results",
                        tissue_type_value=value,
                        valid_values=valid_values
                    )
                    return None
                # Value is valid - add filter condition
                # No need to filter NULL/empty/-999 - enum validation ensures only valid values
                with_conditions.append(f"sa.sample_tumor_status = ${param_name}")
                params[param_name] = value
        else:
            # Enum not available - fallback to direct comparison (shouldn't happen in production)
            logger.warning("sample_tumor_status enum not available, using direct comparison")
            # No need to filter NULL/empty/-999 - enum validation ensures only valid values
            with_conditions.append(f"sa.sample_tumor_status = ${param_name}")
            params[param_name] = value
        
        return True
    
    @staticmethod
    def _get_next_param_name(params: Dict[str, Any], param_counter: int) -> str:
        """
        Get the next available parameter name to avoid conflicts.
        
        Finds the highest parameter number currently in use and returns
        a new parameter name with the next number.
        
        Args:
            params: Dictionary of current parameters
            param_counter: Current parameter counter value
            
        Returns:
            Next available parameter name (e.g., "param_8")
        """
        max_param_num = param_counter
        for key in params.keys():
            if key.startswith("param_"):
                try:
                    num = int(key.split("_")[1])
                    max_param_num = max(max_param_num, num)
                except (ValueError, IndexError):
                    pass
        return f"param_{max_param_num + 1}"
    
    @staticmethod
    def _validate_library_source_material_filter(
        value: Any,
        param_name: str,
        params: Dict[str, Any],
        with_conditions: List[Any]
    ) -> Optional[bool]:
        """
        Validate library_source_material filter value with enum check and reverse mapping.
        
        This helper function centralizes the library_source_material validation logic that was
        duplicated across get_samples and get_samples_summary methods.
        
        Args:
            value: Filter value (string)
            param_name: Parameter name for Cypher query
            params: Parameters dictionary to update
            with_conditions: List of WHERE conditions to update (uses tuple format)
            
        Returns:
            None if validation fails (value is in null_mappings - caller should handle invalid case)
            True if validation succeeds (condition and param have been added)
        """
        # Reject null-mapped or database-only values (e.g. DB-only "Other" is not a
        # valid API filter -- rejected here explicitly rather than relying on the
        # enum-membership check below, which only catches it by coincidence.
        if is_null_mapped_value("library_source_material", value) or is_database_only_value(
            "library_source_material", value
        ):
            with_conditions.append(("library_source_material_invalid", "invalid"))
            return None

        # Load enum values and use IN clause for filtering
        enum_values = load_sequencing_file_enum("library_source_material")
        if enum_values:
            # Validate that the value is in the enum (case-sensitive).
            if value not in enum_values:
                # Value not in enum - treat as invalid
                logger.warning(
                    "library_source_material value not in enum - treating as invalid",
                    value=value,
                    enum_values=enum_values
                )
                with_conditions.append(("library_source_material_invalid", "invalid"))
                return None
            
            # Apply reverse mapping for the filter value to get DB value(s).
            # reverse_mappings may return a list (e.g. "Not Reported" → ["Other", "Not Reported"]).
            reverse_mapped = reverse_map_field_value("library_source_material", value)
            if isinstance(reverse_mapped, list):
                params[param_name] = reverse_mapped
            elif reverse_mapped:
                params[param_name] = [reverse_mapped]
            else:
                params[param_name] = [value]
            with_conditions.append(("library_source_material", param_name))
        else:
            # Fallback to original logic if enum not available
            reverse_mapped = reverse_map_field_value("library_source_material", value)
            if isinstance(reverse_mapped, list):
                params[param_name] = reverse_mapped
            else:
                params[param_name] = reverse_mapped if reverse_mapped else value
            with_conditions.append(("library_source_material", param_name))
        
        return True
    
    def _build_sex_normalization_case(self, field: str) -> str:
        """
        Build Cypher CASE statement for sex value normalization from config.
        
        Args:
            field: Field name to check
            
        Returns:
            Cypher CASE statement string for sex normalization, or empty string if not sex field
        """
        if field != "sex" or not self.settings or not hasattr(self.settings, 'sex_value_mappings'):
            return ""
        
        mappings = self.settings.sex_value_mappings
        if not mappings:
            return ""
        
        # Build CASE statement from config mappings
        case_parts = []
        for db_value, normalized_value in mappings.items():
            case_parts.append(f"WHEN toString(value) = '{db_value}' OR toString(value) = '{normalized_value}' THEN '{normalized_value}'")
        
        default_value = "U"
        case_parts.append(f"ELSE '{default_value}'")
        
        return f"CASE {' '.join(case_parts)} END"
