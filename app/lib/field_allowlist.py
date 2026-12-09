"""
Field allowlist management for the CCDI Federation Service.

This module manages allowed fields for filtering and counting operations
to prevent unauthorized database access and Cypher injection.
"""

from typing import Dict, List, Set, Optional
from enum import Enum

from app.core.logging import get_logger

logger = get_logger(__name__)


class EntityType(Enum):
    """Supported entity types."""
    SUBJECT = "subject"
    SAMPLE = "sample" 
    FILE = "file"


# Harmonized fields allowlist based on OpenAPI specification
HARMONIZED_FIELDS: Dict[EntityType, Set[str]] = {
    EntityType.SUBJECT: {
        "sex",
        "race",
        "ethnicity",
        "identifiers",
        "vital_status",
        "age_at_vital_status",
        "depositions",
        "associated_diagnosis_categories",
    },
    EntityType.SAMPLE: {
        "disease_phase",
        "anatomical_sites",
        "library_selection_method",
        "library_strategy",
        "library_source_material",
        "preservation_method",
        "tumor_grade",
        "specimen_molecular_analyte_type",
        "tissue_type",
        "tumor_classification",
        "age_at_diagnosis",
        "age_at_collection",
        "tumor_tissue_morphology",
        "depositions",
        "diagnosis",
        "diagnosis_category",
    },
    EntityType.FILE: {
        "type",
        "size",
        "checksums",
        "description",
        "depositions"
    }
}

# Common unharmonized field patterns (examples - should be loaded from metadata in practice)
COMMON_UNHARMONIZED_PATTERNS: Set[str] = {
    "study_id",
    "patient_id",
    "sample_id",
    "batch",
    "cohort",
    "platform",
    "instrument",
    "library_prep",
    "sequencing_center",
    "data_type",
    "experimental_strategy",
    "workflow_type"
}


# File unharmonized filters are not derived from metadata_fields.json.
# Listing a dcc_ path there must not make it a filter.
# Filter names carry the dcc_ prefix, matching the metadata listing and the dcc_ response keys.
# Each maps to the file node property it filters on.
FILE_UNHARMONIZED_FILTER_PROPERTIES: dict[str, str] = {
    "dcc_file_name": "file_name",
    "dcc_data_category": "data_category",
}
FILE_UNHARMONIZED_FILTER_FIELDS: frozenset[str] = frozenset(FILE_UNHARMONIZED_FILTER_PROPERTIES)


class FieldAllowlist:
    """Manages allowed fields for database operations."""
    
    def __init__(self):
        """Initialize the field allowlist."""
        self._harmonized_fields = HARMONIZED_FIELDS.copy()
        self._unharmonized_fields: Dict[EntityType, Set[str]] = {
            EntityType.SUBJECT: set(),
            EntityType.SAMPLE: set(),
            EntityType.FILE: set()
        }
        self._loaded = False
    
    def is_harmonized_field_allowed(self, entity_type: EntityType, field: str) -> bool:
        """
        Check if a harmonized field is allowed for the given entity type.
        
        Args:
            entity_type: The entity type
            field: The field name
            
        Returns:
            True if field is allowed, False otherwise
        """
        return field in self._harmonized_fields.get(entity_type, set())
    
    def is_unharmonized_field_allowed(self, entity_type: EntityType, field: str) -> bool:
        """
        Check if an unharmonized field is allowed for the given entity type.
        
        Args:
            entity_type: The entity type
            field: The unharmonized field name (without metadata.unharmonized prefix)
            
        Returns:
            True if field is allowed, False otherwise
        """
        # If we haven't loaded from metadata repository, allow common patterns
        if not self._loaded:
            return field in COMMON_UNHARMONIZED_PATTERNS
        
        return field in self._unharmonized_fields.get(entity_type, set())
    
    def is_field_allowed(self, entity_type: EntityType, field: str) -> bool:
        """
        Check if a field (harmonized or unharmonized) is allowed.
        
        Args:
            entity_type: The entity type
            field: The field name (may include metadata.unharmonized prefix)
            
        Returns:
            True if field is allowed, False otherwise
        """
        # Check if it's an unharmonized field
        if field.startswith("metadata.unharmonized."):
            unharmonized_field = field.replace("metadata.unharmonized.", "")
            return self.is_unharmonized_field_allowed(entity_type, unharmonized_field)
        
        # Check harmonized fields
        return self.is_harmonized_field_allowed(entity_type, field)
    
    def get_allowed_harmonized_fields(self, entity_type: EntityType) -> List[str]:
        """
        Get all allowed harmonized fields for an entity type.
        
        Args:
            entity_type: The entity type
            
        Returns:
            List of allowed harmonized field names
        """
        return sorted(list(self._harmonized_fields.get(entity_type, set())))
    
    def get_allowed_unharmonized_fields(self, entity_type: EntityType) -> List[str]:
        """
        Get all allowed unharmonized fields for an entity type.
        
        Args:
            entity_type: The entity type
            
        Returns:
            List of allowed unharmonized field names (without prefix)
        """
        if not self._loaded:
            return sorted(list(COMMON_UNHARMONIZED_PATTERNS))
        
        return sorted(list(self._unharmonized_fields.get(entity_type, set())))
    
    def add_harmonized_field(self, entity_type: EntityType, field: str) -> None:
        """
        Add a harmonized field to the allowlist.
        
        Args:
            entity_type: The entity type
            field: The field name to add
        """
        if entity_type not in self._harmonized_fields:
            self._harmonized_fields[entity_type] = set()
        
        self._harmonized_fields[entity_type].add(field)
        logger.debug(f"Added harmonized field {field} for {entity_type.value}")
    
    def add_unharmonized_field(self, entity_type: EntityType, field: str) -> None:
        """
        Add an unharmonized field to the allowlist.
        
        Args:
            entity_type: The entity type
            field: The unharmonized field name (without prefix) to add
        """
        if entity_type not in self._unharmonized_fields:
            self._unharmonized_fields[entity_type] = set()
        
        self._unharmonized_fields[entity_type].add(field)
        logger.debug(f"Added unharmonized field {field} for {entity_type.value}")
    
    def load_from_database(self) -> None:
        """
        Load allowed unharmonized fields from the metadata field config.

        Source of truth for subject and sample: app/config_data/metadata_fields.json.
        A field is an allowed unharmonized filter iff it appears there with
        ``harmonized: false`` (path is bare ``dcc_*`` / ``dcc_*_<n>``, or the
        legacy ``unharmonized.<name>`` form). File filters are the constant
        FILE_UNHARMONIZED_FILTER_FIELDS, not the metadata listing.
        """
        import json
        from pathlib import Path

        config_path = Path(__file__).resolve().parents[1] / "config_data" / "metadata_fields.json"
        # metadata_fields.json endpoint key -> EntityType.
        # FILE is not loaded from this file: listing a dcc_ path must not make it
        # filterable. The file filter set is the constant below.
        key_to_entity = {
            "subjects": EntityType.SUBJECT,
            "samples": EntityType.SAMPLE,
        }
        try:
            with config_path.open("r", encoding="utf-8") as f:
                data = json.load(f)
            for endpoint_key, entity_type in key_to_entity.items():
                for field in data.get(endpoint_key, {}).get("fields", []):
                    if field.get("harmonized") is not False:
                        continue
                    path = field.get("path", "")
                    if path.startswith("unharmonized."):
                        name = path.split("unharmonized.", 1)[1]
                    else:
                        name = path
                    if name:
                        self.add_unharmonized_field(entity_type, name)
        except Exception as exc:
            # Fail closed: any load/parse/structure error -> no unharmonized fields
            # allowed anywhere (default-deny), rather than falling back to the
            # permissive COMMON_UNHARMONIZED_PATTERNS defaults.
            logger.warning(f"Could not load metadata field config; unharmonized filters default-denied: {exc}")
            self._unharmonized_fields = {entity_type: set() for entity_type in EntityType}
            self._loaded = True
            return

        self._unharmonized_fields[EntityType.FILE] = set(FILE_UNHARMONIZED_FILTER_FIELDS)
        self._loaded = True
        logger.info("Loaded field allowlist from metadata field config")
    
    def validate_count_field(self, entity_type: EntityType, field: str) -> None:
        """
        Validate that a field is allowed for count operations.
        
        Args:
            entity_type: The entity type
            field: The field name
            
        Raises:
            ValueError: If field is not allowed
        """
        if not self.is_field_allowed(entity_type, field):
            raise ValueError(
                f"Field '{field}' is not supported for {entity_type.value} count operations"
            )
    
    def validate_filter_field(self, entity_type: EntityType, field: str) -> None:
        """
        Validate that a field is allowed for filter operations.
        
        Args:
            entity_type: The entity type
            field: The field name
            
        Raises:
            ValueError: If field is not allowed
        """
        if not self.is_field_allowed(entity_type, field):
            raise ValueError(
                f"Field '{field}' is not supported for {entity_type.value} filtering"
            )


# Global allowlist instance
_allowlist: Optional[FieldAllowlist] = None


def get_field_allowlist() -> FieldAllowlist:
    """Get the global field allowlist instance."""
    global _allowlist
    
    if _allowlist is None:
        _allowlist = FieldAllowlist()
        # Load from database during initialization
        _allowlist.load_from_database()
    
    return _allowlist
