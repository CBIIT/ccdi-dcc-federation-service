"""
Data Transfer Objects (DTOs) for the CCDI Federation Service.

This module contains Pydantic models for request/response serialization
based on the OpenAPI specification.
"""

from datetime import datetime
from typing import Annotated, Any, Dict, List, Literal, Optional, Union
from enum import Enum

from pydantic import BaseModel, Field, ConfigDict, model_validator


# ============================================================================
# Base Models
# ============================================================================

class BaseIdentifier(BaseModel):
    """Base identifier model."""
    organization: str = Field(..., description="Organization identifier")
    name: str = Field(..., description="Name")


class NamespaceIdentifier(BaseModel):
    """Namespace identifier (organization + study ID).

    Single definition used by Subject/Sample/File identifiers and nested CCDI-DCC
    response models. ``organization`` defaults to CCDI-DCC for nested payloads.
    """
    organization: str = Field(default="CCDI-DCC", description="Organization identifier")
    name: str = Field(..., description="Namespace name (study ID)")


class OrganizationIdentifier(BaseModel):
    """Organization identifier model."""
    model_config = ConfigDict(extra="forbid")
    
    identifier: str = Field(..., description="Organization identifier")


# ============================================================================
# Metadata Field Models
# ============================================================================

class FieldDetails(BaseModel):
    """Details regarding the harmonization process."""
    method: Optional[str] = None
    harmonizer: Optional[str] = None
    url: Optional[str] = None


class UnharmonizedField(BaseModel):
    """Unharmonized metadata field."""
    value: Any = Field(..., description="Field value")
    ancestors: Optional[List[str]] = Field(default=None, exclude=True)
    details: Optional[FieldDetails] = None
    comment: Optional[str] = None


class HarmonizedStandard(BaseModel):
    """Standard to which a field is harmonized."""
    name: Optional[str] = Field(None, description="Standard name")
    url: Optional[str] = Field(None, description="Standard URL")


class HarmonizedFieldDescription(BaseModel):
    """Harmonized metadata field description."""
    harmonized: bool = Field(True, description="Always true for harmonized fields")
    path: str = Field(..., description="Dot-delimited path to field location")
    wiki_url: Optional[str] = Field(
        None, description="Wiki URL for field documentation; null when not available"
    )
    standard: Optional[HarmonizedStandard] = None


class MetadataFieldInfo(BaseModel):
    """Metadata field information for /metadata/fields endpoint."""
    path: str = Field(..., description="Field path")
    harmonized: bool = Field(..., description="Whether the field is harmonized")
    wiki_url: Optional[str] = Field(
        None, description="Wiki URL for field documentation; null when not available"
    )
    standard: HarmonizedStandard = Field(..., description="Standard information")


class MetadataFieldsInfoResponse(BaseModel):
    """Response for /metadata/fields/{field_type} endpoint."""
    fields: List[MetadataFieldInfo] = Field(..., description="List of metadata fields")


class UnharmonizedFieldDescription(BaseModel):
    """Unharmonized metadata field description."""
    harmonized: bool = Field(False, description="Always false for unharmonized fields")
    name: Optional[str] = None
    description: Optional[str] = None
    path: str = Field(..., description="Dot-delimited path to field location")
    standard: Optional[str] = None
    url: Optional[str] = None


FieldDescription = Union[HarmonizedFieldDescription, UnharmonizedFieldDescription]


# ============================================================================
# Gateway Models
# ============================================================================

class GatewayKind(str, Enum):
    """Gateway access kinds."""
    OPEN = "Open"
    REGISTERED = "Registered"
    CONTROLLED = "Controlled"
    CLOSED = "Closed"


class LinkKind(str, Enum):
    """Link types."""
    DIRECT = "Direct"
    APPROXIMATE = "Approximate"
    INFORMATIONAL = "Informational"
    MAILTO = "MailTo"


class DirectLink(BaseModel):
    """Direct link to resource."""
    kind: Literal[LinkKind.DIRECT] = LinkKind.DIRECT
    url: str = Field(..., description="Resource URL")


class ApproximateLink(BaseModel):
    """Approximate link with instructions."""
    kind: Literal[LinkKind.APPROXIMATE] = LinkKind.APPROXIMATE
    url: str = Field(..., description="Approximate resource URL")
    instructions: str = Field(..., description="Manual instructions")


class InformationalLink(BaseModel):
    """Informational link about access."""
    kind: Literal[LinkKind.INFORMATIONAL] = LinkKind.INFORMATIONAL
    url: str = Field(..., description="Information URL")


class MailToLink(BaseModel):
    """Email link for access requests."""
    kind: Literal[LinkKind.MAILTO] = LinkKind.MAILTO
    url: str = Field(..., description="Email URL")
    instructions: str = Field(..., description="Email instructions")


GatewayLink = Annotated[
    Union[DirectLink, ApproximateLink, InformationalLink, MailToLink],
    Field(discriminator="kind"),
]


class ClosedStatus(str, Enum):
    """Closed gateway status."""
    INDEFINITELY_CLOSED = "IndefinitelyClosed"
    AWAITING_PUBLICATION = "AwaitingPublication"
    EMBARGOED = "Embargoed"


class IndefinitelyClosedGateway(BaseModel):
    """Indefinitely closed gateway."""
    status: ClosedStatus = Field(ClosedStatus.INDEFINITELY_CLOSED)
    description: str = Field(..., description="Gateway description")
    kind: GatewayKind = Field(GatewayKind.CLOSED)


class AwaitingPublicationGateway(BaseModel):
    """Gateway awaiting publication."""
    status: ClosedStatus = Field(ClosedStatus.AWAITING_PUBLICATION)
    available_at: Optional[datetime] = None
    description: str = Field(..., description="Gateway description")
    kind: GatewayKind = Field(GatewayKind.CLOSED)


class EmbargoedGateway(BaseModel):
    """Embargoed gateway."""
    status: ClosedStatus = Field(ClosedStatus.EMBARGOED)
    available_at: datetime = Field(..., description="Embargo end date")
    description: str = Field(..., description="Gateway description")
    kind: GatewayKind = Field(GatewayKind.CLOSED)


class OpenGateway(BaseModel):
    """Open access gateway."""
    link: GatewayLink = Field(..., description="Gateway link")
    kind: GatewayKind = Field(GatewayKind.OPEN)


class RegisteredGateway(BaseModel):
    """Registered access gateway."""
    link: GatewayLink = Field(..., description="Gateway link")
    kind: GatewayKind = Field(GatewayKind.REGISTERED)


class ControlledGateway(BaseModel):
    """Controlled access gateway."""
    link: GatewayLink = Field(..., description="Gateway link")
    kind: GatewayKind = Field(GatewayKind.CONTROLLED)


Gateway = Union[
    OpenGateway,
    RegisteredGateway, 
    ControlledGateway,
    IndefinitelyClosedGateway,
    AwaitingPublicationGateway,
    EmbargoedGateway
]


class AnonymousGateway(BaseModel):
    """Anonymous gateway embedded in response."""
    gateway: Gateway = Field(..., description="Gateway details")
    kind: str = Field("Anonymous")


class GatewayReference(BaseModel):
    """Reference to a named gateway."""
    gateway: str = Field(..., description="Gateway name reference")
    kind: str = Field("Reference")


GatewayOrReference = Union[AnonymousGateway, GatewayReference]


class NamedGateway(BaseModel):
    """Named gateway for response gateways collection."""
    name: str = Field(..., description="Gateway name")
    kind: GatewayKind = Field(..., description="Gateway kind")
    link: Optional[GatewayLink] = Field(default=None, exclude_if=lambda v: v is None)
    status: Optional[ClosedStatus] = Field(default=None, exclude_if=lambda v: v is None)
    available_at: Optional[datetime] = Field(default=None, exclude_if=lambda v: v is None)
    description: Optional[str] = Field(default=None, exclude_if=lambda v: v is None)

    @model_validator(mode="after")
    def link_required_for_access_kinds(self) -> "NamedGateway":
        if self.kind in {
            GatewayKind.OPEN,
            GatewayKind.REGISTERED,
            GatewayKind.CONTROLLED,
        } and self.link is None:
            raise ValueError("link is required for Open, Registered, and Controlled gateways")
        return self


# ============================================================================
# Common Metadata Models
# ============================================================================

class DepositionAccession(BaseModel):
    """Deposition accession model."""
    kind: str = Field(..., description="Repository type")
    value: str = Field(..., description="Accession value")


class CommonMetadata(BaseModel):
    """Common metadata shared across entities."""
    depositions: Optional[List[DepositionAccession]] = Field(
        None, 
        description="Public repository depositions"
    )


# ============================================================================
# Entity-Specific Models
# ============================================================================

class SubjectKind(str, Enum):
    """Subject kinds."""
    HOMO_SAPIENS = "Homo sapiens"


class SubjectIdentifier(BaseModel):
    """Subject identifier model."""
    namespace: NamespaceIdentifier = Field(..., description="Namespace identifier")
    name: str = Field(..., description="Subject name", examples=["SubjectName001"])


class SampleIdentifier(BaseModel):
    """Sample identifier model."""
    namespace: NamespaceIdentifier = Field(..., description="Namespace identifier")
    name: str = Field(..., description="Sample name", examples=["SampleName001"])


class DiagnosisField(BaseModel):
    """Diagnosis field with value and comment."""
    value: str = Field(..., description="Diagnosis value")
    comment: Optional[str] = Field(default=None, description="Diagnosis comment")


class ValueField(BaseModel):
    """Simple field with value attribute.

    A harmonized field that maps to null (null-mapping or attrs passthrough) is
    omitted as a plain null. ``ancestors`` is set only when ``value`` is a
    non-null harmonized value transformed from an unharmonized raw spelling.
    """
    value: Optional[str] = Field(..., description="Harmonized field value")
    ancestors: Optional[List[str]] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description="Present when this non-null value was transformed from an unharmonized field",
    )

class IntegerValueField(BaseModel):
    """Integer field with value attribute."""
    value: int = Field(..., description="Field value")


class IdentifierValue(BaseModel):
    """Identifier value with nested structure."""
    namespace: NamespaceIdentifier = Field(..., description="Namespace identifier")
    name: str = Field(..., description="Identifier name")
    type: Optional[str] = Field(default="Linked", description="Identifier type")
    server: Optional[str] = Field(default=None, description="Server URL")

class IdentifierField(BaseModel):
    """Identifier field with nested value."""
    value: IdentifierValue = Field(..., description="Identifier value")
    ancestors: Optional[Any] = Field(default=None, description="Ancestor entities", exclude=True)


class AssociatedDiagnosisCategoryField(BaseModel):
    """Associated diagnosis categories field — one harmonized PV value."""
    value: str = Field(..., description="Harmonized diagnosis category value")
    ancestors: Optional[List[str]] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description=(
            "Present only when value was promoted from a field_mappings alias; "
            "paths like unharmonized.dcc_associated_diagnosis_categories_1."
        ),
    )


class SampleDiagnosisCategoryField(BaseModel):
    """Sample-only singular diagnosis_category (response).

    ``ancestors`` is serialized when set (promoted field_mappings alias only).
    Do not reuse this model on subject or other entities.
    """

    model_config = ConfigDict(extra="forbid")

    value: str = Field(..., description="Diagnosis category value shown on the sample")
    ancestors: Optional[List[str]] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description=(
            "Present only when value was promoted from a field_mappings alias; "
            "paths like unharmonized.dcc_diagnosis_category_1. Omitted when unset."
        ),
    )


class SampleMetadata(CommonMetadata):
    """Sample metadata model."""
    disease_phase: Optional[ValueField] = None
    anatomical_sites: Optional[List[ValueField]] = None
    library_selection_method: Optional[ValueField] = None
    library_strategy: Optional[ValueField] = None
    library_source_material: Optional[ValueField] = None
    preservation_method: Optional[ValueField] = None
    tumor_grade: Optional[ValueField] = None
    specimen_molecular_analyte_type: Optional[ValueField] = None
    tissue_type: Optional[ValueField] = None
    tumor_classification: Optional[ValueField] = None
    age_at_diagnosis: Optional[IntegerValueField] = None
    age_at_collection: Optional[IntegerValueField] = None
    tumor_tissue_morphology: Optional[ValueField] = None
    depositions: Optional[List[DepositionAccession]] = None
    diagnosis: Optional[List[DiagnosisField]] = None
    diagnosis_category: Optional[SampleDiagnosisCategoryField] = None
    unharmonized: Optional[Dict[str, Any]] = Field(
        None,
        description="Unharmonized metadata fields"
    )
    identifiers: Optional[List[IdentifierField]] = None


class FileIdentifier(BaseModel):
    """File identifier model."""
    namespace: NamespaceIdentifier = Field(..., description="Namespace identifier")
    name: str = Field(..., description="File name", examples=["File001.txt"])


class FileChecksums(BaseModel):
    """File checksums model."""
    md5: Optional[str] = None


class FileMetadata(CommonMetadata):
    """File metadata model."""
    type: Optional[UnharmonizedField] = None
    size: Optional[UnharmonizedField] = None
    checksums: Optional[UnharmonizedField] = None
    description: Optional[UnharmonizedField] = None
    unharmonized: Optional[Dict[str, UnharmonizedField]] = Field(
        None,
        description="Unharmonized metadata fields"
    )


# ============================================================================
# Entity Models
# ============================================================================

# ============================================================================
# Nested Structure Models for CCDI-DCC Format
# ============================================================================

class SubjectId(BaseModel):
    """Subject identifier with nested namespace."""
    namespace: NamespaceIdentifier = Field(..., description="Namespace identifier")
    name: str = Field(..., description="Subject name (participant ID)")

class MetadataField(BaseModel):
    """Metadata field with value and ancestors."""
    value: Any = Field(..., description="Field value")
    ancestors: Optional[List[str]] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description="Present when this value was transformed from an unharmonized field",
    )

class AssociatedDiagnosisField(BaseModel):
    """Associated diagnosis field with detailed structure."""
    value: str = Field(..., description="Diagnosis ID")
    ancestors: Optional[Any] = Field(default=None, description="Ancestor entities", exclude=True)
    comment: Optional[str] = Field(default=None, description="Comment")


class SubjectMetadata(BaseModel):
    """Subject metadata with nested field structure."""
    sex: Optional[MetadataField] = None
    race: Optional[List[MetadataField]] = None
    ethnicity: Optional[MetadataField] = None
    identifiers: Optional[List[IdentifierField]] = None
    associated_diagnoses: Optional[List[AssociatedDiagnosisField]] = None
    associated_diagnosis_categories: Optional[AssociatedDiagnosisCategoryField] = None
    unharmonized: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Unharmonized metadata fields"
    )
    vital_status: Optional[MetadataField] = None
    age_at_vital_status: Optional[MetadataField] = None
    depositions: Optional[List[DepositionAccession]] = None

class Subject(BaseModel):
    """Subject model with nested CCDI-DCC structure."""
    model_config = ConfigDict(extra="allow")
    
    # Required fields for CCDI-DCC format
    id: SubjectId = Field(..., description="Subject identifier with nested namespace")
    kind: str = Field(default="Participant", description="Entity kind")
    metadata: SubjectMetadata = Field(..., description="Subject metadata")
    gateways: List[Any] = Field(
        default_factory=list,
        exclude=True,  # Exclude from serialization but keep as placeholder in code
        description="Gateway access information (placeholder - excluded from responses)"
    )
    
    # Allow any additional fields to be added dynamically
    def __init__(self, **data):
        # Set defaults if not provided
        if 'kind' not in data:
            data['kind'] = "Participant"
        if 'gateways' not in data:
            data['gateways'] = []
        super().__init__(**data)


class Sample(BaseModel):
    """Sample model with proper structure."""
    model_config = ConfigDict(extra="allow")
    
    id: SampleIdentifier = Field(..., description="Sample identifier")
    subject: Optional[SubjectId] = Field(default=None, description="Subject reference")
    metadata: SampleMetadata = Field(..., description="Sample metadata")
    gateways: List[Any] = Field(
        default_factory=list,
        exclude=True,  # Exclude from serialization but keep as placeholder in code
        description="Gateway access information (placeholder - excluded from responses)"
    )
    
    # Allow any additional fields to be added dynamically
    def __init__(self, **data):
        # Set defaults if not provided
        if 'gateways' not in data:
            data['gateways'] = []
        super().__init__(**data)


class File(BaseModel):
    """Flexible file model that can contain any fields."""
    model_config = ConfigDict(extra="allow")
    
    # Allow any additional fields to be added dynamically
    def __init__(self, **data):
        super().__init__(**data)


class Organization(BaseModel):
    """Organization model."""
    identifier: str = Field(..., description="Organization identifier")
    name: str = Field(..., description="Organization name")
    metadata: Optional[Dict[str, Any]] = None


class NamespaceMetadata(CommonMetadata):
    """Namespace metadata model."""
    model_config = ConfigDict()  # Don't exclude None values - include null in JSON response
    
    study_short_title: Optional[Dict[str, str]] = None  # Format: {"value": "string"} or null
    study_name: Optional[Dict[str, str]] = None  # Format: {"value": "string"} or null
    study_funding_id: Optional[List[Dict[str, str]]] = None  # Format: [{"value": "string"}] or null
    study_id: Optional[Dict[str, str]] = None  # Format: {"value": "string"} or null
    # depositions inherited from CommonMetadata as Optional[List[DepositionAccession]]
    unharmonized: Optional[Dict[str, UnharmonizedField]] = Field(
        None,
        exclude=True,  # Exclude from serialization but keep as placeholder in code
        description="Unharmonized metadata fields (placeholder - excluded from responses)"
    )


class Namespace(BaseModel):
    """Namespace model."""
    id: NamespaceIdentifier = Field(..., description="Namespace identifier")
    description: str = Field(..., description="Namespace description")
    contact_email: str = Field(..., description="Support email address")
    metadata: Optional[NamespaceMetadata] = None


# ============================================================================
# Response Models
# ============================================================================

class Summary(BaseModel):
    """Summary response model."""
    # TODO: Define summary fields based on requirements
    total_count: int = Field(..., description="Total entity count")
    # Add more summary fields as needed


class CountResult(BaseModel):
    """Count result for by-field counting."""
    value: str = Field(..., description="Field value")
    count: int = Field(..., description="Count for this value")


class CountResponse(BaseModel):
    """Generic count response for field counting."""
    total: int = Field(default=0, description="Total counts of all unique participants")
    missing: int = Field(default=0, description="Count of unique participants with null value in the field")
    values: List[CountResult] = Field(default_factory=list, description="Count results for field values")


class SummaryCounts(BaseModel):
    """Summary counts structure."""
    total: int = Field(..., description="Total entity count")

class SummaryResponse(BaseModel):
    """Generic summary response model."""
    counts: SummaryCounts = Field(..., description="Summary counts")


class SubjectsResponse(BaseModel):
    """Flexible subjects list response that can accommodate any subject structure."""
    model_config = ConfigDict(extra="allow")
    
    subjects: List[Subject] = Field(..., description="List of subjects with flexible structure")
    # gateways field kept as placeholder in code but excluded from responses
    gateways: Optional[Dict[str, NamedGateway]] = Field(
        None,
        exclude=True,  # Exclude from serialization but keep as placeholder in code
        description="Named gateways referenced by subjects (placeholder - excluded from responses)"
    )


class SamplesResponse(BaseModel):
    """Flexible samples list response that can accommodate any sample structure."""
    model_config = ConfigDict(extra="allow")
    
    summary: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Summary information with counts"
    )
    data: List[Sample] = Field(..., description="List of samples with flexible structure")
    gateways: Optional[List[NamedGateway]] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description="Named gateways for this list response (non-empty sample lists only)",
    )


class FilesResponse(BaseModel):
    """Flexible files list response that can accommodate any file structure."""
    model_config = ConfigDict(extra="allow")
    
    files: List[File] = Field(..., description="List of files with flexible structure")
    # gateways field kept as placeholder in code but excluded from responses
    gateways: Optional[Dict[str, NamedGateway]] = Field(
        None,
        description="Named gateways referenced by files (placeholder - excluded from responses)"
    )
    
    def model_dump(self, **kwargs):
        """Override model_dump to exclude gateways from serialization."""
        data = super().model_dump(**kwargs)
        data.pop('gateways', None)
        return data


class SubjectResponse(BaseModel):
    """Subject response with nested structure matching CCDI-DCC format."""
    model_config = ConfigDict(extra="allow")
    
    # Top-level response structure
    summary: Optional[Dict[str, Any]] = Field(None, description="Summary statistics")
    data: List[Subject] = Field(..., description="List of subjects with nested structure")
    gateways: Optional[List[NamedGateway]] = Field(
        default=None,
        exclude_if=lambda v: v is None,
        description="Named gateways for this list response (non-empty subject lists only)",
    )
    
    # Pagination removed - no longer included in responses
    # pagination: Optional[Any] = Field(None, description="Pagination information")


class SampleResponse(BaseModel):
    """Flexible sample response that can handle both single samples and lists with pagination."""
    model_config = ConfigDict(extra="allow")
    
    # For single sample responses
    # sample: Optional[Sample] = Field(None, description="Single sample details")
    
    # For multiple sample responses  
    samples: Optional[List[Sample]] = Field(None, description="List of samples")
    
    # Common fields
    # gateways field kept as placeholder in code but excluded from responses
    gateways: Optional[Dict[str, NamedGateway]] = Field(
        None,
        description="Named gateways referenced by samples (placeholder - excluded from responses)"
    )
    
    # For paginated responses
    pagination: Optional[Any] = Field(None, description="Pagination information")
    
    def model_dump(self, **kwargs):
        """Override model_dump to exclude gateways from serialization."""
        data = super().model_dump(**kwargs)
        data.pop('gateways', None)
        return data


class FileResponse(BaseModel):
    """Flexible file response that can handle both single files and lists with pagination."""
    model_config = ConfigDict(extra="allow")
    
    # For single file responses
    file: Optional[File] = Field(None, description="Single file details")
    
    # For multiple file responses
    files: Optional[List[File]] = Field(None, description="List of files")
    
    # Common fields
    # gateways field kept as placeholder in code but excluded from responses
    gateways: Optional[Dict[str, NamedGateway]] = Field(
        None,
        description="Named gateways referenced by files (placeholder - excluded from responses)"
    )
    
    # For paginated responses
    pagination: Optional[Any] = Field(None, description="Pagination information")
    
    def model_dump(self, **kwargs):
        """Override model_dump to exclude gateways from serialization."""
        data = super().model_dump(**kwargs)
        data.pop('gateways', None)
        return data


class SubjectCountResponse(BaseModel):
    """Subject count by field response."""
    results: List[CountResult] = Field(..., description="Count results")


class SampleCountResponse(BaseModel):
    """Sample count by field response."""
    results: List[CountResult] = Field(..., description="Count results")


class FileCountResponse(BaseModel):
    """File count by field response."""
    results: List[CountResult] = Field(..., description="Count results")


class FieldDescriptionsResponse(BaseModel):
    """Field descriptions response."""
    fields: Dict[str, FieldDescription] = Field(
        ...,
        description="Available metadata fields"
    )


class MetadataFieldsResponse(BaseModel):
    """Metadata fields response."""
    harmonized: List[str] = Field(..., description="List of harmonized field names")
    unharmonized: List[str] = Field(..., description="List of unharmonized field names")


class NamespacesResponse(BaseModel):
    """Namespaces list response."""
    namespaces: List[Namespace] = Field(..., description="List of namespaces")


class NamespaceResponse(BaseModel):
    """Single namespace response."""
    namespace: Namespace = Field(..., description="Namespace details")


class OrganizationsResponse(BaseModel):
    """Organizations list response."""
    organizations: List[Organization] = Field(..., description="List of organizations")


class OrganizationResponse(BaseModel):
    """Single organization response."""
    organization: Organization = Field(..., description="Organization details")


class Information(BaseModel):
    """Server information model."""
    name: str = Field(..., description="Server name")
    version: str = Field(..., description="Server version")
    description: Optional[str] = None
    contact_email: str = Field(..., description="Contact email")


class InformationResponse(BaseModel):
    """Information response."""
    information: Information = Field(..., description="Server information")
