"""
Sample service for the CCDI Federation Service.

This module provides business logic for sample operations,
including caching, validation, and coordination between
repositories and API endpoints.
"""

from typing import List, Dict, Any, Optional, Tuple, Union
from neo4j import AsyncSession

from app.core.config import Settings
from app.core.logging import get_logger
from app.core.cache import CacheService
from app.lib.field_allowlist import FieldAllowlist
from app.models.dto import Sample, CountResponse, SummaryResponse
from app.models.errors import NotFoundError, ValidationError
from app.repositories.sample import SampleRepository
from app.core.pagination import floor_total_to_page_size
from app.db.memgraph import DatabaseConnectionError
from neo4j.exceptions import ServiceUnavailable, TransientError, SessionExpired

logger = get_logger(__name__)


class SampleService:
    """Service for sample business logic."""
    
    def __init__(
        self,
        session: AsyncSession,
        allowlist: FieldAllowlist,
        settings: Settings,
        cache_service: Optional[CacheService] = None
    ):
        """Initialize service with dependencies."""
        self.repository = SampleRepository(session, allowlist, settings)
        self.settings = settings
        self.cache_service = cache_service
        
    async def get_samples(
        self,
        filters: Dict[str, Any],
        offset: int = 0,
        limit: int = 20,
        return_total: bool = False
    ) -> Union[List[Sample], Tuple[List[Sample], int]]:
        """
        Get paginated list of samples with filtering.
        
        Args:
            filters: Dictionary of field filters
            offset: Number of records to skip
            limit: Maximum number of records to return
            return_total: If True, also return total count (same as summary.counts.all)
                         using the same filter state as the list query when possible.
        
        Returns:
            List of Sample objects, or (List of Sample objects, total_count) when return_total=True
        """
        logger.debug(
            "Getting samples",
            filters=filters,
            offset=offset,
            limit=limit,
            return_total=return_total
        )
        
        # Validate pagination limits
        if limit > self.settings.pagination.max_page_size:
            limit = self.settings.pagination.max_page_size
            logger.debug(
                "Limiting page size",
                requested=limit,
                max_allowed=self.settings.pagination.max_page_size
            )
        
        # Get base URL from settings
        base_url = self.settings.identifier_server_url.rstrip("/") if hasattr(self.settings, 'identifier_server_url') and self.settings.identifier_server_url else None
        
        # Get data from repository (optionally with total from same filter state)
        try:
            result = await self.repository.get_samples(
                filters, offset, limit, base_url=base_url, return_total=return_total
            )
        except (DatabaseConnectionError, ServiceUnavailable, TransientError, SessionExpired, ConnectionError, TimeoutError) as e:
            # Operational DB failure (connection lost, memory-limit OOM, timeout, transient) ->
            # HTTP 200 + empty data, NOT 404 (aligned with file/subject; feedback_db_error_empty_200).
            # Validation errors (InvalidParametersError/UnsupportedFieldError) are NOT caught here
            # and still surface as 400; genuine query bugs (ClientError) are not caught either.
            logger.error(
                "Operational database error while fetching samples - returning empty result",
                error=str(e),
                error_type=type(e).__name__,
                filters=filters,
                offset=offset,
                limit=limit,
                is_operational_db_error=True,
                aws_cloudwatch_alert=True,
            )
            return ([], 0) if return_total else []
        
        if return_total and isinstance(result, tuple):
            samples, total_count = result
            logger.info(
                "Retrieved samples with total",
                count=len(samples),
                total_count=total_count,
                offset=offset,
                limit=limit
            )
            return (samples, floor_total_to_page_size(total_count, len(samples)))
        if return_total:
            # Repository did not return total (its paired count sub-query failed on
            # any of the case1/case3/sf-only/pf-only paths); fall back to summary
            summary_result = await self.get_samples_summary(filters)
            total_count = summary_result.counts.total
            samples = result
            logger.info(
                "Retrieved samples with total from summary",
                count=len(samples),
                total_count=total_count,
                offset=offset,
                limit=limit
            )
            return (samples, floor_total_to_page_size(total_count, len(samples)))
        samples = result
        logger.info(
            "Retrieved samples",
            count=len(samples),
            offset=offset,
            limit=limit
        )
        return samples
    
    async def get_sample_by_identifier(
        self,
        organization: str,
        namespace: str,
        name: str
    ) -> Sample:
        """
        Get a specific sample by organization, namespace, and name.
        
        Args:
            organization: Organization identifier
            namespace: Namespace identifier  
            name: Sample name/identifier
            
        Returns:
            Sample object
            
        Raises:
            NotFoundError: If sample is not found
        """
        logger.debug(
            "Getting sample by identifier",
            organization=organization,
            namespace=namespace,
            name=name
        )
        
        # Validate parameters
        self._validate_identifier_params(organization, namespace, name)
        
        # Get base URL from settings
        base_url = self.settings.identifier_server_url.rstrip("/") if hasattr(self.settings, 'identifier_server_url') and self.settings.identifier_server_url else None
        
        # Get from repository
        sample = await self.repository.get_sample_by_identifier(organization, namespace, name, base_url=base_url)
        
        if not sample:
            raise NotFoundError("Samples")
        
        logger.info(
            "Retrieved sample by identifier",
            organization=organization,
            namespace=namespace,
            name=name,
            sample_data=getattr(sample, 'id', str(sample)[:50])  # Flexible logging
        )
        
        return sample
    
    async def count_samples_by_field(
        self,
        field: str
    ) -> CountResponse:
        """
        Count samples grouped by a specific field value.

        Counts are always unfiltered: ``GET /sample/by/{field}/count`` rejects
        every query parameter, so there is no filter state to apply.

        Args:
            field: Field to group by and count

        Returns:
            CountResponse with field counts
        """
        logger.debug("Counting samples by field", field=field)

        # Check cache first
        cache_key = None
        if self.cache_service:
            cache_key = self._build_cache_key("sample_count", field, {})
            cached_result = await self.cache_service.get(cache_key)
            if cached_result:
                logger.debug("Returning cached sample count", field=field)
                return CountResponse(**cached_result)

        # Get counts from repository
        result = await self.repository.count_samples_by_field(field)
        
        # Build response
        response = CountResponse(
            total=result.get("total", 0),
            missing=result.get("missing", 0),
            values=result.get("values", [])
        )
        
        # Cache result
        if self.cache_service and cache_key:
            await self.cache_service.set(
                cache_key,
                response.model_dump(),
                ttl=self.settings.cache.count_ttl
            )
        
        logger.info(
            "Completed sample count by field",
            field=field,
            total=response.total,
            missing=response.missing,
            values_count=len(response.values)
        )
        
        return response
    
    async def get_samples_summary(
        self,
        filters: Dict[str, Any]
    ) -> SummaryResponse:
        """
        Get summary statistics for samples.
        
        Args:
            filters: Filters to apply
            
        Returns:
            SummaryResponse with summary statistics
        """
        logger.debug("Getting samples summary", filters=filters)
        
        # Check cache first
        cache_key = None
        if self.cache_service:
            cache_key = self._build_cache_key("sample_summary", None, filters)
            cached_result = await self.cache_service.get(cache_key)
            if cached_result:
                logger.debug("Returning cached samples summary")
                return SummaryResponse(**cached_result)
        
        # Get summary from repository
        try:
            summary_data = await self.repository.get_samples_summary(filters)
        except (DatabaseConnectionError, ServiceUnavailable, TransientError, SessionExpired, ConnectionError, TimeoutError) as e:
            # Operational DB failure -> empty summary (total 0) so the endpoint returns HTTP 200,
            # NOT 404 (aligned with file/subject; feedback_db_error_empty_200).
            from app.models.dto import SummaryCounts
            logger.error(
                "Operational database error while fetching samples summary - returning empty summary",
                error=str(e),
                error_type=type(e).__name__,
                filters=filters,
                is_operational_db_error=True,
                aws_cloudwatch_alert=True,
            )
            return SummaryResponse(counts=SummaryCounts(total=0))
        
        # Transform repository format to response format
        from app.models.dto import SummaryCounts
        # Repository returns {"counts": {"total": ...}} or {"total_count": ...} (for filtered case)
        # Handle case where repository returns empty list (shouldn't happen, but be defensive)
        if isinstance(summary_data, list):
            logger.warning("Repository returned list instead of dict for summary", summary_data=summary_data)
            total_count = 0
        elif "counts" in summary_data:
            total_count = summary_data["counts"].get("total", 0)
        else:
            total_count = summary_data.get("total_count", 0)
        
        response = SummaryResponse(
            counts=SummaryCounts(total=total_count)
        )
        
        # Cache result
        if self.cache_service and cache_key:
            await self.cache_service.set(
                cache_key,
                response.model_dump(),
                ttl=self.settings.cache.summary_ttl
            )
        
        logger.info(
            "Completed samples summary",
            total_count=response.counts.total
        )
        
        return response
    
    async def get_samples_for_diagnosis_endpoint(
        self,
        filters: Dict[str, Any],
        offset: int = 0,
        limit: int = 20,
    ) -> Tuple[List[Sample], int]:
        """
        Dedicated service path for /sample-diagnosis that avoids summary endpoint query.
        """
        base_url = (
            self.settings.identifier_server_url.rstrip("/")
            if hasattr(self.settings, "identifier_server_url") and self.settings.identifier_server_url
            else None
        )

        try:
            samples, total_count = await self.repository.get_samples_for_diagnosis_endpoint(
                filters=filters,
                offset=offset,
                limit=limit,
                base_url=base_url,
            )
            return samples, floor_total_to_page_size(total_count, len(samples))
        except (DatabaseConnectionError, ServiceUnavailable, TransientError, SessionExpired, ConnectionError, TimeoutError) as e:
            # Experimental /sample-diagnosis route (unstable). Behavior change: an operational
            # DB failure now returns HTTP 200 + empty data, the same as /sample (get_samples),
            # instead of 404. Validation errors and genuine query bugs (ClientError) are not
            # caught here and keep their existing handling.
            logger.error(
                "Operational database error while fetching diagnosis samples - returning empty result",
                error=str(e),
                error_type=type(e).__name__,
                filters=filters,
                offset=offset,
                limit=limit,
                is_operational_db_error=True,
                aws_cloudwatch_alert=True,
            )
            return [], 0
        
    def _validate_identifier_params(self, organization: str, namespace: str, name: str) -> None:
        """
        Validate identifier parameters.
        
        Args:
            organization: Organization identifier
            namespace: Namespace identifier
            name: Sample name
            
        Raises:
            ValidationError: If parameters are invalid
        """
        if not organization or not organization.strip():
            raise ValidationError("Organization identifier cannot be empty")
        
        if not namespace or not namespace.strip():
            raise ValidationError("Namespace identifier cannot be empty")
        
        if not name or not name.strip():
            raise ValidationError("Sample name cannot be empty")
        
        # Check for invalid characters (do not echo user input in the error message)
        for param_name, param_value in [("organization", organization), ("namespace", namespace), ("name", name)]:
            if any(char in param_value for char in [".", "/", "\\", " "]):
                raise ValidationError(f"Invalid characters in {param_name}")
    
    def _build_cache_key(
        self,
        operation: str,
        field: Optional[str],
        filters: Dict[str, Any]
    ) -> str:
        """
        Build cache key for caching results.
        
        Args:
            operation: Type of operation (count, summary, etc.)
            field: Field name for count operations
            filters: Applied filters
            
        Returns:
            Cache key string
        """
        # Sort filters for consistent cache keys
        filter_items = sorted(filters.items()) if filters else []
        filter_str = "|".join([f"{k}:{v}" for k, v in filter_items])
        
        if field:
            return f"{operation}:{field}:{filter_str}"
        else:
            return f"{operation}:{filter_str}"
