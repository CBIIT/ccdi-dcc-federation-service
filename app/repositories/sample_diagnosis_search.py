"""
Sample repository diagnosis-search summary.

The list path for /sample and /sample-diagnosis is get_samples() / Case 3.
This mixin supplies the summary count used when that list count is unavailable.
"""

from typing import Any, Dict

from app.core.field_mappings import (
    is_database_only_value,
    is_null_mapped_value,
    reverse_map_field_value,
)
from app.core.sample_unharmonized import is_rejected_harmonized_filter_value
from app.core.logging import get_logger
from app.core.sample_unharmonized import is_rejected_harmonized_filter_value
from app.repositories.subject_diagnosis_cypher import (
    add_diagnosis_search_params,
    diagnosis_category_contains_predicate,
    diagnosis_search_predicate,
)

logger = get_logger(__name__)


class SampleDiagnosisSearch:
    """Mixin providing the diagnosis-search summary query for SampleRepository."""

    async def _get_samples_summary_diagnosis_search(
        self,
        filters: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Summary count for diagnosis-search-only filters.

        Returns the number of sample-study pairs that have a matching diagnosis.
        """
        params = {}
        param_counter = 0

        diagnosis_search_term = filters.get("_diagnosis_search")

        # Handle disease_phase filter if present - CRITICAL: Apply early to avoid cartesian product explosion
        # This prevents collecting all diagnoses then filtering, which creates (samples × studies × diagnoses) rows
        disease_phase_filter_condition = ""
        disease_phase_param_name = None
        if "disease_phase" in filters:
            disease_phase_value = filters["disease_phase"]
            # Validate disease_phase value
            if is_rejected_harmonized_filter_value(
                "disease_phase", disease_phase_value, is_database_only_value
            ) or is_null_mapped_value("disease_phase", disease_phase_value):
                logger.info("Invalid disease_phase value - returning empty results", value=disease_phase_value)
                return {"counts": {"total": 0}}
            
            # Apply reverse mapping for filtering (API value -> DB value(s))
            reverse_mapped = reverse_map_field_value("disease_phase", disease_phase_value)
            if isinstance(reverse_mapped, list):
                # Multiple DB values map to this API value - use IN clause
                param_counter += 1
                dp_param = f"param_{param_counter}"
                params[dp_param] = reverse_mapped
                disease_phase_param_name = dp_param
                disease_phase_filter_condition = f" AND dx.disease_phase IN ${dp_param}"
            else:
                param_counter += 1
                dp_param = f"param_{param_counter}"
                params[dp_param] = reverse_mapped
                disease_phase_param_name = dp_param
                disease_phase_filter_condition = f" AND dx.disease_phase = ${dp_param}"
             
        # Handle other diagnosis field filters (tumor_grade, tumor_classification, etc.)
        additional_diagnosis_filters = []
        
        # Handle tumor_grade filter
        if "tumor_grade" in filters:
            tumor_grade_value = filters["tumor_grade"]
            param_counter += 1
            tg_param = f"param_{param_counter}"
            params[tg_param] = tumor_grade_value
            additional_diagnosis_filters.append(f"dx.tumor_grade = ${tg_param}")
        
        # Handle tumor_classification filter (sample node)
        tumor_classification_filter = None
        if "tumor_classification" in filters:
            tumor_classification_value = filters["tumor_classification"]
            if is_null_mapped_value("tumor_classification", tumor_classification_value) or is_database_only_value("tumor_classification", tumor_classification_value):
                logger.info("Invalid tumor_classification value - returning empty results", value=tumor_classification_value)
                return {"counts": {"total": 0}}
            reverse_mapped = reverse_map_field_value("tumor_classification", tumor_classification_value)
            param_counter += 1
            tc_param = f"param_{param_counter}"
            params[tc_param] = reverse_mapped if reverse_mapped else tumor_classification_value
            if isinstance(params[tc_param], list):
                tumor_classification_filter = f"sa.tumor_spatial_extent IN ${tc_param}"
            else:
                tumor_classification_filter = f"sa.tumor_spatial_extent = ${tc_param}"
        
        # Handle tumor_tissue_morphology filter
        if "tumor_tissue_morphology" in filters:
            tumor_tissue_morphology_value = filters["tumor_tissue_morphology"]
            param_counter += 1
            ttm_param = f"param_{param_counter}"
            params[ttm_param] = tumor_tissue_morphology_value
            additional_diagnosis_filters.append(f"dx.tumor_tissue_morphology = ${ttm_param}")
        
        # Handle age_at_diagnosis filter
        if "age_at_diagnosis" in filters:
            age_at_diagnosis_value = filters["age_at_diagnosis"]
            try:
                age_int = int(age_at_diagnosis_value) if age_at_diagnosis_value is not None else None
            except (ValueError, TypeError):
                age_int = age_at_diagnosis_value
            param_counter += 1
            aad_param = f"param_{param_counter}"
            params[aad_param] = age_int
            additional_diagnosis_filters.append(f"toInteger(dx.age_at_diagnosis) = ${aad_param}")

        # Handle diagnosis_category filter (AND on same diagnosis node as search).
        # Same semantics as GET /subject-diagnosis associated_diagnosis_categories: substring on full field.
        if "diagnosis_category" in filters:
            diag_cat_value = filters["diagnosis_category"]
            if isinstance(diag_cat_value, str) and (dc_stripped := diag_cat_value.strip()):
                params["diag_category_contains_term"] = dc_stripped
                additional_diagnosis_filters.append(diagnosis_category_contains_predicate("dx"))

        if diagnosis_search_term:
            add_diagnosis_search_params(params, diagnosis_search_term)
            diagnosis_search_filter_condition = diagnosis_search_predicate("dx")
        elif disease_phase_filter_condition or additional_diagnosis_filters:
            diagnosis_search_filter_condition = "true"
        else:
            return {"counts": {"total": 0}}

        # Handle identifiers filter if present
        identifiers_early_filter = None
        if "identifiers" in filters:
            identifiers_value = filters["identifiers"]
            if identifiers_value:
                if isinstance(identifiers_value, str) and "||" in identifiers_value:
                    identifiers_list = [i.strip() for i in identifiers_value.split("||")]
                    identifiers_list = [i for i in identifiers_list if i]
                    identifiers_value = identifiers_list if identifiers_list else None
                
                if identifiers_value:
                    param_counter += 1
                    id_param = f"param_{param_counter}"
                    params[id_param] = identifiers_value
                    if isinstance(identifiers_value, list):
                        identifiers_early_filter = f"sa.sample_id IN ${id_param}"
                    else:
                        identifiers_early_filter = f"sa.sample_id = ${id_param}"
        
        # Handle depositions filter
        depositions_study_filter = ""
        depositions_sid_filter_summary = ""
        if "depositions" in filters:
            dep_value = filters["depositions"]
            if isinstance(dep_value, str) and "||" in dep_value:
                dep_list = [d.strip() for d in dep_value.split("||") if d.strip()]
                dep_list = [d for d in dep_list if d]
                if len(dep_list) > 1:
                    param_counter += 1
                    dep_param = f"param_{param_counter}"
                    params[dep_param] = dep_list
                    depositions_study_filter = f" AND st.study_id IN ${dep_param}"
                    depositions_sid_filter_summary = f" AND sid IN ${dep_param}"
                elif len(dep_list) == 1:
                    param_counter += 1
                    dep_param = f"param_{param_counter}"
                    params[dep_param] = dep_list[0]
                    depositions_study_filter = f" AND st.study_id = ${dep_param}"
                    depositions_sid_filter_summary = f" AND sid = ${dep_param}"
            else:
                param_counter += 1
                dep_param = f"param_{param_counter}"
                params[dep_param] = dep_value
                depositions_study_filter = f" AND st.study_id = ${dep_param}"
                depositions_sid_filter_summary = f" AND sid = ${dep_param}"
        
        # Build WHERE clause for depositions filter in summary query
        depositions_where_clause_summary = f"WHERE {depositions_sid_filter_summary.replace(' AND ', '')}" if depositions_sid_filter_summary else ""
        
        # Build optimized summary query
        sa_where_parts = ["sa.sample_id IS NOT NULL", "trim(toString(sa.sample_id)) <> ''"]
        if identifiers_early_filter:
            sa_where_parts.append(identifiers_early_filter)
        if tumor_classification_filter:
            sa_where_parts.append(tumor_classification_filter)
        sa_where_clause = " AND ".join(sa_where_parts)
        
        # Build complete diagnosis filter WHERE clause with proper parentheses
        # CRITICAL: Parenthesize correctly to ensure AND binds with the entire OR expression
        # Structure: WHERE ((search_condition) OR (comment_condition)) AND disease_phase_filter
        diagnosis_where_clause_summary = f"""(
            {diagnosis_search_filter_condition}
        )"""

        if disease_phase_filter_condition:
            # disease_phase_filter_condition already contains " AND dx.disease_phase..."
            diagnosis_where_clause_summary += disease_phase_filter_condition
             
        # Add additional diagnosis field filters
        if additional_diagnosis_filters:
            diagnosis_where_clause_summary += " AND " + " AND ".join(additional_diagnosis_filters)
        
        cypher_summary = f"""
        MATCH (sa:sample)
        WHERE {sa_where_clause}
        
        // collect study ids from both paths
        OPTIONAL MATCH (sa)-[:of_sample]->(:cell_line)-[:of_cell_line]->(st1:study)
        WITH sa, collect(DISTINCT st1.study_id) AS st1_list
        
        OPTIONAL MATCH (sa)-[:of_sample]->(:participant)-[:of_participant]->(:consent_group)-[:of_consent_group]->(st2:study)
        WITH sa, st1_list, collect(DISTINCT st2.study_id) AS st2_list
        
        // combine and drop nulls; unwind to ensure sample matches a study (one row per pair)
        WITH sa, [id IN (st1_list + st2_list) WHERE id IS NOT NULL | id] AS combined_ids
        UNWIND combined_ids AS sid
        MATCH (st:study {{study_id: sid}})
        {depositions_where_clause_summary}
        
        // collect ALL diagnoses that match search + phase (per sample-study pair)
        // CRITICAL OPTIMIZATION: Filter in OPTIONAL MATCH WHERE clause to avoid cartesian product
        // 
        // IMPORTANT: We collect ALL matching diagnoses per (sample_id, study_id) pair, not just one.
        // The WHERE clause uses CONTAINS (case-insensitive) which matches both exact and partial matches.
        // All matching diagnoses are collected and counted.
        OPTIONAL MATCH (sa)<-[:of_diagnosis]-(dx:diagnosis)
        WHERE {diagnosis_where_clause_summary}
        WITH sa, st, collect(DISTINCT dx) AS diagnoses
        
        // require that at least one diagnosis matches
        WHERE size(diagnoses) > 0
        
        // Count distinct (sample_id, study_id) pairs
        WITH DISTINCT sa.sample_id AS sample_id, st.study_id AS study_id
        RETURN count(*) AS total_count
        """.strip()
        
        logger.info(
            "Executing optimized summary query for diagnosis search",
            cypher=cypher_summary[:300],
            params={k: v for k, v in params.items() if k != "diagnosis_search_term_lower"}
        )
        
        try:
            result = await self.session.run(cypher_summary, params)
            records = []
            async for record in result:
                records.append(dict(record))
            await result.consume()
            
            total_count = records[0].get("total_count", 0) if records else 0
            
            return {
                "counts": {
                    "total": total_count
                }
            }
        except Exception as e:
            logger.error("Error executing diagnosis search summary query", error=str(e), exc_info=True)
            # Return 0 on error (consistent with other summary methods)
            return {"counts": {"total": 0}}
