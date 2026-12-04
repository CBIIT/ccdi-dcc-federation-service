"""Build the details block for unharmonized metadata entries from metadata_fields.json."""

import json
import logging
import re
from collections.abc import Collection
from functools import lru_cache
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote

logger = logging.getLogger(__name__)

_CONFIG_PATH = (
    Path(__file__).resolve().parents[1] / "config_data" / "metadata_fields.json"
)
_NUMBERED_KEY = re.compile(r"(.+)_\d+")


@lru_cache(maxsize=1)
def _load_metadata_fields() -> dict[str, Any]:
    try:
        with _CONFIG_PATH.open(encoding="utf-8") as handle:
            return cast(dict[str, Any], json.load(handle))
    except Exception as exc:
        logger.warning(
            "Could not load metadata field config for unharmonized details; omitting details: %s",
            exc,
        )
        return {}


def _entity_fields(entity: str) -> list[Any]:
    root = _load_metadata_fields()
    if not isinstance(root, dict):
        return []
    section = root.get(entity, {})
    if not isinstance(section, dict):
        return []
    fields = section.get("fields", [])
    return fields if isinstance(fields, list) else []


def _field_for_key(entity: str, key: str) -> dict[str, Any] | None:
    """Resolve a response unharmonized key to its metadata_fields.json entry.

    Paths are bare ``dcc_*`` / ``dcc_*_<n>`` (harmonized: false). Older configs
    that still use an ``unharmonized.`` prefix remain accepted.
    """
    fields = _entity_fields(entity)
    numbered = _NUMBERED_KEY.fullmatch(key)
    if numbered:
        bare = f"{numbered.group(1)}_<n>"
    else:
        bare = key
    wanted = (bare, f"unharmonized.{bare}")
    for field in fields:
        if isinstance(field, dict) and field.get("path") in wanted:
            return field
    return None


def build_unharmonized_details(
    entity: str, key: str, value: Any
) -> dict[str, str] | None:
    """Return method/harmonizer/url for one unharmonized key, or None when not configured."""
    field = _field_for_key(entity, key)
    if field is None or field.get("harmonized") is True:
        return None
    details = field.get("details")
    if details is None:
        return None
    if not isinstance(details, dict):
        logger.warning(
            "Skipping unharmonized details for %s.%s: details must be an object",
            entity,
            key,
        )
        return None
    template = details.get("url_template")
    if "url_template" in details and not isinstance(template, str):
        logger.warning(
            "Skipping unharmonized details for %s.%s: url_template must be a string",
            entity,
            key,
        )
        return None

    built: dict[str, str] = {}
    method = details.get("method")
    harmonizer = details.get("harmonizer")
    if isinstance(method, str):
        built["method"] = method
    if isinstance(harmonizer, str):
        built["harmonizer"] = harmonizer
    if isinstance(template, str) and value is not None:
        built["url"] = template.replace("{value}", quote(str(value), safe=""))
    return built or None


def attach_unharmonized_details(
    entity: str,
    unharmonized: dict[str, dict[str, Any]] | None,
) -> dict[str, dict[str, Any]] | None:
    """Copy each entry and add details where the config defines them."""
    if not unharmonized:
        return unharmonized
    attached: dict[str, dict[str, Any]] = {}
    for key, entry in unharmonized.items():
        if not isinstance(entry, dict):
            attached[key] = entry
            continue
        updated = dict(entry)
        details = build_unharmonized_details(entity, key, _link_value(entry))
        if details is not None:
            updated["details"] = details
        attached[key] = updated
    return attached


def _link_value(entry: dict[str, Any]) -> Any:
    """Value used to build the link: the harmonized PV for an alias entry, else the raw value.

    An alias entry (``owned`` with a ``comment``) holds the raw DB spelling in ``value``
    and the harmonized permissible value in ``comment``. Clinical Commons only knows
    the permissible value, so the link uses that.
    """
    comment = entry.get("comment")
    if entry.get("owned") is True and isinstance(comment, str) and comment:
        return comment
    return entry.get("value")


def clear_untransformed_category_methods(
    unharmonized: dict[str, Any] | None,
    key_prefix: str,
    transformed_keys: Collection[str] = (),
) -> None:
    """Keep details.method only on a diagnosis category token that was transformed.

    metadata_fields.json declares ``method: "Mapped"`` for every numbered category
    entry. A token counts as transformed when it is an alias (it carries ``comment``,
    its harmonized PV) or when it is named in ``transformed_keys`` (a case-only token
    the harmonized field points to through ``ancestors``). Every other entry keeps
    ``harmonizer`` and ``url`` but loses ``method``. Only keys that start with
    ``key_prefix`` are touched, so sex and other unharmonized keys keep their method.
    """
    if not unharmonized:
        return
    for key, entry in unharmonized.items():
        if not key.startswith(key_prefix) or not isinstance(entry, dict):
            continue
        if "comment" in entry or key in transformed_keys:
            continue
        details = entry.get("details")
        if isinstance(details, dict):
            details.pop("method", None)


def strip_category_ownership_fields(
    unharmonized: dict[str, Any] | None,
    key_prefix: str,
) -> None:
    """Remove ``comment`` and ``owned`` from numbered diagnosis-category entries.

    Call only after ``attach_unharmonized_details`` and
    ``clear_untransformed_category_methods``, which still need those fields to
    choose the link target and keep ``method: "Mapped"`` on aliases.
    """
    if not unharmonized:
        return
    for key, entry in unharmonized.items():
        if key.startswith(key_prefix) and isinstance(entry, dict):
            entry.pop("comment", None)
            entry.pop("owned", None)
