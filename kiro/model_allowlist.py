# -*- coding: utf-8 -*-
"""
Model allowlist shared by /v1/models, /v1/messages and /v1/chat/completions.

When ALLOWED_MODELS is set, the gateway only lists and only serves those models.
Everything else is refused up front, so a disallowed model never reaches account
selection or Kiro.
"""

from typing import Iterable, List, Optional

from kiro.model_resolver import normalize_model_name


def _canonical(name: str) -> str:
    return normalize_model_name(name or "").strip().lower()


def _allowed() -> List[str]:
    # Read at call time so tests (and a reloaded config) see the current value.
    from kiro.config import ALLOWED_MODELS
    return ALLOWED_MODELS


def is_model_allowed(model: Optional[str]) -> bool:
    """True when no allowlist is configured or the model is on it."""
    allowed = _allowed()
    if not allowed:
        return True
    return _canonical(model) in {_canonical(m) for m in allowed}


def filter_model_list(model_ids: Iterable[str]) -> List[str]:
    """Keep only allowed model ids (unchanged when no allowlist is configured)."""
    ids = list(model_ids)
    if not _allowed():
        return ids
    return [m for m in ids if is_model_allowed(m)]


def rejection_message(model: Optional[str]) -> str:
    return f"Model '{model}' is not available on this gateway. Allowed models: {', '.join(_allowed())}"
