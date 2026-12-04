# -*- coding: utf-8 -*-

# Kiro Gateway
# https://github.com/jwadow/kiro-gateway
# Copyright (C) 2025 Jwadow
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.

"""
Utility functions for Kiro Gateway.

Contains functions for fingerprint generation, header formatting,
and other common utilities.
"""

import hashlib
import json
import uuid
from typing import TYPE_CHECKING, List, Dict, Any, Optional, Tuple

from loguru import logger

if TYPE_CHECKING:
    from kiro.auth import KiroAuthManager


def get_machine_fingerprint() -> str:
    """
    Generates a unique machine fingerprint based on hostname and username.
    
    Used for User-Agent formation to identify a specific gateway installation.
    
    Returns:
        SHA256 hash of the string "{hostname}-{username}-kiro-gateway"
    """
    try:
        import socket
        import getpass
        
        hostname = socket.gethostname()
        username = getpass.getuser()
        unique_string = f"{hostname}-{username}-kiro-gateway"
        
        return hashlib.sha256(unique_string.encode()).hexdigest()
    except Exception as e:
        logger.warning(f"Failed to get machine fingerprint: {e}")
        return hashlib.sha256(b"default-kiro-gateway").hexdigest()


def get_kiro_headers(auth_manager: "KiroAuthManager", token: str) -> dict:
    """
    Builds headers for Kiro API requests.
    
    Includes all necessary headers for authentication and identification:
    - Authorization with Bearer token
    - User-Agent with fingerprint
    - AWS CodeWhisperer specific headers
    
    Args:
        auth_manager: Authentication manager for obtaining fingerprint
        token: Access token for authorization
    
    Returns:
        Dictionary with headers for HTTP request
    """
    fingerprint = auth_manager.fingerprint
    
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/x-amz-json-1.0",
        "x-amz-target": "AmazonCodeWhispererStreamingService.GenerateAssistantResponse",
        "User-Agent": f"aws-sdk-js/1.0.27 ua/2.1 os/win32#10.0.19044 lang/js md/nodejs#22.21.1 api/codewhispererstreaming#1.0.27 m/E KiroIDE-0.7.45-{fingerprint}",
        "x-amz-user-agent": f"aws-sdk-js/1.0.27 KiroIDE-0.7.45-{fingerprint}",
        "x-amzn-codewhisperer-optout": "true",
        "x-amzn-kiro-agent-mode": "vibe",
        "amz-sdk-invocation-id": str(uuid.uuid4()),
        "amz-sdk-request": "attempt=1; max=3",
    }


def generate_completion_id() -> str:
    """
    Generates a unique ID for chat completion.
    
    Returns:
        ID in format "chatcmpl-{uuid_hex}"
    """
    return f"chatcmpl-{uuid.uuid4().hex}"


def generate_conversation_id(messages: List[Dict[str, Any]] = None) -> str:
    """
    Generates a stable conversation ID based on message history.
    
    For truncation recovery, we need a stable ID that persists across requests
    in the same conversation. This is generated from a hash of key messages.
    
    If no messages provided, falls back to random UUID (for backward compatibility).
    
    Args:
        messages: List of messages in the conversation (optional)
    
    Returns:
        Stable conversation ID (16-char hex) or random UUID
    
    Example:
        >>> messages = [
        ...     {"role": "user", "content": "Hello"},
        ...     {"role": "assistant", "content": "Hi there!"}
        ... ]
        >>> conv_id = generate_conversation_id(messages)
        >>> # Same messages will always produce same ID
    """
    if not messages:
        # Fallback to random UUID for backward compatibility
        return str(uuid.uuid4())
    
    # Use first 3 messages + last message for stability
    # This ensures the ID stays the same as conversation grows,
    # but changes if the conversation history is different
    if len(messages) <= 3:
        key_messages = messages
    else:
        key_messages = messages[:3] + [messages[-1]]
    
    # Extract role and first 100 chars of content for hashing
    # This makes the hash stable even if content has minor formatting differences
    simplified_messages = []
    for msg in key_messages:
        role = msg.get("role", "unknown")
        content = msg.get("content", "")
        
        # Handle different content formats (string, list, dict)
        if isinstance(content, str):
            content_str = content[:100]
        elif isinstance(content, list):
            # For Anthropic-style content blocks
            content_str = json.dumps(content, sort_keys=True)[:100]
        else:
            content_str = str(content)[:100]
        
        simplified_messages.append({
            "role": role,
            "content": content_str
        })
    
    # Generate stable hash
    content_json = json.dumps(simplified_messages, sort_keys=True)
    hash_digest = hashlib.sha256(content_json.encode()).hexdigest()
    
    # Return first 16 chars for readability (still 64 bits of entropy)
    return hash_digest[:16]


# ==================================================================================================
# Conversation cache affinity
# ==================================================================================================

# Client-supplied ids longer than this are not trusted as session identities.
_MAX_SESSION_ID_LENGTH = 256

# Placeholder values that would collapse unrelated conversations onto one cache key.
_PLACEHOLDER_SESSION_IDS = frozenset({
    "user", "test", "test_user", "testuser", "anonymous",
    "none", "null", "unknown", "default", "guest",
})

# Namespace for deriving deterministic UUIDs from (caller, session) pairs.
_CONVERSATION_NAMESPACE = uuid.UUID("6f1d3c2a-8b4e-4f5a-9c7d-2e1b0a9f8c34")


def _usable_session_id(value: Any) -> Optional[str]:
    """Return the stripped value if it looks like a real session id, else None."""
    if not isinstance(value, str):
        return None
    candidate = value.strip()
    if not candidate or len(candidate) > _MAX_SESSION_ID_LENGTH:
        return None
    if candidate.lower() in _PLACEHOLDER_SESSION_IDS:
        return None
    if any(ord(ch) < 0x20 for ch in candidate):
        return None
    return candidate


def _extract_client_session_id(request: Any) -> Tuple[Optional[str], Optional[str]]:
    """
    Find a client-provided conversation identity on the request.

    Priority:
      1. prompt_cache_key                       (Codex / OpenAI explicit cache key)
      2. metadata["session_id"]
      3. metadata["user_id"] parsed as JSON -> "session_id"   (Claude Code)
      4. metadata["user_id"] as a plain string
      5. user                                   (OpenAI `user` field)

    Claude Code's device_id / account_uuid are ignored on purpose: they are
    device-scoped, so keying on them would merge every conversation on a machine.

    Returns:
        (session_id, source_label) or (None, None)
    """
    candidates: List[Tuple[Any, str]] = [(getattr(request, "prompt_cache_key", None), "prompt_cache_key")]

    metadata = getattr(request, "metadata", None)
    if isinstance(metadata, dict):
        candidates.append((metadata.get("session_id"), "metadata.session_id"))
        raw_user_id = metadata.get("user_id")
        if isinstance(raw_user_id, str):
            try:
                parsed = json.loads(raw_user_id)
            except (ValueError, TypeError):
                parsed = None
            if isinstance(parsed, dict):
                candidates.append((parsed.get("session_id"), "metadata.user_id.session_id"))
            elif not raw_user_id.lstrip().startswith(("{", "[")):
                candidates.append((raw_user_id, "metadata.user_id"))

    candidates.append((getattr(request, "user", None), "user"))

    for value, source in candidates:
        usable = _usable_session_id(value)
        if usable:
            return usable, source
    return None, None


def _message_field(msg: Any, name: str) -> Any:
    if isinstance(msg, dict):
        return msg.get(name)
    return getattr(msg, name, None)


def _stable_dump(content: Any) -> str:
    if isinstance(content, str):
        return content

    def _default(obj: Any) -> Any:
        dump = getattr(obj, "model_dump", None)
        return dump() if callable(dump) else str(obj)

    try:
        return json.dumps(content, sort_keys=True, ensure_ascii=False, default=_default)
    except (TypeError, ValueError):
        return str(content)


def _first_message_fingerprint(messages: Any) -> Optional[str]:
    """
    Hash the first non-empty user message.

    Only the first message is used so the key stays the same while the
    conversation grows. The last message must never be part of the key.
    """
    if not messages:
        return None
    for msg in messages:
        if _message_field(msg, "role") != "user":
            continue
        content = _message_field(msg, "content")
        if not content:
            continue
        return hashlib.sha256(_stable_dump(content).encode("utf-8")).hexdigest()
    return None


def resolve_conversation_id(
    request_data: Any,
    caller_user_id: str = "",
) -> Tuple[str, str]:
    """
    Return the conversationId to send upstream, plus a log-safe source label.

    Kiro caches a byte-identical request prefix keyed by conversationId, so a
    stable id per client session lets follow-up turns hit that cache. The
    result is always a UUID: deterministic (uuid5) when an identity is found,
    random otherwise. The calling gateway user is mixed into the key so two
    users never share an upstream conversation, even with identical first
    messages or colliding client session ids.

    Args:
        request_data: Parsed Anthropic or OpenAI request model
        caller_user_id: Gateway user id from caller_identity (may be empty)

    Returns:
        (conversation_id, source) where source is one of the extractor labels,
        "first_message", "random" or "disabled"
    """
    from kiro.config import CONVERSATION_CACHE_AFFINITY

    if not CONVERSATION_CACHE_AFFINITY:
        return str(uuid.uuid4()), "disabled"

    session_id, source = _extract_client_session_id(request_data)
    if session_id is None:
        session_id = _first_message_fingerprint(getattr(request_data, "messages", None))
        source = "first_message" if session_id else None

    if session_id is None:
        return str(uuid.uuid4()), "random"

    key = f"{caller_user_id or ''}\x1f{source}\x1f{session_id}"
    return str(uuid.uuid5(_CONVERSATION_NAMESPACE, key)), source


def generate_tool_call_id() -> str:
    """
    Generates a unique ID for tool call.
    
    Returns:
        ID in format "call_{uuid_hex[:8]}"
    """
    return f"call_{uuid.uuid4().hex[:8]}"