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
Unified Account System for Kiro Gateway.

Manages multiple Kiro accounts with intelligent failover, sticky behavior,
and circuit breaker pattern for reliability.

Key features:
- Lazy initialization (only first working account at startup)
- Sticky behavior (prefer successful account)
- Circuit breaker with exponential backoff
- Probabilistic retry for "dead" accounts
- TTL-based model cache refresh (only when using account)
- Atomic state persistence
"""

import asyncio
import hashlib
import json
import os
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import httpx
from loguru import logger

from kiro.auth import KiroAuthManager, AuthType
from kiro.cache import ModelInfoCache
from kiro.model_resolver import ModelResolver, normalize_model_name
from kiro.config import (
    HIDDEN_MODELS,
    MODEL_ALIASES,
    HIDDEN_FROM_LIST,
    ACCOUNT_RECOVERY_TIMEOUT,
    ACCOUNT_MAX_BACKOFF_MULTIPLIER,
    ACCOUNT_PROBABILISTIC_RETRY_CHANCE,
    ACCOUNT_CACHE_TTL,
    ACCOUNT_QUOTA_THRESHOLD,
    ACCOUNT_LOAD_BALANCE_MODE,
    SESSION_ACCOUNT_AFFINITY,
    STATE_SAVE_INTERVAL_SECONDS,
    HEALTH_CHECK_INTERVAL_SECONDS,
    FALLBACK_MODELS,
)
from kiro.utils import get_kiro_headers
from kiro.account_errors import ErrorType
from kiro.http_client import KiroHttpClient


def _is_runtime_endpoint(auth_manager: KiroAuthManager) -> bool:
    """
    Check if auth manager uses runtime endpoint that doesn't provide /ListAvailableModels.
    
    Runtime endpoint pattern: https://runtime.{region}.kiro.dev
    Old endpoint pattern: https://q.{region}.amazonaws.com
    
    Runtime endpoint does not provide /ListAvailableModels API (AWS limitation).
    
    Args:
        auth_manager: KiroAuthManager instance
    
    Returns:
        True if using runtime endpoint, False otherwise
    
    Examples:
        >>> auth_manager.api_host = "https://runtime.us-east-1.kiro.dev"
        >>> _is_runtime_endpoint(auth_manager)
        True
        >>> auth_manager.api_host = "https://runtime.eu-central-1.kiro.dev"
        >>> _is_runtime_endpoint(auth_manager)
        True
        >>> auth_manager.api_host = "https://q.us-east-1.amazonaws.com"
        >>> _is_runtime_endpoint(auth_manager)
        False
    """
    return "://runtime." in auth_manager.api_host


def _rendezvous_order(key: str, account_ids: List[str]) -> List[str]:
    """
    Order accounts by rendezvous (highest-random-weight) hash for one key.

    The same key always yields the same order, different keys spread evenly,
    and adding or removing an account only moves the keys whose top choice was
    that account (plain `hash % n` would reshuffle almost every session).
    """
    def _score(account_id: str) -> bytes:
        return hashlib.sha256(f"{key}\x1f{account_id}".encode("utf-8")).digest()

    return sorted(account_ids, key=_score, reverse=True)


def _format_duration(seconds: float) -> str:
    """
    Format duration in human-readable format.
    
    Args:
        seconds: Duration in seconds
    
    Returns:
        Formatted string (e.g., "30s", "5m", "2h", "1d")
    
    Examples:
        >>> _format_duration(30)
        '30s'
        >>> _format_duration(300)
        '5m'
        >>> _format_duration(7200)
        '2h'
        >>> _format_duration(86400)
        '1d'
    """
    if seconds < 60:
        return f"{int(seconds)}s"
    elif seconds < 3600:
        return f"{int(seconds / 60)}m"
    elif seconds < 86400:
        return f"{int(seconds / 3600)}h"
    else:
        return f"{int(seconds / 86400)}d"


@dataclass
class AccountStats:
    """
    Statistics for account usage.
    
    Tracks request counts for monitoring and future web UI.
    """
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0


@dataclass
class Account:
    """
    Complete account entity with all dependencies.
    
    Represents a single Kiro account with its authentication,
    model cache, resolver, and runtime state.
    
    Attributes:
        id: Unique identifier (path to credentials file)
        auth_manager: Authentication manager (lazy initialized)
        model_cache: Model metadata cache (lazy initialized)
        model_resolver: Model resolver (lazy initialized)
        failures: Consecutive failure count (for Circuit Breaker)
        last_failure_time: Timestamp of last failure
        models_cached_at: Timestamp of last model cache update
        stats: Usage statistics
    """
    id: str
    auth_manager: Optional[KiroAuthManager] = None
    model_cache: Optional[ModelInfoCache] = None
    model_resolver: Optional[ModelResolver] = None
    failures: int = 0
    last_failure_time: float = 0.0
    models_cached_at: float = 0.0
    disabled: bool = False
    email: Optional[str] = None
    current_usage: Optional[float] = None
    usage_limit: Optional[float] = None
    quota_updated_at: float = 0.0
    stats: AccountStats = field(default_factory=AccountStats)
    last_health_check_at: float = 0.0
    last_health_status: Optional[str] = None  # "ok" | "failed" | None
    nickname: Optional[str] = None


@dataclass
class ModelAccountList:
    """
    List of accounts for a specific model.
    
    Attributes:
        accounts: List of account IDs that have this model
    
    Note: next_index removed - now using global _current_account_index
    """
    accounts: List[str] = field(default_factory=list)


class AccountManager:
    """
    Manages multiple Kiro accounts with intelligent failover.
    
    Responsibilities:
    - Load credentials from credentials.json
    - Lazy initialization of accounts
    - Select next available account (Circuit Breaker + Sticky)
    - Track statistics and failures
    - Persist state to state.json
    
    Example:
        >>> manager = AccountManager("credentials.json", "state.json")
        >>> await manager.load_credentials()
        >>> await manager.load_state()
        >>> account = await manager.get_next_account("claude-opus-4.5")
        >>> await manager.report_success(account.id, "claude-opus-4.5")
    """
    
    def __init__(self, credentials_file: str, state_file: str):
        """
        Initialize AccountManager.
        
        Args:
            credentials_file: Path to credentials.json
            state_file: Path to state.json
        """
        self._credentials_file = credentials_file
        self._state_file = state_file
        self._accounts: Dict[str, Account] = {}
        self._model_to_accounts: Dict[str, ModelAccountList] = {}
        self._lock = asyncio.Lock()
        self._dirty = False
        self._credentials_config: List[Dict] = []
        self._current_account_index: int = 0  # GLOBAL sticky index for all models
        self._load_balance_mode: str = ACCOUNT_LOAD_BALANCE_MODE
        # Circuit breaker params (runtime-configurable)
        self._recovery_timeout: int = ACCOUNT_RECOVERY_TIMEOUT
        self._max_backoff_multiplier: float = ACCOUNT_MAX_BACKOFF_MULTIPLIER
        self._probabilistic_retry_chance: float = ACCOUNT_PROBABILISTIC_RETRY_CHANCE
        self._quota_threshold: float = ACCOUNT_QUOTA_THRESHOLD
    
    async def load_credentials(self) -> None:
        """
        Load credentials from credentials.json.
        
        Validates each entry and creates Account objects.
        Invalid entries are skipped with warnings.
        Folders are scanned for credential files.
        """
        creds_path = Path(self._credentials_file).expanduser()
        
        if not creds_path.exists():
            logger.warning(f"Credentials file not found: {self._credentials_file}")
            return
        
        try:
            with open(creds_path, 'r', encoding='utf-8') as f:
                self._credentials_config = json.load(f)
        except Exception as e:
            logger.error(f"Failed to load credentials: {e}")
            return
        
        # Process each credential entry
        for entry in self._credentials_config:
            cred_type = entry.get("type")
            path = entry.get("path")
            enabled = entry.get("enabled", True)
            
            if not enabled:
                continue
            
            # Validate required fields based on type
            if not cred_type:
                logger.warning(f"Invalid credential entry (missing type): {entry}")
                continue
            
            # For json/sqlite types, path is required
            if cred_type in ("json", "sqlite") and not path:
                logger.warning(f"Invalid credential entry (type={cred_type} requires path): {entry}")
                continue
            
            # For refresh_token type, refresh_token field is required
            if cred_type == "refresh_token" and not entry.get("refresh_token"):
                logger.warning(f"Invalid credential entry (type=refresh_token requires refresh_token field): {entry}")
                continue
            
            # Handle refresh_token type (no path processing needed)
            if cred_type == "refresh_token":
                # Use deterministic hash for refresh_token (hash() is not deterministic between process restarts)
                token = entry.get('refresh_token', '')
                token_hash = hashlib.sha256(token.encode()).hexdigest()[:16]
                account_id = f"refresh_token_{token_hash}"
                self._accounts[account_id] = Account(id=account_id)
                logger.debug(f"Added account: {account_id}")
                continue  # Skip path processing for refresh_token
            
            # Handle folder scanning for json/sqlite types
            expanded_path = Path(path).expanduser()
            if expanded_path.is_dir():
                logger.info(f"Scanning folder for credentials: {path}")
                for file_path in expanded_path.iterdir():
                    if not file_path.is_file():
                        continue
                    
                    # Validate file before adding as account
                    account_id = str(file_path.resolve())
                    is_valid = False
                    
                    # Try JSON validation
                    if cred_type == "json":
                        try:
                            with open(file_path, 'r', encoding='utf-8') as f:
                                data = json.load(f)
                                # Valid if has refreshToken or clientId
                                if 'refreshToken' in data or 'clientId' in data:
                                    is_valid = True
                        except Exception as e:
                            logger.warning(f"Invalid JSON credentials file {file_path.name}: {e}")
                    
                    # Try SQLite validation
                    elif cred_type == "sqlite":
                        try:
                            import sqlite3
                            conn = sqlite3.connect(str(file_path))
                            cursor = conn.cursor()
                            # Check if auth_kv table exists
                            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='auth_kv'")
                            if cursor.fetchone():
                                is_valid = True
                            conn.close()
                        except Exception as e:
                            logger.warning(f"Invalid SQLite database file {file_path.name}: {e}")
                    
                    if is_valid:
                        self._accounts[account_id] = Account(id=account_id)
                        logger.debug(f"Added account from folder: {account_id}")
                    else:
                        logger.warning(f"Skipping invalid credentials file: {file_path.name}")
            elif expanded_path.is_file() or cred_type == "refresh_token":
                # Single file or refresh_token type
                if cred_type == "refresh_token":
                    # Use deterministic hash for refresh_token (hash() is not deterministic between process restarts)
                    token = entry.get('refresh_token', '')
                    token_hash = hashlib.sha256(token.encode()).hexdigest()[:16]
                    account_id = f"refresh_token_{token_hash}"
                else:
                    account_id = str(expanded_path.resolve())
                self._accounts[account_id] = Account(id=account_id)
                logger.debug(f"Added account: {account_id}")
            else:
                logger.warning(f"Credential path not found: {path}")
        
        logger.info(f"Loaded {len(self._accounts)} account(s) from credentials")
    
    async def load_state(self) -> None:
        """
        Load runtime state from state.json.
        
        Restores model_to_accounts mapping and account runtime state.
        Creates empty state if file doesn't exist.
        """
        state_path = Path(self._state_file)
        
        if not state_path.exists():
            logger.debug("State file not found, starting with empty state")
            return
        
        try:
            with open(state_path, 'r', encoding='utf-8') as f:
                state_data = json.load(f)
            # Restore global current_account_index
            self._current_account_index = state_data.get("current_account_index", 0)
            if "load_balance_mode" in state_data:
                self._load_balance_mode = state_data["load_balance_mode"]
            # Restore circuit breaker params
            if "recovery_timeout" in state_data:
                self._recovery_timeout = state_data["recovery_timeout"]
            if "max_backoff_multiplier" in state_data:
                self._max_backoff_multiplier = state_data["max_backoff_multiplier"]
            if "probabilistic_retry_chance" in state_data:
                self._probabilistic_retry_chance = state_data["probabilistic_retry_chance"]
            if "quota_threshold" in state_data:
                self._quota_threshold = state_data["quota_threshold"]
            
            # Restore model_to_accounts mapping (without next_index)
            for model, data in state_data.get("model_to_accounts", {}).items():
                self._model_to_accounts[model] = ModelAccountList(
                    accounts=data.get("accounts", [])
                )
            
            # Restore account runtime state
            for account_id, data in state_data.get("accounts", {}).items():
                if account_id in self._accounts:
                    account = self._accounts[account_id]
                    account.failures = data.get("failures", 0)
                    account.last_failure_time = data.get("last_failure_time", 0.0)
                    account.models_cached_at = data.get("models_cached_at", 0.0)
                    account.disabled = data.get("disabled", False)
                    account.email = data.get("email")
                    account.current_usage = data.get("current_usage")
                    account.usage_limit = data.get("usage_limit")
                    account.quota_updated_at = data.get("quota_updated_at", 0.0)
                    account.last_health_check_at = data.get("last_health_check_at", 0.0)
                    account.last_health_status = data.get("last_health_status")
                    account.nickname = data.get("nickname")

                    stats_data = data.get("stats", {})
                    account.stats = AccountStats(
                        total_requests=stats_data.get("total_requests", 0),
                        successful_requests=stats_data.get("successful_requests", 0),
                        failed_requests=stats_data.get("failed_requests", 0)
                    )
            
            logger.info(f"Loaded state: {len(self._model_to_accounts)} model mappings, {len(self._accounts)} accounts")
        
        except Exception as e:
            logger.error(f"Failed to load state: {e}")
    
    async def _save_state(self) -> None:
        """
        Save runtime state to state.json atomically.
        
        Uses tmp file + rename for atomic write.
        """
        state_data = {
            "current_account_index": self._current_account_index,
            "load_balance_mode": self._load_balance_mode,
            "recovery_timeout": self._recovery_timeout,
            "max_backoff_multiplier": self._max_backoff_multiplier,
            "probabilistic_retry_chance": self._probabilistic_retry_chance,
            "quota_threshold": self._quota_threshold,
            "accounts": {
                account_id: {
                    "failures": account.failures,
                    "last_failure_time": account.last_failure_time,
                    "models_cached_at": account.models_cached_at,
                    "disabled": account.disabled,
                    "email": account.email,
                    "current_usage": account.current_usage,
                    "usage_limit": account.usage_limit,
                    "quota_updated_at": account.quota_updated_at,
                    "last_health_check_at": account.last_health_check_at,
                    "last_health_status": account.last_health_status,
                    "nickname": account.nickname,
                    "stats": {
                        "total_requests": account.stats.total_requests,
                        "successful_requests": account.stats.successful_requests,
                        "failed_requests": account.stats.failed_requests
                    }
                }
                for account_id, account in self._accounts.items()
            },
            "model_to_accounts": {
                model: {
                    "accounts": mal.accounts
                }
                for model, mal in self._model_to_accounts.items()
            }
        }
        
        state_path = Path(self._state_file)
        tmp_path = state_path.with_suffix('.json.tmp')
        
        try:
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(state_data, f, indent=2, ensure_ascii=False)
            
            # Atomic rename
            tmp_path.replace(state_path)
            logger.debug("State saved successfully")
        
        except Exception as e:
            logger.error(f"Failed to save state: {e}")
            if tmp_path.exists():
                tmp_path.unlink()
    
    async def save_state_periodically(self) -> None:
        """
        Background task for periodic state saving.
        
        Saves state every STATE_SAVE_INTERVAL_SECONDS if dirty flag is set.
        """
        while True:
            await asyncio.sleep(STATE_SAVE_INTERVAL_SECONDS)
            
            if self._dirty:
                async with self._lock:
                    await self._save_state()
                    self._dirty = False
    
    async def health_check_all(self) -> None:
        """
        Run connectivity health check on all initialized, non-disabled accounts.

        用新的 AmazonCodeWhispererService.GetUsageLimits 做探活（旧的
        q.<region>.amazonaws.com GET 端点已被 AWS 弃用，对 KIRO POWER 订阅
        无条件返 403，会把健康的账号统统误判成 failed）。
        """
        import time
        import httpx
        url = "https://management.us-east-1.kiro.dev/"
        for account_id, account in list(self._accounts.items()):
            if account.disabled:
                continue
            # 启动时只初始化第一个成功账号（见 main.py），其余靠懒加载。
            # 健康检查前先按需初始化，避免整台上除首个账号外全部被跳过、
            # 前端始终显示旧的 health 状态。
            if not account.auth_manager:
                try:
                    await self._initialize_account(account_id)
                except Exception as e:
                    logger.warning(f"Skip {account_id[:20]} in health_check: init failed: {e}")
                    continue
            if not account.auth_manager:
                continue
            am = account.auth_manager
            if not am.profile_arn:
                continue
            try:
                token = await am.get_access_token()
                headers = {
                    "authorization": f"Bearer {token}",
                    "content-type": "application/x-amz-json-1.0",
                    "x-amz-target": "AmazonCodeWhispererService.GetUsageLimits",
                    "x-amzn-codewhisperer-optout": "true",
                }
                body = {"profileArn": am.profile_arn, "origin": "KIRO_CLI", "isEmailRequired": False}
                async with httpx.AsyncClient(timeout=10) as client:
                    response = await client.post(url, headers=headers, content=json.dumps(body))
                account.last_health_check_at = time.time()
                account.last_health_status = "ok" if response.status_code == 200 else "failed"
                if response.status_code != 200:
                    logger.warning(f"Health check {account_id[:20]} HTTP {response.status_code}: {response.text[:120]}")
            except Exception as e:
                import time as _t
                account.last_health_check_at = _t.time()
                account.last_health_status = "failed"
                logger.warning(f"Health check failed for {account_id}: {e}")
        self._dirty = True

    async def health_check_periodically(self) -> None:
        """Background task: run health_check_all every HEALTH_CHECK_INTERVAL_SECONDS."""
        while True:
            await asyncio.sleep(HEALTH_CHECK_INTERVAL_SECONDS)
            logger.info("Running periodic health check on all accounts...")
            await self.health_check_all()

    async def _initialize_account(self, account_id: str) -> bool:
        """
        Initialize account (lazy initialization).
        
        Creates auth_manager, fetches models, creates cache and resolver.
        
        Args:
            account_id: Account ID to initialize
        
        Returns:
            True if successful, False otherwise
        """
        account = self._accounts.get(account_id)
        if not account:
            return False
        
        try:
            # Find credentials config for this account
            creds_config = None
            for entry in self._credentials_config:
                path = entry.get("path", "")
                expanded_path = Path(path).expanduser()
                
                if entry.get("type") == "refresh_token":
                    # Match by deterministic hash for refresh_token type
                    token = entry.get('refresh_token', '')
                    token_hash = hashlib.sha256(token.encode()).hexdigest()[:16]
                    if account_id == f"refresh_token_{token_hash}":
                        creds_config = entry
                        break
                elif str(expanded_path.resolve()) == account_id or (expanded_path.is_dir() and account_id.startswith(str(expanded_path.resolve()) + os.sep)):
                    creds_config = entry
                    break
            
            if not creds_config:
                logger.error(f"No credentials config found for account: {account_id}")
                return False
            
            # Create KiroAuthManager based on type
            cred_type = creds_config.get("type")
            if cred_type == "json":
                auth_manager = KiroAuthManager(
                    creds_file=account_id,
                    profile_arn=creds_config.get("profile_arn"),
                    region=creds_config.get("region", "us-east-1"),
                    api_region=creds_config.get("api_region")
                )
            elif cred_type == "sqlite":
                auth_manager = KiroAuthManager(
                    sqlite_db=account_id,
                    profile_arn=creds_config.get("profile_arn"),
                    region=creds_config.get("region", "us-east-1"),
                    api_region=creds_config.get("api_region")
                )
            elif cred_type == "refresh_token":
                auth_manager = KiroAuthManager(
                    refresh_token=creds_config.get("refresh_token"),
                    profile_arn=creds_config.get("profile_arn"),
                    region=creds_config.get("region", "us-east-1"),
                    api_region=creds_config.get("api_region")
                )
            else:
                logger.error(f"Unknown credential type: {cred_type}")
                return False
            
            # Get token to verify credentials
            token = await auth_manager.get_access_token()
            
            # Determine if we should fetch models or use static list
            if _is_runtime_endpoint(auth_manager):
                # New runtime endpoint does not provide /ListAvailableModels (AWS limitation)
                # Use static list without attempting request
                logger.debug(f"Account {account_id}: Using static model list for runtime.kiro.dev endpoint")
                models_list = FALLBACK_MODELS
            else:
                # Old endpoint - attempt to fetch dynamic model list
                # Fetch models list with retry + fallback
                params = {"origin": "AI_EDITOR"}
                if auth_manager.auth_type == AuthType.KIRO_DESKTOP and auth_manager.profile_arn:
                    params["profileArn"] = auth_manager.profile_arn
                
                list_models_url = f"{auth_manager.q_host}/ListAvailableModels"
                
                # Use KiroHttpClient for retry logic (3 attempts with exponential backoff)
                http_client = KiroHttpClient(auth_manager, shared_client=None)
                
                try:
                    response = await http_client.request_with_retry(
                        method="GET",
                        url=list_models_url,
                        json_data=None,
                        params=params,
                        stream=False
                    )
                    
                    if response.status_code == 200:
                        data = response.json()
                        models_list = data.get("models", [])
                    else:
                        # Shouldn't happen (retry handles non-200), but keep for safety
                        raise Exception(f"HTTP {response.status_code}")
                
                except Exception as e:
                    # All retries exhausted - use fallback
                    logger.error(f"Failed to fetch models for {account_id} after retries: {e}")
                    logger.warning("Using pre-configured fallback models. Models will be refreshed on next TTL cycle when network recovers.")
                    models_list = FALLBACK_MODELS
                
                finally:
                    await http_client.close()
            
            # Create model cache and update
            model_cache = ModelInfoCache()
            await model_cache.update(models_list)
            
            # Add hidden models
            for display_name, internal_id in HIDDEN_MODELS.items():
                model_cache.add_hidden_model(display_name, internal_id)
            
            # Create model resolver
            model_resolver = ModelResolver(
                cache=model_cache,
                hidden_models=HIDDEN_MODELS,
                aliases=MODEL_ALIASES,
                hidden_from_list=HIDDEN_FROM_LIST
            )
            
            # Update account
            account.auth_manager = auth_manager
            account.model_cache = model_cache
            account.model_resolver = model_resolver
            account.models_cached_at = time.time()

            # Fetch user email (仅在还没有真实 email 时才覆盖，避免 fallback 覆盖历史真实值)
            if not account.email or "@" not in account.email:
                try:
                    account.email = await self._fetch_user_email(auth_manager)
                except Exception as e:
                    logger.warning(f"Failed to fetch email for {account_id}: {e}")

            # Update model_to_accounts mapping
            available_models = model_resolver.get_available_models()
            for model in available_models:
                if model not in self._model_to_accounts:
                    self._model_to_accounts[model] = ModelAccountList()
                if account_id not in self._model_to_accounts[model].accounts:
                    self._model_to_accounts[model].accounts.append(account_id)
            
            logger.info(f"Initialized account: {account_id} ({len(available_models)} models)")
            self._dirty = True
            return True
        
        except Exception as e:
            logger.error(f"Failed to initialize account {account_id}: {e}")
            return False

    async def _fetch_user_email(self, auth_manager: KiroAuthManager) -> Optional[str]:
        """
        Fetch user email via new AmazonCodeWhispererService.GetUsageLimits.
        （2026-08 起旧的 q.<region>.amazonaws.com GET 端点对 KIRO POWER 订阅返回 403，
        改用新的 management.us-east-1.kiro.dev POST 端点，isEmailRequired=true 时
        userInfo.email 会带回真实邮箱。）

        Args:
            auth_manager: Initialized auth manager with valid token

        Returns:
            Email string, fallback label, or None
        """
        if not auth_manager.profile_arn:
            return None
        token = await auth_manager.get_access_token()
        url = "https://management.us-east-1.kiro.dev/"
        headers = {
            "authorization": f"Bearer {token}",
            "content-type": "application/x-amz-json-1.0",
            "x-amz-target": "AmazonCodeWhispererService.GetUsageLimits",
            "x-amzn-codewhisperer-optout": "true",
        }
        body = {"profileArn": auth_manager.profile_arn, "origin": "KIRO_CLI", "isEmailRequired": True}

        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(url, headers=headers, content=json.dumps(body))
            if response.status_code == 200:
                data = response.json()
                email = ((data.get("userInfo") or {}).get("email") or "").strip()
                if email:
                    logger.info(f"Got user email: {email}")
                    return email
                logger.warning("GetUsageLimits 200 but userInfo.email missing")
            else:
                logger.warning(f"GetUsageLimits failed: HTTP {response.status_code} - {response.text[:120]}")
            # Fallback: 用 profile ARN region 拼一个占位标签
            import re
            m = re.search(r":codewhisperer:([^:]+):", auth_manager.profile_arn)
            region_label = m.group(1) if m else "unknown"
            label = f"SSO ({region_label})"
            logger.info(f"Using fallback label: {label}")
            return label

    async def _fetch_usage_limits(self, account: "Account") -> None:
        """
        通过新版 AmazonCodeWhispererService.GetUsageLimits 拉取账号用量。

        2026-08 起，旧的 GET https://q.<region>.amazonaws.com/getUsageLimits 对
        Kiro POWER 订阅返回 403，改为 POST 到 management.us-east-1.kiro.dev
        并要求带 profileArn 和 origin=KIRO_CLI，走 AWS JSON 1.0 协议。
        """
        am = account.auth_manager
        if not am or not am.profile_arn:
            return
        token = await am.get_access_token()
        url = "https://management.us-east-1.kiro.dev/"
        headers = {
            "authorization": f"Bearer {token}",
            "content-type": "application/x-amz-json-1.0",
            "x-amz-target": "AmazonCodeWhispererService.GetUsageLimits",
            "x-amzn-codewhisperer-optout": "true",
        }
        body = {"profileArn": am.profile_arn, "origin": "KIRO_CLI", "isEmailRequired": True}

        try:
            async with httpx.AsyncClient(timeout=10) as client:
                response = await client.post(url, headers=headers, content=json.dumps(body))
            if response.status_code == 200:
                data = response.json()
                breakdown_list = data.get("usageBreakdownList") or []
                if breakdown_list:
                    b = breakdown_list[0]
                    # 优先用带精度的字段，退化到整数字段
                    account.current_usage = b.get("currentUsageWithPrecision", b.get("currentUsage", 0))
                    account.usage_limit = b.get("usageLimitWithPrecision", b.get("usageLimit", 0))
                    account.quota_updated_at = time.time()
                    logger.info(f"Account {account.id[:8]} usage: {account.current_usage}/{account.usage_limit}")
                # 顺带把 email 从 userInfo 里补回来：新接口返 email，
                # 覆盖历史遗留的 fallback 占位符（如 "SSO (us-east-1)"）或空值，
                # 但保留已有真实 email 不被覆盖。
                fresh_email = ((data.get("userInfo") or {}).get("email") or "").strip()
                if fresh_email:
                    cur = account.email or ""
                    if "@" not in cur or cur != fresh_email:
                        account.email = fresh_email
            elif response.status_code == 403:
                # 上游明确拒绝，标未知（None）而不是 -1（unlimited），避免误导
                account.usage_limit = None
                account.current_usage = None
                account.quota_updated_at = time.time()
                logger.info(f"Account {account.id[:8]}: GetUsageLimits 403 - {response.text[:120]}")
            else:
                logger.warning(f"Account {account.id[:8]}: GetUsageLimits HTTP {response.status_code} - {response.text[:120]}")
        except Exception as e:
            logger.warning(f"Failed to fetch usage limits for {account.id[:8]}: {e}")

    async def refresh_all_quotas(self) -> None:
        """
        Refresh usage limits for all accounts.

        启动时出于性能考虑只初始化第一个成功的账号（见 main.py 的启动循环），
        其余账号靠懒加载。这里在刷新配额前，为还没有 auth_manager 的账号做
        一次按需初始化，保证前端"刷新配额"能拉到全部账号的真实数据。
        单账号初始化失败不影响其他账号继续。
        """
        for account_id, account in list(self._accounts.items()):
            if not account.auth_manager:
                try:
                    await self._initialize_account(account_id)
                except Exception as e:
                    logger.warning(f"Skip {account_id[:20]} in refresh_all_quotas: init failed: {e}")
            if account.auth_manager:
                await self._fetch_usage_limits(account)
        await self._save_state()

    async def _refresh_account_models(self, account_id: str) -> None:
        """
        Refresh model cache for account (TTL refresh).
        
        Args:
            account_id: Account ID to refresh
        """
        account = self._accounts.get(account_id)
        if not account or not account.auth_manager:
            return
        
        # Check if using runtime endpoint (no dynamic model list available)
        if _is_runtime_endpoint(account.auth_manager):
            # Runtime endpoint does not provide /ListAvailableModels
            # Use static list and update cache timestamp
            logger.debug(f"Account {account_id}: Skipping model refresh for runtime.kiro.dev endpoint (using static list)")
            await account.model_cache.update(FALLBACK_MODELS)
            account.models_cached_at = time.time()
            self._dirty = True
            return
        
        # Old endpoint - attempt to fetch dynamic model list
        # Use KiroHttpClient for retry logic
        http_client = KiroHttpClient(account.auth_manager, shared_client=None)
        
        try:
            params = {"origin": "AI_EDITOR"}
            if account.auth_manager.auth_type == AuthType.KIRO_DESKTOP and account.auth_manager.profile_arn:
                params["profileArn"] = account.auth_manager.profile_arn
            
            list_models_url = f"{account.auth_manager.q_host}/ListAvailableModels"
            
            response = await http_client.request_with_retry(
                method="GET",
                url=list_models_url,
                json_data=None,
                params=params,
                stream=False
            )
            
            if response.status_code == 200:
                data = response.json()
                models_list = data.get("models", [])
                await account.model_cache.update(models_list)
                account.models_cached_at = time.time()
                
                # Update model_to_accounts mapping (new models may have appeared)
                available_models = account.model_resolver.get_available_models()
                for model in available_models:
                    if model not in self._model_to_accounts:
                        self._model_to_accounts[model] = ModelAccountList()
                    if account_id not in self._model_to_accounts[model].accounts:
                        self._model_to_accounts[model].accounts.append(account_id)
                
                logger.debug(f"Refreshed models for {account_id}")
                self._dirty = True
        
        except Exception as e:
            # All retries exhausted - keep using stale cache
            logger.warning(f"Failed to refresh models for {account_id} after retries: {e}")
        
        finally:
            await http_client.close()
    
    def _is_quota_exhausted(self, account: Account) -> bool:
        """Check if account's quota usage exceeds threshold."""
        if account.usage_limit is None or account.usage_limit <= 0:
            return False
        return (account.current_usage or 0) / account.usage_limit >= self._quota_threshold

    async def get_next_account(
        self,
        model: str,
        exclude_accounts: Optional[set] = None,
        affinity_key: Optional[str] = None,
    ) -> Optional[Account]:
        """
        Get next available account for model (Circuit Breaker + Sticky).
        
        Implements:
        - Sticky behavior (prefer successful account)
        - Circuit Breaker with exponential backoff
        - Probabilistic retry for "dead" accounts (10%)
        - TTL-based model cache refresh
        - Exclusion of already-tried accounts in current failover loop
        
        Args:
            model: Model name (will be normalized)
            exclude_accounts: Set of account IDs to exclude (already tried in current failover loop)
            affinity_key: Stable conversation identity. When given (and
                SESSION_ACCOUNT_AFFINITY is on) accounts are tried in this
                session's own rendezvous-hash order instead of from the global
                index, so every turn of one conversation prefers the same account.
        
        Returns:
            Account object or None if no accounts available
        """
        async with self._lock:
            # Special case: single account - bypass Circuit Breaker
            # Circuit Breaker is meaningless for single account - user should see real Kiro API errors
            # instead of generic "Account unavailable" after cooldown kicks in
            if len(self._accounts) == 1:
                account_id = list(self._accounts.keys())[0]
                account = self._accounts[account_id]

                # Skip if disabled
                if account.disabled:
                    return None

                # Skip if already tried in current failover loop
                if exclude_accounts and account_id in exclude_accounts:
                    return None
                
                # Lazy initialization if needed
                if account.auth_manager is None:
                    success = await self._initialize_account(account_id)
                    if not success:
                        return None
                
                # Check TTL and refresh if needed
                if account.models_cached_at > 0:
                    age = time.time() - account.models_cached_at
                    if age > ACCOUNT_CACHE_TTL:
                        try:
                            await self._refresh_account_models(account_id)
                        except Exception as e:
                            logger.warning(f"Failed to refresh models for {account_id}: {e}")
                # # Validate model availability
                # if account.model_resolver:
                #     normalized_model = normalize_model_name(model)
                #     available_models = account.model_resolver.get_available_models()
                #     if normalized_model not in available_models:
                #         return None
                
                # Always return single account (ignore cooldown/failures)
                # No model validation - let Kiro API decide (gateway, not gatekeeper)
                return account
            
            # Multi-account logic: GLOBAL sticky with quota-aware scheduling
            normalized_model = normalize_model_name(model)

            # Candidate order. Every account is still considered; only the order changes.
            all_account_ids = list(self._accounts.keys())
            if affinity_key and SESSION_ACCOUNT_AFFINITY:
                # Session affinity: this conversation's own preference order
                candidate_ids = _rendezvous_order(affinity_key, all_account_ids)
            else:
                # Start from GLOBAL index (one current account for ALL models)
                start_index = self._current_account_index
                candidate_ids = [
                    all_account_ids[(start_index + i) % len(all_account_ids)]
                    for i in range(len(all_account_ids))
                ]

            # Why accounts were passed over in the first pass: when nothing is left we say so (see the fallback warning below).
            skipped = {"tried": 0, "disabled": 0, "circuit_open": 0, "quota": 0, "init_failed": 0}

            # Two-pass selection: first pass skips quota-exhausted accounts,
            # second pass allows them as fallback
            for allow_quota_exhausted in (False, True):
                for account_id in candidate_ids:
                    account = self._accounts[account_id]

                    # Skip accounts already tried in current failover loop
                    if exclude_accounts and account_id in exclude_accounts:
                        skipped["tried"] += not allow_quota_exhausted
                        continue

                    # Skip disabled accounts
                    if account.disabled:
                        skipped["disabled"] += not allow_quota_exhausted
                        continue

                    # Check Circuit Breaker (Half-Open state with exponential backoff)
                    if account.failures > 0:
                        time_since_failure = time.time() - account.last_failure_time

                        # Exponential backoff: base * 2^(failures - 1), capped at MAX_MULTIPLIER
                        # 1 failure: 60s, 2: 120s, 3: 240s, ..., 12+: 86400s (1 day cap)
                        backoff_multiplier = min(2 ** (account.failures - 1), self._max_backoff_multiplier)
                        effective_timeout = self._recovery_timeout * backoff_multiplier

                        if time_since_failure < effective_timeout:
                            # Probabilistic retry
                            if random.random() > self._probabilistic_retry_chance:
                                skipped["circuit_open"] += not allow_quota_exhausted
                                continue
                            else:
                                logger.info(f"Probabilistic retry for broken account {account_id}")
                        else:
                            # Half-Open: recovery timeout passed
                            logger.info(f"Half-Open state for {account_id} (recovery timeout passed, effective={effective_timeout}s)")

                    # Skip quota-exhausted accounts in first pass
                    if not allow_quota_exhausted and self._is_quota_exhausted(account):
                        logger.debug(f"Skipping quota-exhausted account {account_id} ({account.current_usage}/{account.usage_limit})")
                        skipped["quota"] += 1
                        continue

                    # Lazy initialization
                    if account.auth_manager is None:
                        success = await self._initialize_account(account_id)
                        if not success:
                            account.failures += 1
                            self._dirty = True
                            skipped["init_failed"] += not allow_quota_exhausted
                            continue

                    # Check TTL and refresh if needed
                    if account.models_cached_at > 0:
                        age = time.time() - account.models_cached_at
                        if age > ACCOUNT_CACHE_TTL:
                            refresh_started = time.monotonic()
                            try:
                                await self._refresh_account_models(account_id)
                            except Exception as e:
                                logger.warning(f"Failed to refresh models for {account_id}: {e}")
                            # This runs while holding the account lock: if it is slow every request waits behind it
                            refresh_seconds = time.monotonic() - refresh_started
                            if refresh_seconds >= 1.0:
                                logger.warning(f"Model list refresh of {account_id} took {refresh_seconds:.1f}s (inside the account lock)")

                    # No model validation - let Kiro API decide (gateway, not gatekeeper)
                    # Account is suitable!
                    if allow_quota_exhausted and self._is_quota_exhausted(account):
                        logger.warning(
                            f"All accounts quota-exhausted, falling back to {account_id} "
                            f"(first pass passed over: already tried {skipped['tried']}, disabled {skipped['disabled']}, "
                            f"circuit open {skipped['circuit_open']}, over quota {skipped['quota']}, failed to start {skipped['init_failed']})"
                        )
                    return account

            # All accounts unavailable
            return None
    
    async def report_success(self, account_id: str, model: str) -> None:
        """
        Report successful request (reset failures, update stats, sticky, dynamic learning).
        
        Args:
            account_id: Account ID
            model: Model name
        """
        async with self._lock:
            account = self._accounts.get(account_id)
            if not account:
                return
            
            # Reset failures
            if account.failures > 0:
                account.failures = 0
                self._dirty = True
            
            # Update stats
            account.stats.total_requests += 1
            account.stats.successful_requests += 1
            if account.current_usage is not None:
                account.current_usage += 1
            self._dirty = True
            
            # Dynamic learning: add model to mapping if successful
            # This allows system to learn about new models not in FALLBACK_MODELS
            normalized_model = normalize_model_name(model)
            if normalized_model not in self._model_to_accounts:
                self._model_to_accounts[normalized_model] = ModelAccountList()
                logger.debug(f"Dynamic learning: discovered new model '{normalized_model}'")
            if account_id not in self._model_to_accounts[normalized_model].accounts:
                self._model_to_accounts[normalized_model].accounts.append(account_id)
                logger.debug(f"Dynamic learning: model '{normalized_model}' works on account {account_id}")
                self._dirty = True
            
            # Update global current_account_index based on load balancing mode
            all_account_ids = list(self._accounts.keys())
            try:
                successful_index = all_account_ids.index(account_id)
                if self._load_balance_mode == "round_robin":
                    # Advance to next account after each success
                    next_index = (successful_index + 1) % len(all_account_ids)
                    if self._current_account_index != next_index:
                        self._current_account_index = next_index
                        self._dirty = True
                else:
                    # Sticky: lock to the successful account
                    if self._current_account_index != successful_index:
                        self._current_account_index = successful_index
                        self._dirty = True
            except ValueError:
                pass
    
    async def report_failure(
        self,
        account_id: str,
        model: str,
        error_type: ErrorType,
        status_code: int,
        reason: Optional[str]
    ) -> None:
        """
        Report failed request (update failures, stats, failover).
        
        Args:
            account_id: Account ID
            model: Model name
            error_type: Error classification (FATAL or RECOVERABLE)
            status_code: HTTP status code
            reason: Error reason from Kiro API
        """
        async with self._lock:
            account = self._accounts.get(account_id)
            if not account:
                return
            
            # Special case: INVALID_MODEL_ID is discovery process, not account failure
            # Account is healthy, model is just not available on this account
            # Log for user visibility but don't penalize account statistics
            if reason == "INVALID_MODEL_ID":
                self._dirty = True
                logger.warning(
                    f"Model '{model}' not available on account {account_id}: "
                    f"status={status_code}, reason={reason}"
                )
                return
            
            # Update failure count (only for RECOVERABLE)
            if error_type == ErrorType.RECOVERABLE:
                account.failures += 1
                account.last_failure_time = time.time()
                self._dirty = True
                
                # Calculate backoff for logging
                backoff_multiplier = min(2 ** (account.failures - 1), ACCOUNT_MAX_BACKOFF_MULTIPLIER)
                effective_timeout = ACCOUNT_RECOVERY_TIMEOUT * backoff_multiplier
                logger.warning(
                    f"Account {account_id} failure #{account.failures}: "
                    f"status={status_code}, reason={reason}, "
                    f"cooldown={_format_duration(effective_timeout)}"
                )
            
            # Update stats
            account.stats.total_requests += 1
            account.stats.failed_requests += 1
            self._dirty = True
            
            # GLOBAL STICKY: Do NOT change _current_account_index on failure
            # It only changes on success (GLOBAL sticky behavior)
            # Failover happens through exclude_accounts in get_next_account()
    
    def get_first_account(self) -> Account:
        """
        Get first initialized account (for legacy mode).
        
        Returns:
            First initialized account
        
        Raises:
            RuntimeError: If no initialized accounts available
        """
        for account in self._accounts.values():
            if account.auth_manager is not None:
                return account
        raise RuntimeError("No initialized accounts available")
    
    def get_all_available_models(self) -> List[str]:
        """
        Collect unique models from all initialized accounts.
        
        Used by /v1/models endpoint in account system to show
        all available models across all accounts.
        
        Returns:
            Sorted list of unique model IDs
        """
        all_models = set()
        for account in self._accounts.values():
            if account.model_resolver:
                all_models.update(account.model_resolver.get_available_models())
        return sorted(all_models)

    def list_accounts_info(self) -> list:
        """Return summary info for all accounts."""
        result = []
        for account_id, account in self._accounts.items():
            result.append(self._build_account_info(account))
        return result

    def get_account_info(self, account_id: str) -> Optional[dict]:
        """Return detailed info for a single account."""
        account = self._accounts.get(account_id)
        if not account:
            return None
        return self._build_account_info(account)

    def _build_account_info(self, account: Account) -> dict:
        """Build info dict for an account."""
        auth_type = None
        region = None
        profile_arn = None
        if account.auth_manager:
            auth_type = account.auth_manager.auth_type.value
            region = account.auth_manager.region
            profile_arn = account.auth_manager.profile_arn

        models_count = 0
        models_list = []
        if account.model_resolver:
            models_list = sorted(account.model_resolver.get_available_models())
            models_count = len(models_list)

        status = "healthy" if account.failures == 0 else "degraded"
        if not account.auth_manager:
            status = "uninitialized"
        if account.disabled:
            status = "disabled"

        token_expires_at = None
        if account.auth_manager and account.auth_manager._expires_at:
            token_expires_at = account.auth_manager._expires_at.isoformat()

        return {
            "id": account.id,
            "email": account.email,
            "auth_type": auth_type,
            "region": region,
            "profile_arn": profile_arn,
            "status": status,
            "disabled": account.disabled,
            "failures": account.failures,
            "last_failure_time": account.last_failure_time,
            "stats": {
                "total": account.stats.total_requests,
                "success": account.stats.successful_requests,
                "failed": account.stats.failed_requests,
            },
            "models_count": models_count,
            "models": models_list,
            "current_usage": account.current_usage,
            "usage_limit": account.usage_limit,
            "quota_updated_at": account.quota_updated_at,
            "token_expires_at": token_expires_at,
            "last_health_check_at": account.last_health_check_at or None,
            "last_health_status": account.last_health_status,
            "nickname": account.nickname,
        }

    async def add_account(self, credentials: dict) -> str:
        """
        Add a new account at runtime from credentials dict.

        Writes token file, updates credentials.json, initializes account.

        Args:
            credentials: Dict with accessToken, refreshToken, clientId, clientSecret, region

        Returns:
            Account ID (path to created token file)

        Raises:
            RuntimeError: If initialization fails
        """
        import uuid as _uuid

        short_id = _uuid.uuid4().hex[:8]
        creds_dir = Path(self._credentials_file).parent
        token_filename = f"kiro-auth-token-{short_id}.json"
        token_path = creds_dir / token_filename

        with open(token_path, 'w', encoding='utf-8') as f:
            json.dump(credentials, f, indent=2, ensure_ascii=False)

        account_id = str(token_path.resolve())
        creds_entry = {
            "type": "json",
            "path": str(token_path),
            "region": credentials.get("region", "us-east-1"),
        }

        self._credentials_config.append(creds_entry)
        self._save_credentials_config()

        self._accounts[account_id] = Account(id=account_id)
        success = await self._initialize_account(account_id)
        if not success:
            # Rollback
            del self._accounts[account_id]
            self._credentials_config.pop()
            self._save_credentials_config()
            token_path.unlink(missing_ok=True)
            raise RuntimeError(f"Failed to initialize account from {token_path}")

        logger.info(f"Admin API: Added account {account_id}")
        return account_id

    async def remove_account(self, account_id: str) -> bool:
        """
        Remove an account at runtime.

        Removes from memory and credentials.json. Does not delete token file.

        Args:
            account_id: Account ID to remove

        Returns:
            True if removed, False if not found
        """
        if account_id not in self._accounts:
            return False

        del self._accounts[account_id]

        # Clean up model_to_accounts
        for model_list in self._model_to_accounts.values():
            if account_id in model_list.accounts:
                model_list.accounts.remove(account_id)

        # Remove from credentials config
        self._credentials_config = [
            entry for entry in self._credentials_config
            if str(Path(entry.get("path", "")).expanduser().resolve()) != account_id
        ]
        self._save_credentials_config()

        self._dirty = True
        logger.info(f"Admin API: Removed account {account_id}")
        return True

    async def set_account_disabled(self, account_id: str, disabled: bool) -> bool:
        """
        Enable or disable an account.

        Args:
            account_id: Account ID
            disabled: True to disable, False to enable

        Returns:
            True if updated, False if account not found
        """
        if account_id not in self._accounts:
            return False
        self._accounts[account_id].disabled = disabled
        self._dirty = True
        state = "disabled" if disabled else "enabled"
        logger.info(f"Admin API: Account {account_id} {state}")
        return True

    def _save_credentials_config(self) -> None:
        """Persist credentials config to credentials.json."""
        try:
            creds_path = Path(self._credentials_file).expanduser()
            with open(creds_path, 'w', encoding='utf-8') as f:
                json.dump(self._credentials_config, f, indent=2, ensure_ascii=False)
            logger.debug(f"Saved credentials config to {self._credentials_file}")
        except Exception as e:
            logger.error(f"Failed to save credentials config: {e}")
