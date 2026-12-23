"""Encrypted per-user T-Invest Read-Only token vault and Redis broker store."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import json
import logging
import os
import secrets
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tinvest_signal_engine.adapters.redis_trader_profile import (
    RedisTraderProfileStore,
)
from tinvest_signal_engine.adapters.user_scope import normalize_user_id
from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerAccountInfo,
    BrokerPortfolioSnapshot,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile

logger = logging.getLogger(__name__)

DEFAULT_VAULT_KEY_FILE = "/var/lib/investment-signals-pro/runtime-health/.tinvest-vault.key"
DEFAULT_CONFIG_DIR = "/var/lib/investment-signals-pro/runtime-health/tinvest-brokers"
KEY_BROKER_USERS = "tinvest:broker:users:v1"
KEY_FIGI_MAP = "tinvest:figi:map"
_FIGI_TTL_SECONDS = 7 * 86_400
_BLOB_PREFIX = "v1:"
_NONCE_LEN = 16
_TAG_LEN = 32


def _write_private_file(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{secrets.token_hex(4)}")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        view = memoryview(data)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
    finally:
        os.close(fd)
    with contextlib.suppress(OSError):
        tmp.chmod(0o600)
    tmp.replace(path)


class TokenVault:
    """Stdlib Encrypt-then-MAC (HMAC-SHA256 CTR + HMAC-SHA256 tag) bound to user_id AAD."""

    def __init__(
        self,
        *,
        master_key: bytes | None = None,
        key_file: str | Path | None = None,
    ) -> None:
        if master_key is not None:
            if len(master_key) < 16:
                raise ValueError("Master key must be at least 16 bytes")
            self._master = bytes(master_key)
        else:
            path = Path(key_file or os.getenv("TINVEST_VAULT_KEY_FILE") or DEFAULT_VAULT_KEY_FILE)
            self._master = self._load_or_create_key(path)
        self._enc_key = hmac.new(self._master, b"tinvest-vault-enc-v1", hashlib.sha256).digest()
        self._mac_key = hmac.new(self._master, b"tinvest-vault-mac-v1", hashlib.sha256).digest()

    @staticmethod
    def _load_or_create_key(path: Path) -> bytes:
        if path.is_file():
            raw = path.read_text(encoding="utf-8").strip()
            decoded = base64.urlsafe_b64decode(raw.encode("ascii"))
            if len(decoded) >= 32:
                return decoded
            raise RuntimeError(f"Existing vault key file is corrupted or too short: {path}")
        fresh = secrets.token_bytes(32)
        path.parent.mkdir(parents=True, exist_ok=True)
        encoded = base64.urlsafe_b64encode(fresh)
        try:
            fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            raw = path.read_text(encoding="utf-8").strip()
            decoded = base64.urlsafe_b64decode(raw.encode("ascii"))
            if len(decoded) >= 32:
                return decoded
            raise RuntimeError(f"Existing vault key file is corrupted or too short: {path}") from None
        try:
            view = memoryview(encoded)
            written = 0
            while written < len(view):
                written += os.write(fd, view[written:])
        finally:
            os.close(fd)
        return fresh

    def _keystream(self, nonce: bytes, length: int) -> bytes:
        blocks: list[bytes] = []
        counter = 0
        generated = 0
        while generated < length:
            block = hmac.new(
                self._enc_key,
                nonce + counter.to_bytes(4, "big"),
                hashlib.sha256,
            ).digest()
            blocks.append(block)
            generated += len(block)
            counter += 1
        return b"".join(blocks)[:length]

    def encrypt(self, plaintext: str, *, aad: str) -> str:
        """Encrypt a secret string bound to aad (user_id)."""
        data = (plaintext or "").encode("utf-8")
        nonce = secrets.token_bytes(_NONCE_LEN)
        stream = self._keystream(nonce, len(data))
        ciphertext = bytes(a ^ b for a, b in zip(data, stream, strict=True))
        tag = hmac.new(
            self._mac_key,
            b"v1" + nonce + aad.encode("utf-8") + ciphertext,
            hashlib.sha256,
        ).digest()
        return _BLOB_PREFIX + base64.urlsafe_b64encode(nonce + ciphertext + tag).decode("ascii")

    def decrypt(self, token_blob: str, *, aad: str) -> str:
        """Authenticate and decrypt a secret string bound to aad (user_id)."""
        if not token_blob or not token_blob.startswith(_BLOB_PREFIX):
            raise ValueError("Invalid encrypted token format")
        raw = base64.urlsafe_b64decode(token_blob[len(_BLOB_PREFIX) :].encode("ascii"))
        if len(raw) < _NONCE_LEN + _TAG_LEN:
            raise ValueError("Encrypted token payload truncated")
        nonce = raw[:_NONCE_LEN]
        ciphertext = raw[_NONCE_LEN:-_TAG_LEN]
        tag = raw[-_TAG_LEN:]
        expected = hmac.new(
            self._mac_key,
            b"v1" + nonce + aad.encode("utf-8") + ciphertext,
            hashlib.sha256,
        ).digest()
        if not hmac.compare_digest(tag, expected):
            raise ValueError("Encrypted token authentication failed")
        stream = self._keystream(nonce, len(ciphertext))
        plaintext = bytes(a ^ b for a, b in zip(ciphertext, stream, strict=True))
        return plaintext.decode("utf-8")


@dataclass(frozen=True, slots=True)
class StoredBrokerConnection:
    """Decrypted runtime representation of a user's Read-Only T-Invest connection."""

    user_id: str
    chat_id: str
    user_name: str
    token: str
    accounts: tuple[BrokerAccountInfo, ...]
    status: str
    connected_at: str
    last_sync_at: str
    last_error: str = ""


class RedisTInvestBrokerStore:
    """Stores encrypted per-user T-Invest connections, mirrored snapshots, and FIGI cache."""

    def __init__(
        self,
        redis_client: Any,
        *,
        vault: TokenVault | None = None,
        config_dir: str | Path | None = None,
    ) -> None:
        self._rc = redis_client
        self._explicit_vault = vault
        self._config_dir = Path(
            config_dir or os.getenv("TINVEST_BROKER_CONFIG_DIR") or DEFAULT_CONFIG_DIR
        )

    @property
    def _vault(self) -> TokenVault:
        if self._explicit_vault is None:
            self._explicit_vault = TokenVault()
        return self._explicit_vault

    def _conn_key(self, uid: str) -> str:
        return f"tinvest:broker:u:{uid}"

    def _snap_key(self, uid: str) -> str:
        return f"tinvest:portfolio:u:{uid}"

    def _mirror_path(self, uid: str) -> Path:
        return self._config_dir / f"tinvest-brokers-u-{uid}.json"

    def save_connection(
        self,
        *,
        user_id: int | str,
        chat_id: int | str,
        user_name: str,
        token: str,
        accounts: tuple[BrokerAccountInfo, ...],
        connected_at: str,
        status: str = "SYNCING",
        last_sync_at: str = "",
        last_error: str = "",
    ) -> None:
        uid = normalize_user_id(user_id)
        if not uid:
            raise ValueError("Valid Telegram user_id is required")
        encrypted = self._vault.encrypt(token.strip(), aad=uid)
        doc: dict[str, Any] = {
            "user_id": uid,
            "chat_id": str(chat_id),
            "user_name": str(user_name or ""),
            "encrypted_token": encrypted,
            "accounts": [a.to_dict() for a in accounts],
            "status": status,
            "connected_at": connected_at,
            "last_sync_at": last_sync_at,
            "last_error": last_error,
        }
        payload = json.dumps(doc, ensure_ascii=False)
        self._rc.set(self._conn_key(uid), payload)
        with contextlib.suppress(Exception):
            self._rc.sadd(KEY_BROKER_USERS, uid)
        try:
            _write_private_file(self._mirror_path(uid), payload.encode("utf-8"))
        except OSError as exc:
            logger.debug("Broker mirror write skipped for user %s: %s", uid, type(exc).__name__)

    def _load_raw_doc(self, uid: str) -> dict[str, Any] | None:
        try:
            raw = self._rc.get(self._conn_key(uid))
            if raw:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    return parsed
        except Exception as exc:
            logger.debug("Redis broker load failed for %s: %s", uid, type(exc).__name__)
        mp = self._mirror_path(uid)
        if mp.is_file():
            try:
                parsed = json.loads(mp.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    with contextlib.suppress(Exception):
                        self._rc.set(self._conn_key(uid), json.dumps(parsed, ensure_ascii=False))
                        self._rc.sadd(KEY_BROKER_USERS, uid)
                    return parsed
            except Exception as exc:
                logger.debug("Mirror broker load failed for %s: %s", uid, type(exc).__name__)
        return None

    def load_connection(self, user_id: int | str) -> StoredBrokerConnection | None:
        uid = normalize_user_id(user_id)
        if not uid:
            return None
        doc = self._load_raw_doc(uid)
        if not doc:
            return None
        enc = str(doc.get("encrypted_token") or "")
        if not enc:
            return None
        try:
            plain_tok = self._vault.decrypt(enc, aad=uid)
        except Exception as exc:
            logger.warning("Failed decrypting T-Invest token for user %s: %s", uid, type(exc).__name__)
            return None
        raw_accs = doc.get("accounts")
        accs = tuple(
            BrokerAccountInfo.from_dict(x)
            for x in (raw_accs if isinstance(raw_accs, list) else [])
            if isinstance(x, dict)
        )
        return StoredBrokerConnection(
            user_id=uid,
            chat_id=str(doc.get("chat_id") or ""),
            user_name=str(doc.get("user_name") or ""),
            token=plain_tok,
            accounts=accs,
            status=str(doc.get("status") or "SYNCING"),
            connected_at=str(doc.get("connected_at") or ""),
            last_sync_at=str(doc.get("last_sync_at") or ""),
            last_error=str(doc.get("last_error") or ""),
        )

    def update_status(
        self,
        user_id: int | str,
        *,
        status: str,
        last_sync_at: str | None = None,
        last_error: str = "",
    ) -> None:
        uid = normalize_user_id(user_id)
        if not uid:
            return
        doc = self._load_raw_doc(uid)
        if not doc:
            return
        doc["status"] = status
        doc["last_error"] = last_error[:240]
        if last_sync_at is not None:
            doc["last_sync_at"] = last_sync_at
        payload = json.dumps(doc, ensure_ascii=False)
        with contextlib.suppress(Exception):
            self._rc.set(self._conn_key(uid), payload)
        with contextlib.suppress(OSError):
            _write_private_file(self._mirror_path(uid), payload.encode("utf-8"))

    def delete_connection(self, user_id: int | str) -> bool:
        uid = normalize_user_id(user_id)
        if not uid:
            return False
        existed = self._load_raw_doc(uid) is not None or self.load_snapshot(uid) is not None
        with contextlib.suppress(Exception):
            self._rc.delete(self._conn_key(uid))
            self._rc.delete(self._snap_key(uid))
            self._rc.srem(KEY_BROKER_USERS, uid)
        with contextlib.suppress(OSError):
            self._mirror_path(uid).unlink(missing_ok=True)
        # Clear mirrored positions while preserving user's risk limit
        with contextlib.suppress(Exception):
            prof_store = RedisTraderProfileStore(self._rc, user_id=uid)
            cur_prof = prof_store.load()
            if cur_prof.positions:
                prof_store.save(
                    TraderProfile(
                        watchlist=cur_prof.watchlist,
                        positions=(),
                        risk_rub=cur_prof.risk_rub,
                    )
                )
        return existed

    def list_connected_user_ids(self) -> tuple[str, ...]:
        uids: set[str] = set()
        with contextlib.suppress(Exception):
            for raw in self._rc.smembers(KEY_BROKER_USERS) or ():
                s = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                norm = normalize_user_id(s)
                if norm:
                    uids.add(norm)
        if self._config_dir.is_dir():
            with contextlib.suppress(OSError):
                for p in self._config_dir.glob("tinvest-brokers-u-*.json"):
                    raw_uid = p.stem.removeprefix("tinvest-brokers-u-")
                    norm = normalize_user_id(raw_uid)
                    if norm:
                        uids.add(norm)
        return tuple(sorted(uids))

    def save_snapshot(self, snapshot: BrokerPortfolioSnapshot) -> None:
        uid = normalize_user_id(snapshot.user_id)
        if not uid:
            return
        payload = json.dumps(snapshot.to_dict(), ensure_ascii=False)
        with contextlib.suppress(Exception):
            self._rc.set(self._snap_key(uid), payload)

    def load_snapshot(self, user_id: int | str) -> BrokerPortfolioSnapshot | None:
        uid = normalize_user_id(user_id)
        if not uid:
            return None
        try:
            raw = self._rc.get(self._snap_key(uid))
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return BrokerPortfolioSnapshot.from_dict(parsed)
        except Exception as exc:
            logger.debug("Redis portfolio snapshot load failed for %s: %s", uid, type(exc).__name__)
        return None

    def get_cached_instrument(self, figi: str) -> dict[str, str] | None:
        clean = (figi or "").strip()
        if not clean:
            return None
        try:
            raw = self._rc.hget(KEY_FIGI_MAP, clean)
            if raw:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    return {str(k): str(v) for k, v in parsed.items()}
        except Exception as exc:
            logger.debug("FIGI cache read failed: %s", type(exc).__name__)
        return None

    def cache_instrument(self, figi: str, info: dict[str, str]) -> None:
        clean = (figi or "").strip()
        if not clean:
            return
        with contextlib.suppress(Exception):
            self._rc.hset(KEY_FIGI_MAP, clean, json.dumps(info, ensure_ascii=False))
            self._rc.expire(KEY_FIGI_MAP, _FIGI_TTL_SECONDS)
