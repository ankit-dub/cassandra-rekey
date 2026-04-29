"""AWS KMS envelope encryption provider.

Wire format (per ciphertext blob):

    [wrapped_dek_len:4][wrapped_dek][nonce:12][aes_gcm_ciphertext]

* ``wrapped_dek`` is the AES-256 data key encrypted under a KMS CMK.
* ``nonce`` is a fresh 96-bit random value for AES-GCM.
* ``aes_gcm_ciphertext`` is the payload sealed with the unwrapped data key.

On read we decrypt the wrapped DEK with the *old* CMK, then unseal the payload.
On write we generate a fresh DEK under the *new* CMK and seal the same payload.

Caching of unwrapped DEKs is intentionally omitted — even modest workloads
benefit from per-row keys for blast-radius reasons. If perf becomes a problem,
add an LRU keyed on ``wrapped_dek`` bytes (DEKs are immutable per row).

This module only imports ``boto3`` lazily so the core package does not require
the AWS SDK to be installed.
"""

from __future__ import annotations

import os
import struct
from typing import TYPE_CHECKING

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from cassandra_rekey.crypto.base import EncryptProvider

if TYPE_CHECKING:
    from mypy_boto3_kms import KMSClient
else:
    KMSClient = object  # type: ignore[misc, assignment]


_LEN_PREFIX = struct.Struct(">I")
_NONCE_BYTES = 12


class AwsKmsProvider(EncryptProvider):
    """Envelope-encryption provider backed by AWS KMS GenerateDataKey + Decrypt.

    Two CMKs are bound at construction time:

    * ``old_cmk_arn`` — used only to unwrap DEKs read from existing rows.
    * ``new_cmk_arn`` — used to generate DEKs for re-encrypted rows.

    Rotating to the new CMK is therefore a one-shot rekey job, after which the
    old CMK can be safely scheduled for deletion.
    """

    def __init__(
        self,
        old_cmk_arn: str,
        new_cmk_arn: str,
        new_key_version: str,
        *,
        kms_client: KMSClient | None = None,
    ) -> None:
        if old_cmk_arn == new_cmk_arn:
            raise ValueError("old_cmk_arn and new_cmk_arn must differ")
        self._old_arn = old_cmk_arn
        self._new_arn = new_cmk_arn
        self._version = new_key_version
        self._client = kms_client or _default_client()

    @property
    def key_version(self) -> str:
        return self._version

    def decrypt(self, ciphertext: bytes) -> bytes:
        wrapped_dek, nonce, payload = _split(ciphertext)
        resp = self._client.decrypt(CiphertextBlob=wrapped_dek, KeyId=self._old_arn)
        dek = resp["Plaintext"]
        return AESGCM(dek).decrypt(nonce, payload, associated_data=None)

    def encrypt(self, plaintext: bytes) -> bytes:
        resp = self._client.generate_data_key(KeyId=self._new_arn, KeySpec="AES_256")
        dek = resp["Plaintext"]
        wrapped = resp["CiphertextBlob"]
        nonce = os.urandom(_NONCE_BYTES)
        payload = AESGCM(dek).encrypt(nonce, plaintext, associated_data=None)
        return _join(wrapped, nonce, payload)


def _default_client() -> KMSClient:
    try:
        import boto3
    except ImportError as e:
        raise RuntimeError(
            "AWS KMS provider requires boto3. Install with: pip install 'cassandra-rekey[kms]'"
        ) from e
    return boto3.client("kms")


def _split(blob: bytes) -> tuple[bytes, bytes, bytes]:
    if len(blob) < _LEN_PREFIX.size + _NONCE_BYTES + 1:
        raise ValueError("ciphertext too short")
    (wrapped_len,) = _LEN_PREFIX.unpack_from(blob, 0)
    if wrapped_len < 1 or wrapped_len > 8192:
        raise ValueError(f"wrapped DEK length out of range: {wrapped_len}")
    start = _LEN_PREFIX.size
    end_wrapped = start + wrapped_len
    end_nonce = end_wrapped + _NONCE_BYTES
    if end_nonce > len(blob):
        raise ValueError("ciphertext truncated")
    return blob[start:end_wrapped], blob[end_wrapped:end_nonce], blob[end_nonce:]


def _join(wrapped_dek: bytes, nonce: bytes, payload: bytes) -> bytes:
    if len(nonce) != _NONCE_BYTES:
        raise ValueError(f"nonce must be {_NONCE_BYTES} bytes")
    return _LEN_PREFIX.pack(len(wrapped_dek)) + wrapped_dek + nonce + payload
