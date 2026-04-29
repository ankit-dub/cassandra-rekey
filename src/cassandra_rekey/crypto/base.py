from typing import Protocol, runtime_checkable


@runtime_checkable
class EncryptProvider(Protocol):
    """Decrypts ciphertext written under the previous key and re-encrypts under the new key.

    Implementations must be stateless beyond the bound key material so workers can
    invoke ``decrypt`` and ``encrypt`` concurrently without external locking.
    """

    @property
    def key_version(self) -> str:
        """Identifier persisted alongside re-encrypted rows.

        Workers compare this against the row's stored ``key_version`` column to
        skip rows that are already on the new key — the idempotency contract.
        """
        ...

    def decrypt(self, ciphertext: bytes) -> bytes:
        """Decrypt with the *old* key. Raise on tamper / wrong-key."""
        ...

    def encrypt(self, plaintext: bytes) -> bytes:
        """Encrypt with the *new* key."""
        ...
