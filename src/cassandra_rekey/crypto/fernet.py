from cryptography.fernet import Fernet, InvalidToken

from cassandra_rekey.crypto.base import EncryptProvider


class FernetProvider(EncryptProvider):
    """AES-128-CBC + HMAC via cryptography's Fernet.

    The old key is used only for ``decrypt`` and the new key only for ``encrypt``.
    """

    def __init__(self, old_key: bytes, new_key: bytes, new_key_version: str) -> None:
        if old_key == new_key:
            raise ValueError("old_key and new_key must differ")
        self._old = Fernet(old_key)
        self._new = Fernet(new_key)
        self._version = new_key_version

    @property
    def key_version(self) -> str:
        return self._version

    def decrypt(self, ciphertext: bytes) -> bytes:
        try:
            return self._old.decrypt(ciphertext)
        except InvalidToken as e:
            raise ValueError("decryption failed: token invalid or wrong key") from e

    def encrypt(self, plaintext: bytes) -> bytes:
        return self._new.encrypt(plaintext)
