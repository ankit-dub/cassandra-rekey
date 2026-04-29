"""Unit tests for the KMS provider with a fake KMSClient.

The fake mimics ``GenerateDataKey`` and ``Decrypt`` semantics: every
``GenerateDataKey`` call returns a fresh AES-256 plaintext + a deterministic
ciphertext that records which CMK wrapped it, so ``Decrypt`` can refuse the
wrong CMK exactly like real KMS would.
"""

import os

import pytest

from cassandra_rekey.crypto.aws_kms import AwsKmsProvider


class FakeKMS:
    def __init__(self) -> None:
        self._store: dict[bytes, tuple[str, bytes]] = {}
        self._counter = 0

    def generate_data_key(self, *, KeyId: str, KeySpec: str) -> dict:
        assert KeySpec == "AES_256"
        self._counter += 1
        plaintext = os.urandom(32)
        wrapped = f"wrapped-{self._counter}".encode()
        self._store[wrapped] = (KeyId, plaintext)
        return {"Plaintext": plaintext, "CiphertextBlob": wrapped}

    def decrypt(self, *, CiphertextBlob: bytes, KeyId: str) -> dict:
        record = self._store.get(CiphertextBlob)
        if record is None:
            raise RuntimeError("InvalidCiphertextException")
        cmk, plaintext = record
        if cmk != KeyId:
            raise RuntimeError("AccessDeniedException: wrong CMK")
        return {"Plaintext": plaintext}


@pytest.fixture
def fake_kms() -> FakeKMS:
    return FakeKMS()


def test_kms_roundtrip(fake_kms: FakeKMS):
    old = "arn:old"
    new = "arn:new"
    pt = b"the answer is 42"

    # Seed an old-CMK ciphertext through a provider configured with old==old (legal at write).
    seed = AwsKmsProvider(
        old_cmk_arn="arn:unused", new_cmk_arn=old, new_key_version="v1", kms_client=fake_kms
    )
    old_blob = seed.encrypt(pt)

    rekey = AwsKmsProvider(
        old_cmk_arn=old, new_cmk_arn=new, new_key_version="v2", kms_client=fake_kms
    )
    assert rekey.decrypt(old_blob) == pt
    new_blob = rekey.encrypt(pt)
    assert new_blob != old_blob

    final = AwsKmsProvider(
        old_cmk_arn=new, new_cmk_arn="arn:next", new_key_version="v3", kms_client=fake_kms
    )
    assert final.decrypt(new_blob) == pt


def test_kms_rejects_same_arn():
    with pytest.raises(ValueError):
        AwsKmsProvider(
            old_cmk_arn="arn:x",
            new_cmk_arn="arn:x",
            new_key_version="v2",
            kms_client=FakeKMS(),
        )


def test_kms_decrypt_with_wrong_cmk_fails(fake_kms: FakeKMS):
    seed = AwsKmsProvider(
        old_cmk_arn="arn:unused",
        new_cmk_arn="arn:A",
        new_key_version="v1",
        kms_client=fake_kms,
    )
    blob = seed.encrypt(b"secret")
    rekey = AwsKmsProvider(
        old_cmk_arn="arn:B",  # wrong CMK
        new_cmk_arn="arn:C",
        new_key_version="v2",
        kms_client=fake_kms,
    )
    with pytest.raises(RuntimeError):
        rekey.decrypt(blob)


def test_kms_truncated_blob_rejected(fake_kms: FakeKMS):
    p = AwsKmsProvider(
        old_cmk_arn="arn:A",
        new_cmk_arn="arn:B",
        new_key_version="v2",
        kms_client=fake_kms,
    )
    with pytest.raises(ValueError):
        p.decrypt(b"\x00\x00\x00\x00")  # zero-length wrapped key
    with pytest.raises(ValueError):
        p.decrypt(b"\x00\x00\x00\x05short")  # claims 5 wrapped bytes but no nonce/payload


def test_kms_key_version_exposed(fake_kms: FakeKMS):
    p = AwsKmsProvider(
        old_cmk_arn="arn:A",
        new_cmk_arn="arn:B",
        new_key_version="kms-v7",
        kms_client=fake_kms,
    )
    assert p.key_version == "kms-v7"


def test_kms_each_encrypt_uses_fresh_dek(fake_kms: FakeKMS):
    p = AwsKmsProvider(
        old_cmk_arn="arn:A",
        new_cmk_arn="arn:B",
        new_key_version="v2",
        kms_client=fake_kms,
    )
    a = p.encrypt(b"payload")
    b = p.encrypt(b"payload")
    assert a != b  # fresh DEK + fresh nonce per call
