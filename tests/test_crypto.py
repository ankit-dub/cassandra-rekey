import pytest
from cryptography.fernet import Fernet

from cassandra_rekey.crypto.fernet import FernetProvider


def test_fernet_roundtrip():
    old = Fernet.generate_key()
    new = Fernet.generate_key()
    p = FernetProvider(old, new, "v2")

    pt = b"sensitive-data"
    ct_old = Fernet(old).encrypt(pt)
    decrypted = p.decrypt(ct_old)
    assert decrypted == pt

    ct_new = p.encrypt(pt)
    assert Fernet(new).decrypt(ct_new) == pt


def test_fernet_key_version_exposed():
    old = Fernet.generate_key()
    new = Fernet.generate_key()
    p = FernetProvider(old, new, "v3")
    assert p.key_version == "v3"


def test_fernet_rejects_same_key():
    k = Fernet.generate_key()
    with pytest.raises(ValueError):
        FernetProvider(k, k, "v2")


def test_fernet_decrypt_wrong_key_raises():
    old = Fernet.generate_key()
    new = Fernet.generate_key()
    p = FernetProvider(old, new, "v2")
    bogus = Fernet(Fernet.generate_key()).encrypt(b"hi")
    with pytest.raises(ValueError):
        p.decrypt(bogus)
