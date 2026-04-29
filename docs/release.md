# Releasing cassandra-rekey to PyPI

This project uses [PyPI Trusted Publishers](https://docs.pypi.org/trusted-publishers/)
(OIDC). No long-lived API token is stored in GitHub Secrets — the
`pypa/gh-action-pypi-publish` action authenticates against PyPI using the
GitHub Actions OIDC token issued for the `pypi` deployment environment.

## One-time PyPI setup

1. Reserve the project name on PyPI: <https://pypi.org/account/register/> →
   create the project either by uploading an initial release manually or by
   filing the trusted-publisher form *before* the first release.
2. In the PyPI project settings → **Publishing** → add a Trusted Publisher with:
   - Owner: `ankit-dub`
   - Repository: `cassandra-rekey`
   - Workflow: `release.yml`
   - Environment: `pypi`
3. In GitHub → Settings → Environments → create `pypi` (no secrets needed,
   just the environment so the OIDC `aud` claim resolves).

## Cutting a release

```bash
# 1. Bump src/cassandra_rekey/__init__.py + pyproject.toml [project].version
# 2. Update CHANGELOG.md if/when one exists
# 3. Commit
git commit -am "Release vX.Y.Z"

# 4. Tag and push
git tag vX.Y.Z
git push origin main vX.Y.Z
```

The `Release` workflow then:

1. Verifies the tag (`vX.Y.Z`) matches `cassandra_rekey.__version__`.
2. Runs unit tests.
3. Builds sdist + wheel via `uv build`.
4. Validates metadata with `twine check`.
5. Uploads to PyPI under the `pypi` environment via OIDC.

A bad tag or test failure aborts the upload. The action is idempotent only at
the version level — you cannot re-upload the same `X.Y.Z`. Always bump.

## Pre-release checklist

- [ ] `pytest -m "not integration"` green locally
- [ ] `uv build` produces `cassandra_rekey-X.Y.Z-py3-none-any.whl`
- [ ] `twine check dist/*` reports `PASSED`
- [ ] `__version__` updated in `__init__.py` AND `pyproject.toml`
- [ ] README still renders on GitHub
