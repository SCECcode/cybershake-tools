# CyberShake Tools

This package is part of the SCEC CyberShake (https://strike.scec.org/scecpedia/CyberShake) seismic hazard analysis platform code base. It provides tools for creating and running CyberShake workflows on distributed systems. These tools are designed to be installed on a workflow submission host, not on a cluster.

For details on creating and running CyberShake workflows, please visit the CyberShake Training wiki at https://strike.scec.org/scecpedia/CyberShake_Workflow_Framework .

## Dependencies

- Java 11 or later
- Python 3.11 or later

## Cloning

To clone this repository in a terminal, run:

```
git clone https://github.com/SCECcode/cybershake-tools.git
```

## Versioning

Choose the next year-based version explicitly. For example, to release `2026.11.0` from the repository root:

1. Preview the bump: `uvx --from commitizen cz bump 2026.11.0 --dry-run --yes`
1. Create the release commit and `v2026.11.0` tag: `uvx --from commitizen cz bump 2026.11.0 --yes`

Replace `2026.11.0` with the intended version. The bump updates `pyproject.toml`, `src/cybershake/version.py`, `docs/conf.py`, and `CHANGELOG.md`.
