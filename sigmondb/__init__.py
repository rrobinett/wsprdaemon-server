"""sigmondb: ClickHouse registry of chirp (CODAR) and HFDL receptions."""

SCHEMA_VERSION = 1

# Per table, the schema versions ingest accepts; a table not named here takes
# SCHEMA_VERSION only.  station_drift 2 (2026-12-08) adds the station's own
# report: designator, site, role, versions, instruments, clients, actions.
ACCEPTED_SCHEMA_VERSIONS = {"station_drift": (1, 2)}
