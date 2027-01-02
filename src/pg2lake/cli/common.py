"""What several commands share: the settings of the running command, and options that name engines and formats."""

from ..connection.config import Settings, make_settings

# --url / --password / --schema / --home of the running command (set by main).
CONNECTION: dict = {}


def get_settings() -> Settings:
    """Settings for this command: its connection options, then the environment, then pg2lake.toml."""
    from ..copies import dropped

    settings = make_settings(**CONNECTION)
    dropped.clean(settings).tell()
    return settings


def parse_targets(text: str | None) -> set[str] | None:
    """--formats / --targets: file formats and table formats (iceberg, delta); None = all."""
    from ..connection.workspaces import is_iceberg
    from ..copies.formats import parse_formats

    if not text or text == "all":
        return None
    names = [n.strip() for n in text.split(",") if n.strip()]
    # "iceberg@backup" is the Iceberg copy of the replication called backup.
    table_fmts = {n for n in names if n == "delta" or is_iceberg(n)}
    file_fmts = [n for n in names if n not in table_fmts]
    return table_fmts | (set(parse_formats(",".join(file_fmts))) if file_fmts else set())


def open_engines_named(text: str | None):
    """--engines value -> opened engines. Fails clearly for unknown names or engines not running."""
    from ..query.engines import open_engines, pick

    return open_engines(get_settings(), pick(text))
