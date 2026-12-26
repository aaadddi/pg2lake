"""pg2lake: copy Postgres tables into open file and table formats, prove the copies are
identical, and compare their size and speed. Start with pg2lake.connect()."""

from importlib.metadata import PackageNotFoundError, version

from .api import Lake, connect

try:
    __version__ = version("pg2lake")
except PackageNotFoundError:   # running from a source folder that was never installed
    __version__ = "0+unknown"


def main(argv: list[str] | None = None) -> None:
    """The `pg2lake` command."""
    from .cli.main import main as cli_main

    cli_main(argv)


__all__ = ["Lake", "connect", "main", "__version__"]
