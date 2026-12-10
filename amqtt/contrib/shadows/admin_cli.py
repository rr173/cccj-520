"""Command-line administration for the SQLite device-shadow deployment.

The CLI talks directly to the same SQLite database file the broker uses, so it
works while the broker is running (WAL permits one writer at a time but
readers never block) as well as while it is stopped::

    python -m amqtt.contrib.shadows.admin_cli register  shadows.db \\
        --name pre-change --shadow dev-A/cfg --shadow dev-B/cfg
    python -m amqtt.contrib.shadows.admin_cli list      shadows.db
    python -m amqtt.contrib.shadows.admin_cli get       shadows.db --name pre-change
    python -m amqtt.contrib.shadows.admin_cli apply     shadows.db --name pre-change
    python -m amqtt.contrib.shadows.admin_cli delete    shadows.db --name pre-change
    python -m amqtt.contrib.shadows.admin_cli compact   shadows.db
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
import typer

from amqtt.contrib.shadows.admin import (
    RollbackError,
    ShadowAdminService,
    UnknownRollbackPointError,
    configure_sqlite_engine,
    dumps_result,
)
from amqtt.contrib.shadows.models import sync_shadow_base

app = typer.Typer(help="Local device-shadow rollback and compaction administration.")


def _connection(db_path: Path) -> str:
    return f"sqlite+aiosqlite:///{db_path.resolve()}"


def _print(payload: Any) -> None:
    typer.echo(dumps_result(payload).decode("utf-8"))


def _make_service(db_path: Path) -> tuple[Any, ShadowAdminService]:
    engine = create_async_engine(_connection(db_path))
    configure_sqlite_engine(engine)
    session_maker = async_sessionmaker(engine, expire_on_commit=False)
    return engine, ShadowAdminService(session_maker, engine)


async def _run(coro: Any) -> Any:
    return await coro


@app.command()
def register(
    db_path: Path = typer.Argument(..., exists=True, readable=True, help="SQLite shadow database file"),
    name: str = typer.Option(..., "--name", "-n", help="Rollback point name"),
    shadow: list[str] = typer.Option(
        ...,
        "--shadow",
        "-s",
        help="Shadow as device_id/shadow_name; repeat for each member of the group",
    ),
) -> None:
    """Register a rollback point over a group of existing shadows."""
    shadows = []
    for item in shadow:
        parts = item.split("/", 1)
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise typer.BadParameter(f"shadow '{item}' must look like device_id/shadow_name")
        shadows.append((parts[0], parts[1]))

    async def _main() -> None:
        engine, service = _make_service(db_path)
        async with engine.begin() as conn:
            await sync_shadow_base(conn)
        try:
            summary = await service.register_rollback_point(name, shadows)
            _print(summary)
        finally:
            await engine.dispose()

    _execute(_main)


@app.command(name="list")
def list_points(
    db_path: Path = typer.Argument(..., exists=True, readable=True, help="SQLite shadow database file"),
) -> None:
    """List every registered rollback point."""

    async def _main() -> None:
        engine, service = _make_service(db_path)
        try:
            summaries = await service.list_rollback_points()
            _print({"rollback_points": summaries})
        finally:
            await engine.dispose()

    _execute(_main)


@app.command()
def get(
    db_path: Path = typer.Argument(..., exists=True, readable=True, help="SQLite shadow database file"),
    name: str = typer.Option(..., "--name", "-n", help="Rollback point name"),
) -> None:
    """Show one rollback point including the stored desired documents."""

    async def _main() -> None:
        engine, service = _make_service(db_path)
        try:
            _print(await service.get_rollback_point(name))
        finally:
            await engine.dispose()

    _execute(_main)


@app.command()
def apply(
    db_path: Path = typer.Argument(..., exists=True, readable=True, help="SQLite shadow database file"),
    name: str = typer.Option(..., "--name", "-n", help="Rollback point name"),
) -> None:
    """Restore the whole group's desired settings in one transaction."""

    async def _main() -> None:
        engine, service = _make_service(db_path)
        try:
            new_versions = await service.apply_rollback_point(name)
            _print(
                {
                    "applied": name,
                    "new_versions": {f"{d}/{n}": v for (d, n), v in new_versions.items()},
                }
            )
        finally:
            await engine.dispose()

    _execute(_main)


@app.command()
def delete(
    db_path: Path = typer.Argument(..., exists=True, readable=True, help="SQLite shadow database file"),
    name: str = typer.Option(..., "--name", "-n", help="Rollback point name"),
) -> None:
    """Delete a rollback point by name."""

    async def _main() -> None:
        engine, service = _make_service(db_path)
        try:
            await service.delete_rollback_point(name)
            _print({"deleted": name})
        finally:
            await engine.dispose()

    _execute(_main)


@app.command()
def compact(
    db_path: Path = typer.Argument(..., exists=True, readable=True, help="SQLite shadow database file"),
    batch_size: int = typer.Option(512, "--batch-size", help="Rows deleted per short transaction"),
) -> None:
    """Reclaim shadow-history space while device updates keep flowing."""

    async def _main() -> None:
        engine, service = _make_service(db_path)
        try:
            result = await service.compact_shadow_history(batch_size=batch_size)
            _print(result)
        finally:
            await engine.dispose()

    _execute(_main)


def _execute(main: Any) -> None:
    try:
        asyncio.run(main())
    except UnknownRollbackPointError as exc:
        typer.echo(json.dumps({"code": exc.code, "message": str(exc)}), err=True)
        # Exit codes must fit in 0-255; surface a stable not-found code.
        raise typer.Exit(code=4) from exc
    except RollbackError as exc:
        typer.echo(json.dumps({"code": exc.code, "message": str(exc)}), err=True)
        raise typer.Exit(code=1) from exc


if __name__ == "__main__":
    app()
