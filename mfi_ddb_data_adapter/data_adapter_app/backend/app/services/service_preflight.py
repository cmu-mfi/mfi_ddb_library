"""Read saved Local Files paths without starting adapters or changing SQLite."""

import json
import sqlite3
from pathlib import Path


def local_files_directories(database: str, backend: str) -> list[str]:
    database = Path(database)
    if not database.exists():
        return []
    directories = set()
    with sqlite3.connect(
        database.resolve().as_uri() + "?mode=ro", uri=True
    ) as connection:
        for name, config in connection.execute(
            "SELECT adapter_name, adapter_cfg FROM connections"
        ):
            if name != "Local Files":
                continue
            for value in json.loads(config)["watch_dir"]:
                path = Path(value)
                if not path.is_absolute():
                    path = Path(backend) / path
                path = path.resolve()
                if not path.is_dir():
                    raise ValueError(
                        f"Saved Local Files watch directory does not exist: {path}"
                    )
                directories.add(str(path))
    return sorted(directories)
