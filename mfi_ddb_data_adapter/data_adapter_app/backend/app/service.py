"""Production UI and API for the Windows service, on one loopback port."""

from pathlib import Path

from starlette.applications import Starlette
from starlette.routing import Mount
from starlette.staticfiles import StaticFiles

from .main import app as api


def create_app(build_dir: Path | None = None) -> Starlette:
    build_dir = build_dir or Path(__file__).resolve().parents[2] / "frontend" / "dist"
    if not (build_dir / "index.html").is_file():
        raise RuntimeError("Frontend build is missing; rerun setup.bat install.")
    # Mounted applications do not receive lifespan events themselves. Run the
    # backend lifespan exactly once so connection persistence/recovery still runs.
    return Starlette(
        routes=[
            Mount("/api", app=api),
            Mount("/", app=StaticFiles(directory=build_dir, html=True)),
        ],
        lifespan=api.router.lifespan_context,
    )
