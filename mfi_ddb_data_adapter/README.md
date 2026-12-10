# Data Adapter App

The [Data Adapter Application](data_adapter_app/README.md) is a FastAPI backend and React/Vite frontend for configuring and monitoring `mfi_ddb` adapters.

## Install and build from source

Download and extract this repository, or clone it if you already have Git. From the repository root, run the command for your OS. Python, Node.js, npm, uv, and Docker do **not** need to be installed beforehand.

**Linux / macOS:**

```bash
bash mfi_ddb_data_adapter/setup.sh
```

**Windows**, open Command Prompt or PowerShell **as administrator**, then run:

```bat
.\mfi_ddb_data_adapter\setup.bat
```

The batch file uses Windows' built-in PowerShell and the adjacent `windows-service.ps1` helper without changing the machine's execution policy. Keep the module's files together. Both entry points work from paths containing spaces and locate the application relative to the script, independently of the working directory.

The installer:

1. Checks the OS and CPU architecture and installs missing OS runtime packages where supported.
2. Downloads the latest **uv** into `.tools/uv`, without changing your shell profile, global PATH, or default Python/Node.
3. Uses uv to install the latest available **Python 3.12 patch**, then creates an isolated environment in `.tools/venvs/<python-version>`.
4. Reads the official Node release index, selects the newest stable **LTS** release, downloads Node and bundled npm for your platform, and verifies the archive against its published SHA-256 checksum before extracting it into `.tools/node`.
5. Installs `data_adapter_app/backend/requirements.txt`, including `mfi_ddb` from PyPI and all its transitive dependencies, with the compatibility constraint embedded in the installer. Native numerical/vision packages use binary wheels rather than requiring a local compiler.
6. Runs `npm ci --include=dev --include=optional --engine-strict` against the committed frontend lockfile, then `npm run build` to create `frontend/dist`.
7. Checks Python dependency consistency, SQLite, OpenCV/Open3D imports, backend imports, adapter discovery, Node/npm, and the frontend build. It records a successful dependency installation only after these checks pass.
8. On Windows, installs and starts the **MFI Data Adapter App** Windows service, verifies the UI and API over HTTP, and enables automatic delayed startup and crash recovery. Linux/macOS retain the foreground launcher.

**Why Python 3.12?** Python has no LTS release channel. The current `mfi_ddb` package declares `requires-python = ">=3.8,<3.13"`; installing the newest Python release would violate that requirement. The installer deliberately uses the latest compatible 3.12 patch known to the freshly downloaded uv release. Node uses its actual LTS channel. See [uv's Python documentation](https://docs.astral.sh/uv/guides/install-python/) and [Node's release policy](https://nodejs.org/en/about/previous-releases).

The script installs only this application and its dependencies. It does not install the setup wizard, database nodes, retrieval API, or Docker.

On macOS the installer excludes Open3D 0.20.0 because its wheel links to an external Homebrew `libusb` rather than bundling it ([upstream issue](https://github.com/isl-org/Open3D/issues/7586)). The compatible 0.19 wheel avoids adding Homebrew/Xcode as application prerequisites.

## Run and verify

**Linux / macOS:**

```bash
bash mfi_ddb_data_adapter/setup.sh start
# Later, verify the existing installation without downloading anything:
bash mfi_ddb_data_adapter/setup.sh check
```

**Windows:**

The default installation starts the service. Open **http://127.0.0.1:3000** for the UI and **http://127.0.0.1:3000/api/docs** for the API. The service uses Uvicorn/Starlette to serve the built frontend and `/api` together on one loopback port; Node and Vite are only needed for building or foreground development. It runs before anyone logs in and starts after a Windows reboot, including after an unexpected shutdown once Windows boots again. Windows may delay automatic startup by a few minutes.

```bat
.\mfi_ddb_data_adapter\setup.bat service-status
.\mfi_ddb_data_adapter\setup.bat check
```

`service-status` checks that the service belongs to this checkout, has automatic startup, is running, and responds on both the UI and API. `check` additionally performs the dependency/build checks without downloading packages. A successful service readiness check does not mean every device is connected; it prints the saved and streaming connection counts.

### Convert an existing Windows installation

Use the **same checkout and backend database** that you used in the lab. Update the source files, including `windows-service.ps1` and the backend files; keep `.tools` and `backend/data/connections.db`.

1. Stop the old terminal-based app with **Ctrl+C**. Back up `backend/data/connections.db` while the backend is stopped.
2. Open Command Prompt/PowerShell **as administrator** and run from the repository root:

   ```bat
   .\mfi_ddb_data_adapter\setup.bat service-install
   ```

3. Open **http://127.0.0.1:3000**. Confirm that your saved Local Files connection resumes and sends a new file to the existing remote broker/pipeline.
4. Reboot the PC, allow delayed startup to finish, and verify the UI, `service-status`, and ingestion again. No terminal or Windows login is needed for the service to run.

`service-install` checks the existing environment, downloads a pinned [WinSW 2.12.0 x64](https://github.com/winsw/winsw/releases/tag/v2.12.0) wrapper if needed, verifies its embedded SHA-256 checksum, checks saved Local Files directories, applies service permissions, installs/updates the service, and starts it. It does not reinstall dependencies or register a new pipeline user. Use `setup.bat install` if dependency/build checks fail or after changing requirements/frontend dependencies; that command also updates the service. Updates stop an existing service before modifying its runtimes/build.

The service keeps the backend working directory at `data_adapter_app/backend`. The database therefore stays at `backend/data/connections.db`, and app logs stay at `backend/logs/app.log`. If the old launcher used `MFI_DAA_DB_PATH`, set that **same path** before `service-install`; relative paths are resolved from `backend`. The installer stores an absolute path in the service configuration. Later reruns preserve that database path and the configured port unless explicitly overridden.

The service sets `MFI_DAA_RESUME_CONNECTIONS=1`: connections saved as **streaming** resume in background tasks, with a broker reachability check and retries every 30 seconds after failures. The UI/API can start while the remote node or network is unavailable. Connections saved as stopped or paused stay stopped. Stop/Delete in the UI cancels pending recovery before changing the connection. Normal service shutdown disconnects adapters without erasing the saved streaming intent, so the next boot can resume them. Existing foreground/Docker deployments keep manual reconnect as their default; they can also opt in with this environment variable.

### Windows service permissions

The default service identity is **NT AUTHORITY\LocalService**, which has no password and does not depend on the logged-in user. Setup grants it read/execute access to this module, modify access to the SQLite directory and backend logs, and read/write access to **saved Local Files watch directories**. Local Files writes a starter file, so read access alone is insufficient. Use dedicated application/database directories on a local fixed disk; do not move the checkout after registering the service.

For a **new** watch folder added after installation, grant access from an administrator terminal before connecting it, or rerun `service-install` after saving the connection:

```bat
icacls "C:\Lab Data" /grant "*S-1-5-19:(OI)(CI)(RX,W)" /T
```

The broker remains the remote address configured in each connection; the service does not install a broker or change MQTT credentials. LocalService can make outbound MQTT connections using those saved credentials. It does not inherit user-specific environment variables, mapped drive letters, encrypted user files, or Windows share credentials. For authenticated network shares, use UNC paths and configure an appropriate account through **Services → MFI Data Adapter App → Properties → Log On**, including its filesystem/share permissions and Log on as a service right. The default installer checks for local fixed disks and rejects network/removable paths; deployment with shares requires separate service-account configuration. Service updates preserve an administrator-selected Log On account.

### Windows service commands and diagnostics

Run installation/control commands as administrator; read-only status/check commands do not require elevation.

```bat
.\mfi_ddb_data_adapter\setup.bat service-stop
.\mfi_ddb_data_adapter\setup.bat service-start
.\mfi_ddb_data_adapter\setup.bat service-restart
.\mfi_ddb_data_adapter\setup.bat service-status
.\mfi_ddb_data_adapter\setup.bat service-remove
```

`service-stop` stops this session; automatic startup remains enabled for the next boot. `service-remove` unregisters automatic startup and retains all dependencies, saved connections and logs. The service is named `MfiDataAdapter` in Windows Service Control Manager. You can also manage it with `services.msc`.

Use `service-install --frontend-port 3001` to select a different service port. Port conflicts fail before registration. Service settings are in `.tools/service/MfiDataAdapter.xml`; keep the matching EXE/XML together. WinSW captures stdout/stderr in `backend/logs/service` with size rotation and writes wrapper diagnostics there. Check these logs, `backend/logs/app.log`, and Windows Event Viewer when startup or device recovery fails. SCM restarts a crashed service after 10, 30, then 60 seconds (repeating the last delay); it never reboots Windows as a recovery action.

### Foreground development (all platforms)

`setup.bat start` or `bash setup.sh start` runs Uvicorn on **http://127.0.0.1:8000** (API docs at `/docs`) and Vite preview on **http://127.0.0.1:3000**. The frontend forwards `/api` to the backend. Ctrl+C stops both, and failure of one stops the other. Stop the Windows service first to prevent duplicate backend processes watching/streaming the same saved files.

Occupied ports produce an error. Choose alternatives with `start --backend-port 8001 --frontend-port 3001` on either OS; the foreground proxy follows the backend port. `--backend-port` applies only to foreground startup. Both service and foreground servers bind to `127.0.0.1`.

Installation checks do not restore saved connections or connect to devices. The Windows service connects to saved devices only after registration/start. Foreground logs and the default database use the same backend directory as the service.

## Supported systems and prerequisites

| OS | Architecture and baseline | OS packages handled automatically |
| --- | --- | --- |
| Linux | x86-64 or ARM64, glibc >= 2.31, kernel >= 4.18; use a supported distro such as Ubuntu 22.04+ or Debian 12+ | CA certificates, curl (or existing wget), tar/gzip if missing; OpenGL/EGL, OpenMP, GLib, C++ and atomic runtimes if missing. Supports apt, dnf, zypper and pacman. |
| macOS | Intel or Apple Silicon, macOS 13.5+ | Uses the OS's Bash, curl, tar/gzip and system libraries. Homebrew and Xcode are not needed for the supplied binary dependencies. |
| Windows | x86-64 Windows 10/11 or Server 2016+, 64-bit Windows PowerShell 5.1+ | Downloads and verifies Microsoft's signed Visual C++ v14 x64 Redistributable if a sufficiently recent runtime is missing. |

Linux may request your sudo password **only** for missing OS packages; do not run the Linux/macOS setup as root. Windows installation and service control require an administrator terminal, including when `--no-system-packages` is set. To prohibit OS package installation, pass `install --no-system-packages`; missing prerequisites then produce an error. On systems with no supported package manager, install the named missing libraries using your OS's package manager and rerun.

32-bit systems, Windows ARM64 and Alpine/musl are not supported by this dependency set. Node's platform requirements and availability of Open3D wheels constrain the supported systems; see [Node's platform matrix](https://github.com/nodejs/node/blob/v26.x/BUILDING.md#platform-list) and [Open3D installation](https://www.open3d.org/docs/release/getting_started.html).

Internet access is required for installation: the OS package repositories, `astral.sh`, GitHub release downloads, `nodejs.org`, PyPI/package files, the npm registry, and (Windows) Microsoft downloads. Allow several GB of free disk space for Open3D and the other dependencies, environments, downloads and caches. A normal system CA trust store is required; HTTPS verification is never disabled.

MQTT streaming needs a reachable broker configured in the app. ROS/ROS2 adapters additionally need the appropriate external ROS environment and compatible Python bindings. Those device/protocol services are not prerequisites for building or opening the app and are not provisioned by this installer. It does not install a broker or a ROS distribution.

## Reruns and troubleshooting

- Rerun the install command after an interrupted download or dependency failure. It refreshes uv, selects the current compatible Python patch and Node LTS, reuses complete local runtime downloads, reinstalls frontend dependencies from the lockfile, and rebuilds. Existing Python packages that still satisfy the requirements can be reused.
- Python environments, runtime versions and caches are kept inside the ignored `.tools` directory. Existing system runtimes and a developer's `backend/.venv` are left alone. Successful older runtime versions may remain in `.tools` after an update.
- If you move the checkout or copy it to another OS, rerun setup; Python environments are not portable. On Windows, run `service-remove` **before** moving the checkout or deleting `.tools`. For a clean reinstall, stop the app/remove its service and remove this module's `.tools` directory and `frontend/node_modules`, then run setup again. The connection database and logs are outside `.tools`.
- A checksum mismatch, unsupported platform, missing native wheel, failed dependency install, or failed build exits nonzero. There is no fallback to an unsupported Python version or unverified Node archive. Dependency errors include the failing command.
- If Windows reports that a restart is required after the C++ runtime install, restart and rerun setup.
- `setup.sh --help` / `setup.bat --help` works without downloading prerequisites.

## Service verification for contributors

Run the focused backend tests with uv (native adapter/device dependencies are stubbed; routing, SQLite and recovery are real):

```bash
cd mfi_ddb_data_adapter/data_adapter_app/backend
uv run --no-project --python 3.12 --with pytest --with fastapi --with httpx --with pyyaml --with python-multipart --with uvicorn pytest tests/test_service.py
```

From the module directory, exercise PowerShell orchestration checks without installing a service:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File tests\windows-service.Tests.ps1
```

The PowerShell checks mock SCM/download/ACL operations, verify generated XML and lifecycle commands, and exercise port conflicts and UI/API readiness failures. They also run with PowerShell 7 on other platforms. Native Windows validation still needs an administrator install, stop/start/restart/remove, a reboot before login, a forced child-process failure, and a real Local Files → remote MQTT ingestion check. Include the missing-broker-at-boot and inaccessible-watch-folder cases.
