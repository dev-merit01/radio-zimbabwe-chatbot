# AirVote

A centrally hosted voting service with an installable Windows staff application. Telegram and WhatsApp messages enter authenticated, deduplicated webhooks. Durable background jobs record votes, match songs and send replies. The staff workspace provides live weekly results, song review, archives, Excel exports and an audit trail.

## Try everything on one Windows PC

Use the latest available installer and [same-computer setup instructions](docs/LOCAL_WINDOWS.md).
Install Python 3.12, run `setup-local.cmd` once, then `start-local.cmd`. Open the
installed app and connect to `http://127.0.0.1:8000`. This isolated local mode uses
SQLite and disables live provider integrations; no hosting is needed.

## Windows installation

The desktop client is now **Tauri 2**. It opens the workspace in its own Windows
application window; it does not launch the default browser. The NSIS installer
includes the offline WebView2 installer and installs for the current Windows user.
Staff PCs do not need Python, Rust, Node.js or a local database.

Download the installer from [AirVote releases](https://github.com/dev-merit01/radio-zimbabwe-chatbot/releases). Open **AirVote** from Start, enter the station's HTTPS server once if it is not
preconfigured, then sign in. Change it using **Application → Connection settings**.
Read [Windows installation and release checks](docs/WINDOWS_TAURI.md).

The client contains no provider credentials or local voting database. The central server and workers must be running. Closing the app does not stop voting. Internet access is required.

To build on Windows, install Node.js 22, Rust MSVC and Visual Studio C++ Build
Tools with the Windows SDK, then run:

```powershell
.\desktop\build.ps1
```

## Automatic desktop updates (AirVote 2.4.0+)

The Windows app checks for newer **signed** desktop releases when it starts.
A staff member can approve installation or postpone it, and can check manually
using **Help → Check for updates…**. Updates are downloaded from GitHub Releases
and signature-verified before installation. The server and vote workers stay
online while the Windows client updates.

The repository owner must complete the one-time private-key setup documented in
[Secure Windows update setup](docs/AUTO_UPDATES.md) before the first signed
version 2.4.0 release can be published. The private signing key must never be
committed or shared. Existing 2.3.0 desktop installations need one manual
installer upgrade to obtain the updater. Changes to Railway-hosted dashboard
pages or the vote processing backend do **not** require a desktop upgrade.

## Local development

Use Python 3.12. These commands initialise a new development database, not an existing production installation:

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
python scripts/setup_server.py
python manage.py createsuperuser
python manage.py runserver
```

In a second terminal with the same environment:

```bash
python manage.py run_vote_worker --allow-sqlite
```

Sign in at http://127.0.0.1:8000. No demonstration passwords or listener data are installed by this setup. Public registration is disabled. Staff accounts require a station profile; reviewers need `voting.change_cleanedsong`, catalogue contributors need `voting.add_cleanedsong`, and chart publishers need `voting.add_weeklychart`.

## Production and validation

Read [the central-server handover](docs/WINDOWS_V2.md), [Tauri desktop handover](docs/WINDOWS_TAURI.md) and [latest voting review](docs/REVIEW_2026-09-26.md). Production requires PostgreSQL, Redis, HTTPS and supervised intake, matching and reply workers. Rehearse migrations on a backup before changing live services.

```bash
pytest -q
python manage.py check
python manage.py makemigrations --check --dry-run
ruff check --select F,E9 apps radio_zimbabwe desktop
pip-audit -r requirements.txt
```

The CI workflow runs PostgreSQL tests, browser journeys and a Windows installer build. The concurrency test deliberately skips on SQLite. Real provider delivery and interactive Windows installation remain separate acceptance checks.

Legacy `process_votes`, `llm_match`, `clear_database` and polling commands are retired. Use the audited workspace and v2 worker. `load_songs --station radio_zimbabwe` adds missing songs for review without changing existing decisions. `enrich_spotify --station radio_zimbabwe` adds metadata without approving songs or changing vote identity.

## AirVote 2.2.0

Use [versioned releases](https://github.com/dev-merit01/radio-zimbabwe-chatbot/releases) for the installer EXE and separate source ZIP; Actions artifacts expire.
See [release instructions](docs/RELEASE_2.2.0.md) for voting, station passwords and upgrades, and [API setup](docs/API_SETUP.md) for connected mode.

## Station accounts and saved editions

See [station accounts and chart editions](docs/STATIONS_AND_CHARTS.md) for account approval, administrator controls, Saturday Top 20/50 archives and December Top 50 publication.

## Railway hosting

See [the Railway deployment guide](docs/RAILWAY.md) for the web service, durable
vote worker, PostgreSQL, Redis, environment variables and production cutover.

## Commercial licensing

AirVote supports Kuiper Data Labs-issued Ed25519-signed, company-wide licences.
One broadcasting company licence covers all its registered radio stations.
Licence verification runs on the central server, while voting ingestion remains
protected from accidental licence-related interruption. Licence enforcement is
disabled by default pending controlled activation. Consult
[commercial licensing operations](docs/COMMERCIAL_LICENSING.md) before enabling.

This repository includes a proprietary software notice in LICENSE. Third-party
open-source components remain governed by their individual licence terms.
