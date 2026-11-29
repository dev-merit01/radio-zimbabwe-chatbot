# AirVote 2.2.0 — Windows application

For a trial entirely on one PC, follow [LOCAL_WINDOWS.md](LOCAL_WINDOWS.md).
The local profile uses `http://127.0.0.1:8000`; hosted servers still require HTTPS.
The Windows CI job builds, installs and checks native startup, local Django
sign-in-page loading and single-instance behavior. Clean-machine acceptance and
signing remain release requirements.

## What staff install

The client is a Tauri 2 Windows application with a native window, application
menu, taskbar identity and a per-user NSIS installer. Opening the Start Menu
shortcut starts `voting-studio.exe` and displays the station workspace inside its
own WebView2 window. There is no default-browser launch or local development
server to start. Staff machines need no Python, Node.js, Rust or PostgreSQL.

Target: Windows 10/11 x64. The installer embeds Microsoft's offline WebView2
installer, so a missing runtime is handled during installation instead of asking
staff to download it separately. This makes the installer larger. Corporate
device policy can still require administrator involvement. Windows 7, 32-bit
Windows and native ARM64 builds are not acceptance targets for this package.

The central Django service continues to receive votes and run workers. The app
requires connectivity to that service for live data. Installing on another PC
does not create a separate voting database, and closing the app does not stop
the central voting system.

## Everyday use

1. Extract the Windows build artifact and run its `*-setup.exe`.
2. Open **AirVote** from Start. The production installer already knows
   `https://airvote.up.railway.app/`; the connection window stays hidden
   while the application opens its station workspace. Sign in with your
   authorised staff account. No backend address entry is required.
3. If the backend is unreachable, AirVote reveals an offline screen with
   **Retry connection**. The server field remains hidden unless **Connection
   settings** is explicitly selected.
4. For a local trial or an alternate station service, use **Application →
   Connection settings** to configure its server. The local trial uses
   `http://127.0.0.1:8000` after starting `start-local.cmd`.
5. The workspace reconnects automatically when connectivity returns. Closing the main
   window exits the app; launching a second copy focuses the existing instance.
6. Excel exports save under unique filenames in the user's Downloads folder and
   show a completion message. Export URLs remain authenticated by the webview's
   staff session. Existing files are not overwritten.

Sessions use an incognito webview, so staff should expect to sign in after
restarting the application. Only the server address is written to the app's
per-user settings directory. Provider credentials remain on the server.

## Build once, install on multiple computers

The build machine needs Node.js 22, Rust's MSVC toolchain, Microsoft C++ Build
Tools and the Windows SDK. These are build prerequisites, not staff-PC software.

From PowerShell at the repository root:

```powershell
.\desktop\build.ps1
# Optional: preconfigure the address so staff can proceed directly to sign-in.
.\desktop\build.ps1 -ServerUrl 'https://your-real-voting-server.example'
```

Use your actual deployed HTTPS origin, not the illustrative address above.
Output is `src-tauri/target/release/bundle/nsis/*-setup.exe`. The same setup file
can be copied to the other supported Windows PCs.

For CI, the application defaults to `https://airvote.up.railway.app/` even
if the optional repository variable `VOTING_STUDIO_SERVER_URL` is unset or blank.
Set that variable only when deliberately building for another trusted server. Run **Quality checks**; the `windows` job runs Rust tests and
builds the NSIS installer with WebView2, then silently installs it and checks
native-window startup and single-instance behavior on the Windows runner. The artifact is named
`AirVote-Windows-x64`, and includes SHA-256 checksums. A successful
artifact upload is required before an installer can be downloaded.

The professional AirVote artwork is stored as `src-tauri/icons/airvote-icon.svg`.
`npm run desktop:build` generates all Windows icon sizes, including the multi-size
`.ico` used by the installer, executable and shortcuts, before building the NSIS
package. The bundled connection screen uses the same artwork. If a Windows PC
already has an older AirVote installer, download and install a build from the
new icon commit to replace its native icon; refreshing the Railway workspace
alone cannot update the installed EXE icon. Icon appearance is independent of
Authenticode signing and does not bypass Windows SmartScreen.

The Tauri and plugin versions, npm lockfile and generated Cargo lockfile are
committed. Release builds and Rust tests use `--locked` to prevent unexpected
dependency resolution changes. Update dependencies deliberately through review.

## Central-server compatibility

Deploy the companion `/api/desktop/status` endpoint before rolling out this
desktop version. It is a public, read-only compatibility response containing only
the application identifier and desktop protocol version. No votes, listeners,
staff information or secrets are returned. It is not a worker-health endpoint.

For hosted servers, the native launcher checks this endpoint using TLS verification, a 15-second
timeout, a bounded response body and no automatic redirects. This avoids silently
loading a different site or leaving first launch on an unreachable page. A hosted
server must use a valid HTTPS certificate and its final origin address. Plain
HTTP is accepted only for numeric loopback `127.0.0.1` when testing on one PC.

## Security and maintenance

- The bundled setup window alone can read settings or initiate a connection.
  Custom commands are declared in the Tauri application manifest and allowed
  only by a local `setup` capability. Rust also checks the calling window/origin.
- The remote workspace gets no native command, filesystem, shell or opener
  permissions. Main-frame navigation stays on the configured origin, including its port;
  pop-up windows are denied. The app does not include a browser-opening plugin.
- Settings writes are atomic. No provider tokens or staff passwords are embedded
  in the installer. Preconfigured addresses are public configuration, not secrets.
- Only the authenticated chart-export route can trigger a native download.
- The previous pywebview launcher remains in source for historical compatibility
  and its existing tests, but `desktop/build.ps1` and CI now build Tauri. An old
  pywebview installation is a different installer identity: remove it through
  Windows Settings after validating the new app. No silent destructive migration
  of old software or settings is attempted.
- The installer is currently unsigned. Production distribution needs an
  Authenticode signing certificate or managed signing service to reduce Windows
  trust prompts. Do not tell staff to disable SmartScreen. Even signed software
  remains subject to device policy and reputation checks.

## Validation and release checklist

Local automated checks cover the compatibility endpoint and full Python suite,
JavaScript syntax, the installed Tauri configuration schema, explicit capability
boundaries, installer options and required icon assets. Rust policy tests cover
HTTPS/loopback validation, cross-origin navigation, damaged settings and atomic overwrite.
The Playwright desktop test exercises the local UI using a mocked native bridge;
it does not establish native Windows behavior.

Before distribution:

1. Obtain a successful Windows build and run the Rust tests, plus the PostgreSQL
   and browser CI jobs, for the exact commit being distributed.
2. Install on a clean Windows 10 and Windows 11 x64 machine, including a machine
   without WebView2. Confirm runtime installation, shortcuts and uninstall.
3. Check first launch, sign-in, second-instance focus, resizing, Excel download,
   network loss/recovery, invalid certificates, changing servers, exit and relaunch.
4. Verify the remote workspace cannot invoke native setup commands, browse to
   another origin, or launch the system browser.
5. Sign the release, verify its signature and checksum, and test installation
   under the station's actual device policies.

References: [Tauri Windows installers](https://v2.tauri.app/distribute/windows-installer/),
[capabilities](https://v2.tauri.app/security/capabilities/), and
[Windows signing](https://v2.tauri.app/distribute/sign/windows/).
