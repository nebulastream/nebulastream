# Workspace isolation

DevPod uses its default container layout: a workspace named `cloud40-nes1` is
opened at `/workspaces/cloud40-nes1`. Its host checkout can live on a different
filesystem; host storage paths are not exposed as the container's project path.

Writable agent-state, worktree, dependency, compiler, and test-cache volumes are
scoped with `${devcontainerId}`. Different workspaces get separate writable data,
while recreating the same workspace retains it. Do not replace these volume
names with fixed shared names if agents should be isolated from one another.

No Docker socket is forwarded and Docker-outside-of-Docker is not installed.
Keep `ENABLE_DOCKER_TESTS` disabled; Docker-backed tests and image-packaging
workflows require a separately configured environment. Matching the host and
container checkout paths is not required for ordinary development.

Choose the remote DevPod agent's `dataPath` before creating Git-based workspaces
to control where host checkouts and CMake build trees are stored. Docker's
`data-root` controls images, layers, build cache, and named volumes separately.
Set `TMPDIR` for the remote agent to place feature staging on that filesystem too.

DevPod v0.6.15 also injects a fixed `devpod-clion` download volume. Providers
running multiple workspaces should scope that automatically added IDE volume
per workspace as well; the `cloud-40-rootless` provider does so at the Docker
command boundary.

# Untracked CMake presets

Container creation and startup automatically run `setup-cmake-presets.sh`
(`/usr/local/bin/nes-setup-cmake-presets.sh`), copying
`.devcontainer/CMakeUserPresets.template.json` into the checkout root as
`CMakeUserPresets.json` and adding `CMakeUserPresets.json` to `.git/info/exclude`.
Because `CMakeUserPresets.json` is never tracked by Git,
it remains intact across branch switches to upstream branches without polluting
`git status`, and local customizations are preserved unless `--force` is passed.
For additional Git worktrees (for example under `/worktrees/<name>`), run:

```sh
/usr/local/bin/nes-setup-cmake-presets.sh /worktrees/<name>
```

# Bazel overlay and Buildbarn SSH tunnel

On the Bazel devcontainer branch (`lr/devcontainer-bazel`), the image ships
Bazelisk (`bazel`) and the CLion `Bazel for CLion` (`clwb`) plugin. Container
creation and startup run `setup-bazel.sh` (`/usr/local/bin/nes-setup-bazel.sh`),
which:

- installs the untracked Bazel overlay from `origin/ls/bazel-main` via
  `nes-bazel-overlay install` (hiding overlay paths per worktree via
  `core.excludesFile`);
- writes an untracked `user.bazelrc` pointing `--config=remote` at
  `grpc://127.0.0.1:8980` (`BLAKE3` digests, `/tmp/bazel` RAM-backed output root,
  and remote disk cache disabled);
- writes an untracked `.bazelproject` with `--config=remote` on `build_flags`,
  `sync_flags`, and `test_flags` so CLion delegates builds and tests to
  Buildbarn;
- installs the `nes-bazel` and `nes-build` skills into user-level agent directories
  so they remain available after switching branches.

Buildbarn port forwarding (`127.0.0.1:{8980,8081,8082}`) uses:

```sh
ssh -N -J larose-ldap@sr630-wn-a-01.dima.tu-berlin.de \
  -L 8980:127.0.0.1:8980 -L 8081:127.0.0.1:8081 -L 8082:127.0.0.1:8082 \
  bbtunnel@sr630-wn-a-31.dima.tu-berlin.de
```

Inspect or manage the tunnel inside the container with:

```sh
nes-bazel-tunnel status
nes-bazel-tunnel ensure
```

On `cloud-40`, the provider's host-side tunnel service binds `127.0.0.1:{8980,8081,8082}`
directly inside the container's network namespace using a dedicated host-only key,
so neither local-PC tunneling nor exposing the private key inside the container
is required.

# Antigravity terminal agent

The thin image installs Google's native [Antigravity CLI](https://antigravity.google/cli)
as `agy` on PATH (not the desktop IDE). The initial release is pinned to **1.5.9**,
with SHA-512-verified downloads for Linux x86-64 and ARM64. Update the release
identifier and both checksums together in
[the installer](.devcontainer/install-antigravity.sh#L5) when bumping it.
Antigravity can subsequently self-update during normal use.

Run `agy` in the workspace to launch the interactive TUI and complete Google
sign-in; `agy --help` lists non-interactive options. No credentials are baked
into the image. Its settings, authentication, and conversation state under
`/root/.gemini` are persisted in a workspace-scoped volume, isolated from other
DevPods. CLI-specific settings live in
`/root/.gemini/antigravity-cli/settings.json`.

To install the pinned release into an existing running container without a rebuild:

```sh
bash .devcontainer/install-antigravity.sh
agy --version
```

The installer defaults to `/usr/local/bin`; set `ANTIGRAVITY_INSTALL_DIR` to
choose another destination. It does not edit shell profiles. Existing containers
need recreation with the updated devcontainer configuration to gain the new
persistent state volume; installing the binary alone does not add a mount.

# CLion plugins

Container creation installs NES-Systest-Runner 1.5 and
[IDE Index MCP Server](https://github.com/hechtcarmel/jetbrains-index-mcp-plugin)
5.20.3 into the CLion 2026.3 backend. Both release downloads are checksum-pinned.

The index plugin installer also applies `mcp-plugin.xml`, selecting the same 35
tools enabled in the CLion backend, including `ide_open_file` and
`ide_get_active_file`. It replaces the exposed-tool selection on every run while
preserving other MCP preferences, such as the server port and history size.

Set `NES_CLION_VERSION` in `containerEnv` for another CLion version, or set
`NES_CLION_PLUGINS_DIR` to override the backend plugins directory directly.
Settings default to `${XDG_CONFIG_HOME:-$HOME/.config}/JetBrains/CLion2026.3`
(using `NES_CLION_VERSION` when set). Set `NES_CLION_CONFIG_DIR` to override that
configuration directory.

For an existing container, stop the CLion backend, run the installer, then start
the backend again so it loads the settings without overwriting them on shutdown:

```sh
bash .devcontainer/install-index-mcp-plugin.sh
```

After opening a project, the MCP plugin's default CLion endpoint is
`http://127.0.0.1:29177/index-mcp/streamable-http` inside the container. Configure
agents using the plugin's **Install on Coding Agents** button or its upstream
documentation.

## Shared project skills

The shared `clang-tidy-loop`, `debug-mcp`, `nes-build`, and `verify-changes` workflows live in
`.agents/skills/`. Pi discovers that project directory directly, so devcontainer
setup does not copy these skills into user-level state. Reload the agent session
after moving or editing skills to refresh discovery.

The `/root/.claude` volume and Claude bootstrap configuration remain unchanged:
they store Claude CLI user data, not the shared project skills.

## Pi extensions

Pi extensions are maintained separately in
[Artraxon/pi-setup](https://github.com/Artraxon/pi-setup), checked out locally at
`.devcontainer/pi/`. NebulaStream ignores that entire directory, including its
nested Git repository; it is also excluded from the Docker build context.

On container creation, `setup-pi.sh` clones the repository over HTTPS if missing,
or pulls `main` with `--ff-only` if already present, then runs its installer.
It refuses to update dirty checkouts, unexpected origins/branches, or divergent
history rather than overwriting local work. To update an existing container:

```sh
bash .devcontainer/setup-pi.sh
```

Override `PI_SETUP_REPOSITORY` and/or `PI_SETUP_BRANCH` to use a fork or another
branch. To reinstall the current checkout without pulling, run
`bash .devcontainer/pi/install.sh`.

See [`pi/README.md`](pi/README.md) for shortcuts, PTY behavior, requirements, and
tests. Save active PTY work before `/reload`, since reload terminates those
sessions. The native shell-color runtime patch requires restarting Pi.

### NES notification skill

The NES-specific `nes-notifications` skill is maintained here under
`skills/nes-notifications/`, not in the generic Pi setup repository. Container
setup installs its instructions and Python relay through `install-pi-skills.sh`.
Use `/skill:nes-notifications` to connect a user-provided NES query to Pi; it does
not start a demo or a continuous query automatically.

The relay creates a private Unix socket for NES's JSON File sink, filters its
initial schema line, and forwards each JSON message over a fresh connection to
Pi, checking the acknowledgement. Pi's notification extension needs no
NES-specific changes. A supervised SQL template uses `@NES_NOTIFY_SOCKET@`
inside the sink's quoted `FILE_PATH`. The helper creates the socket before
starting NES and terminates/reaps its own worker when stopped. NES must be built
with File sink Unix-domain socket support.

To reinstall only the project skill or run its tests:

```sh
bash .devcontainer/install-pi-skills.sh
bash .devcontainer/test-pi-skills.sh
```

Tests use local fake sockets and workers, without model calls or a live Pi
session. The receiver integration test uses `.devcontainer/pi/` by default;
set `PI_SETUP_CHECKOUT` to test another Pi setup checkout. That integration test
is explicitly skipped if no checkout exists. Pi must be on PATH for the skill
metadata test. Reload/restart Pi to discover newly installed skills; save active
managed work before `/reload`.

### Pinned OpenAI Toolkit

After installing the custom extensions, `setup-pi.sh` installs
[pi-openai-toolkit](https://github.com/awoaCrim/pi-openai-toolkit) at reviewed commit
`37787051aa6e566dad0c028d49e20ded3ec72f25` using Pi's Git-package manager.
The full commit is pinned in `install-pi-openai-toolkit.sh`; it is not a moving
branch or tag. The package declaration and checkout persist in `/root/.pi`.
To install/reconcile only this package:

```sh
bash .devcontainer/install-pi-openai-toolkit.sh
```

No Toolkit policy is overridden: its default remote compaction applies to
eligible models, image generation stays off, and web search remains unmanaged.
Request/response capture stays off by default; keep it disabled unless debugging.
The installer also applies `patches/pi-openai-toolkit-hide-fast-status.patch`:
only the persistent `Fast ON/OFF/N/A` status indicator is hidden. `/fast`, its
notifications, session preference, and request behavior remain unchanged. The
patch is idempotent and fails rather than guessing if the pinned source changes.
Reapply it with the same installer after manually reconciling package updates.
Run `/reload` after installation (save active PTY work first).

The devcontainer retains the integration settings: installing the Pi CLI in the
Docker image, persisting `/root/.pi`, setting `EDITOR=vim`, and calling the
extension installer. CLion backend plugin installers remain here because they
are container/IDE setup rather than Pi extensions.
