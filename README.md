# Omi Collector

[![CI](https://github.com/j2h4u/omi-collector/actions/workflows/ci.yml/badge.svg)](https://github.com/j2h4u/omi-collector/actions/workflows/ci.yml)
[![CodeQL](https://github.com/j2h4u/omi-collector/actions/workflows/codeql.yml/badge.svg)](https://github.com/j2h4u/omi-collector/actions/workflows/codeql.yml)
[![Python 3.14+](https://img.shields.io/badge/python-3.14%2B-blue)](https://www.python.org/)
[![License: PolyForm Noncommercial](https://img.shields.io/badge/license-PolyForm%20Noncommercial-blue)](LICENSE)

**Continuously drain offline audio from an Omi CV1 pendant to your own Linux server.**

Omi Collector discovers a nearby pendant over Bluetooth Low Energy, downloads
its buffered records, survives interrupted transfers, corrects known clock
shifts, and finalizes immutable ready bundles for the audio pipeline that
follows. It works with the stock pendant firmware and runs unattended as a
systemd service.

This is an independent community project. It is not an official Omi or Based
Hardware product. The protocol implementation is grounded in the
[official Omi repository](https://github.com/BasedHardware/omi).

The pendant carries sensitive audio and stock BLE access is not hardened
against every nearby client. Use it only in a trusted radio environment,
restrict access to published bundles, and read the [security notes](docs/SECURITY.md).

## Why

The official mobile app is not the only useful home for pendant audio. A local
collector makes the Omi hardware usable in self-hosted workflows while keeping
capture separate from transcription, diarization, search, and long-term
storage.

Omi Collector provides the narrow first stage:

- detects when the pendant enters Bluetooth range;
- drains the on-device ring as quickly as the link permits;
- resumes after ordinary disconnects and process restarts;
- verifies replayed overlap instead of silently skipping records;
- maps device time around recorded pendant clock changes when possible;
- atomically finalizes sealed ready bundles with per-range UTC metadata;
- records bounded operational metrics and a current runtime snapshot in local state.

It deliberately does **not** transcode, run VAD, transcribe, or call the Omi
cloud. Production downstream processing is orchestrated by Dagster, but the
collector remains an independent producer and has no Dagster runtime
dependency. The collector removes a ready bundle only after a downstream
consumer acknowledges that exact bundle and digest. The consumer must not
acknowledge a bundle while an open speech tail still needs it; the collector
cannot verify the consumer's durable state.

## What comes next

Our production installation passes ready bundles to a private downstream
consumer orchestrated by Dagster. That implementation is not published in
this repository. The consumer prepares temporary audio for voice activity
detection (VAD), keeps only speech for long-term storage, and publishes one
ordinary Ogg Opus file with a compact JSON passport. The passport maps
retained speech back to the real timeline and records removed or missing
intervals.

That processing intentionally lives outside Omi Collector. This repository
ends at durable publication of validated pendant records, so Dagster is not a
runtime dependency and other users can attach a different downstream consumer.

### Pipeline boundary

```text
Omi pendant -> Omi Collector -> ready/<bundle_id> -> downstream consumer -> speech/*.ogg + speech/*.json
```

Omi Collector owns Bluetooth transfer, interruption recovery, sequence-loss
reporting, clock correction, and finalization of ready bundles. Its v2 public
handoff is one immutable directory per artifact in `ready`. Each directory
contains `audio.ogg` and `manifest.json`.

`audio.ogg` is a deterministic single-stream Ogg Opus file containing every
validated non-empty pendant packet in physical order. The manifest binds its
identity, monotonic publication order, audio hash, packet count, public
timeline, and explicit discontinuity facts. Zero-packet records remain in
private replay custody and still affect the timeline. Consumers discover only
complete ready artifacts. The `draft` and `collector` directories remain
internal to Omi Collector, `work` is temporary downstream state, and `speech`
contains the consumer's completed audio and passport artifacts.

A downstream consumer's durable checkpoint acknowledges an artifact by its ID
and `audio_sha256` only after every packet has durable speech or no-speech
handling. The collector validates the complete ACK batch against its private
ledger and replay custody, records retirement, then removes the exact ready
directory and proof. The consumer is responsible for the truth of its ACK;
the collector does not inspect its speech-tail state.

For the technical runtime contract and bounded state-machine checks, see the
[FSM invariants](docs/FSM_INVARIANTS.md).

## Requirements

- Omi CV1 pendant running stock firmware
- Linux with BlueZ and a working Bluetooth adapter
- Python 3.14 or newer
- [`uv`](https://docs.astral.sh/uv/)
- systemd for unattended operation

[`just`](https://github.com/casey/just) and Docker are needed only for local QA,
not for the running collector.

## Try the CLI

```bash
git clone https://github.com/j2h4u/omi-collector.git
cd omi-collector
uv sync --locked
uv run omi-collector --help
uv run omi-collector device --help
uv run omi-collector health
```

Commands that initiate a PHY guard or consume ring data require explicit
confirmation; emergency PHY recovery intentionally does not. Read each device
command's `--help` output first. This matters because stock firmware may advance
its persisted ring checkpoint while serving a read, even when the client never
sends an explicit `ADVANCE` command.

## Production installation

The service runs as the personal, non-root operator account. The checkout,
builds, deployment, and status command all belong to that account. Persistent
pipeline data and configuration remain under `/srv/pipelines/omi`; release
runtime files are kept under `$HOME/.local/share/omi-collector`.

Keep `/srv/pipelines/omi/config.toml` owned and writable by the same personal
user that runs the service. The `collector` and `ready` roots must also be
writable by that user. The installer creates missing roots with that user's
primary group and mode `2750`; existing roots must already match those
requirements and are not recursively changed. It does not touch neighboring
`work` or `speech` directories.

For the one-time unit installation, run this from the operator-owned checkout
after reviewing a clean, committed revision. It stages only that commit in a
unique root-owned directory under `/opt` and removes only that directory:

```bash
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
if [[ -n "$(git status --porcelain)" ]]; then
  printf 'Review and commit a clean candidate before installing the unit.\n' >&2
  exit 1
fi
reviewed_commit=$(git rev-parse --verify 'HEAD^{commit}')
install_root=$(sudo mktemp -d /opt/omi-collector-install.XXXXXX) || {
  printf 'Could not create a root-owned staging directory under /opt.\n' >&2
  exit 1
}
trap 'sudo rm -rf -- "$install_root"' EXIT
sudo bash -o pipefail -c \
  'git -C "$1" archive --format=tar "$2" | tar --extract --directory="$3" --no-same-owner' \
  _ "$repo" "$reviewed_commit" "$install_root"
sudo "$install_root/scripts/install-systemd-unit.sh"
```

The installer binds the unit to the invoking non-root user and installs the
Bluetooth readiness helper and narrow service-control sudoers rules. Enable
BlueZ and deploy as the operator:

```bash
sudo systemctl enable --now bluetooth.service
bluetoothctl show
scripts/deploy-systemd-service.sh
```

Replace `pendant_address` with the uppercase Bluetooth address printed by
`bluetoothctl devices`. `bundle_min_audio_seconds` is the minimum cumulative
captured Opus duration for accepting a publication cohort: `3600` means one
hour of audio, not elapsed waiting time or a maximum chunk size. Admission
follows a complete pendant drain. Smaller drains accumulate in SQLite
indefinitely until the minimum is reached; downstream VAD does not determine
this duration. Valid audio on both sides of an unrecoverable transport gap
within one accepted cohort is published in one ready bundle; its manifest marks
the confirmed loss and any incomparable time boundary.
Automatic scanner admission defaults to 30 seconds of
observations with no gap of 10 seconds or more before GATT opens. To tune it,
set both optional flat keys `presence_arrival_stability_seconds` and
`presence_arrival_max_gap_seconds`; they are omitted from the example because
the defaults are suitable for most installations.
Searching keeps one continuous discovery session and stops it before a GATT
attempt. To duty-cycle the session instead, set the optional flat key
`scan_pause_seconds` to a whole number of seconds: the session then stops
after the scan window and starts again once the pause has passed. The window
defaults to 25 seconds; `scan_window_seconds` changes it and is accepted only
together with a positive pause. Continuous is the default because a paused
session saves little processor time, about a third of one percent of a core
on a host receiving 60 advertisements per second, while every pause adds a
discovery stop and can delay the first sighting of the pendant by its full
length. Every BlueZ discovery
stop can be rejected by the kernel when its own LE window has just ended.
BlueZ 5.88 and later treat that as stopped; on earlier releases one rejected
stop leaves `bluetoothd` reporting discovery with nothing scanning until it is
restarted.
A scanner start that has not answered within its 2 second transition timeout
is not cancelled: the same start is awaited for up to 30 seconds more, and the
journal reports when it completes. A start still pending after that closes the
collector as before.
The optional flat key `scan_silence_seconds` defaults to `15` positive
seconds and sets the all-device receive-fault threshold; pendant absence does
not count as a scan fault.
The setup grants only the required service start, stop, and restart operations.
It does not create separate service or build accounts. Complete the first
successful deployment before rebooting because the unit has no selected
runtime before then.

Follow the service with:

```bash
systemctl status omi-collector.service
journalctl -u omi-collector.service -f
```

### Observability

The service uses `INFO` journal output for durable operator signals: readiness,
transfer progress and completion, failures, and recovery. Routine
`storage_wait` polling and detailed `ble_link_session` records stay out of the
INFO journal. A diagnostic sync can use `--log-level DEBUG` when those records
are needed. Current progress, battery/firmware observations, and recent
transfer-quality events are projected into the shared state database for
`device status`; detailed diagnostic events are available through the system
journal when DEBUG logging is enabled.

Bundle formation and recording-date history is kept in the existing SQLite
publication ledger, including after a processed bundle is removed. It is
separate from the bounded quality-event journal. See
[bundle date history](docs/QUALITY_METRICS.md#bundle-date-history) for the
meaning of the dates and how to retrieve them.

For one machine-readable operational snapshot of systemd health, current
transfer progress, last observed battery and firmware, device backlog,
publication, and recent transfer/loss evidence,
run:

```bash
scripts/omi-collector-status
```

Interpret `status=ok` as at least one completed transfer in the window, an
active service with clear operational health, and no latest fatal, cancelled,
or teardown-interrupted transfer. `status=attention` reflects blocked
operational health, an inactive service, or such a terminal transfer;
confirmed-loss totals remain visible in `quality_window` and do not change
status by themselves. `status=unknown` means
the window has no completed transfer to assess and no attention condition. The
`publication` object describes currently visible bundles, while
`quality_window` contains bounded advertisements, transfer throughput,
outcome and termination-class breakdowns, and the confirmed-loss event, record,
and raw-byte totals (`confirmed_loss_events`, `confirmed_lost_records`, and
`confirmed_lost_raw_bytes`). Use `device metrics` for the publication
inventory alone and `journalctl -u omi-collector.service` when the summary
needs more context. `device status` and `device metrics` validate READY
manifests, file types, and exact file sizes without opening audio payloads.
Publication, reuse, and retirement verify payload hashes automatically at
their custody boundaries.

For a notification consumer, Collector publishes the small atomic snapshot
`collector/public/pendant-drain.json` beside the private state database. Mount
only `collector/public` read-only; the consumer does not need SQLite, READY,
or service-control access. Consumers must accept version 3 before version 3 is
deployed. The version-3 document has exactly six fields:

```json
{
  "version": 3,
  "ring": {"observed_at": "2026-10-17T12:00:00+00:00", "unread_packets": 0},
  "last_drain": {"event_id": "example-stable-id", "completed_at": "2026-10-17T12:00:00+00:00"},
  "battery": {"percent": 85, "observed_at": "2026-10-17T11:59:59+00:00"},
  "bluetooth": null,
  "storage": null
}
```

`ring`, `last_drain`, and `battery` may each be `null` when unknown.
`bluetooth` is `null` until a scan-health incident exists, then contains its
stable incident ID, open/resolved status, reason, detection time, and optional
resolution time. It omits diagnostic details. The fixed host adapter is
expected to observe ambient Bluetooth advertisements continuously: zero
advertisements for 15 seconds while scanning is expected indicates a scan
fault. Pendant absence is normal; GATT work is excluded. On silence the
collector restarts its own discovery session once; the episode ends when any
advertisement is observed. If silence persists, the incident stays open and
nothing restarts again. A restart begins a new discovery session and costs one
extra discovery stop; sparse or flapping radio costs at most one restart per
silence threshold. A stop that fails during the restart fails the collector
exactly like any other scanner stop failure. It never restarts Bluetooth
services, and it replaces a deaf session only on BlueZ 5.88 and later, where a
rejected stop resets the adapter; on earlier releases a deaf session can leave
`bluetoothd` stuck until it is restarted. A resolved incident remains visible
as the latest summary until another incident replaces it.
`storage` is `null` until an explicit pendant storage-not-ready acknowledgement.
It contains only the stable incident ID, open/resolved
status, detection time, and optional resolution time. A later valid `INFO`
resolves the same incident; reconnects and other errors do not clear it.
Observation timestamps are when
the device was read, not when the JSON was generated. `last_drain` records a
confirmed empty ring after durable host storage; its ID survives restarts and
republication. It remains the last completed event when later audio arrives,
while `ring` reports the newer backlog. Deduplicate notifications by event ID
and assess freshness using the actual observation time. This is a latest-state
snapshot, not an event log or delivery acknowledgment; intermediate events can
be replaced before a consumer reads them. Files use mode `0640`
inside a setgid `2750` directory owned by the service and operator read group.
An unchanged snapshot is checked without rewriting it. After a restart, the
writer removes its own abandoned staging files before publishing. A recovered
download with a durably recorded firmware gap can still complete the event;
the gap remains visible in audio-quality statistics.

For subsequent updates, select the reviewed revision in the production
checkout and run:

```bash
scripts/deploy-systemd-service.sh
```

The deployment command validates the operator configuration, builds a
versioned environment under `$HOME/.local/share/omi-collector`, writes its
source revision into the release, atomically selects it, and starts the service.
The unit uses systemd `Type=notify`; the collector signals readiness through
the notify socket, and deployment confirms an active, stable process. Before selecting a
new release, recovery may restart a compatible previous release. After a new
release is selected, failed verification stops the service for forward
recovery. Known
obsolete release directories are pruned only after a successful deployment.

### Release Tag Deployment

`scripts/dev-deploy-release.sh` verifies the selected tag against `origin`,
rejects local changes and conflicting local tags, and deploys the fetched
commit if it is reachable from the fetched `origin/main`. Run it as the operator:

```bash
scripts/dev-deploy-release.sh v0.3.0
```

## Storage

`/srv/pipelines/omi/config.toml` is the single operator-facing configuration.
Its parent is the storage root. The collector uses `collector` for private
state and `ready` for immutable published bundles. The checked-in systemd
unit grants write access to this one fixed root.

All mutable structured Collector state lives in
`collector/collector-state.sqlite3`, including private capture audio and its
recovery evidence. Public `ready` bundles retain authenticated audio files
and immutable manifests. One stable `collector/collector.lock`
guards the complete service invocation and each command that can mutate
Collector state. Read-only `device status` and `device metrics` use read-only
database access and can run while the service is active. Keep the guard file in
place; migration replaces the database file but never the guard inode.

The operator account owns the `collector` and `ready` roots under the existing
pipeline storage root. New files remain private to that account unless a
downstream reader is explicitly granted access.

The systemd deployer persists the sealed release, checks Collector state before
stopping the service, and checks again under the stable lock before selecting
the release. It recovers a verified SQLite hot rollback journal after stop,
then runs `omi-collector init-state --config PATH` to initialize or validate
state. The command creates v4 only when the database and Collector data roots
are empty, upgrades eligible drained v2/v3 state, and validates existing v4
without rewriting it. Unsupported publication contracts, unresolved custody,
and unknown private artifacts fail closed; runtime never creates or upgrades
state. See [Best practices](docs/BEST_PRACTICES.md#state-ownership-and-state-initialization)
for the state and deployment rules.

New databases use the durable `v2_open` publication contract at order zero. The
collector publishes v2 immutable ready artifacts and has no legacy publisher
or cutover commands.

For a downstream account, grant access to the `ready` root through a shared
Unix group or a default ACL, and ensure every parent directory is traversable.
Verify access as that account after the first bundle is published.

## Safety model

The collector treats missing audio as worse than duplicate audio:

- `INFO` is authoritative for the unread cursor; automatic collection requires
  a current exact-address scanner candidate after stable repeated visibility.
- Reads are bounded and serialized per pendant. Destructive `CLEAR` is not
  exposed.
- Bytes and checkpoints become durable before a record can be sealed.
- Interrupted attempts recover from one authenticated partial and compare any
  replayed overlap byte-for-byte.
- Complete valid Opus packets recovered from an interrupted read or truncated
  record can reach READY without claiming unproven ring positions or issuing
  ADVANCE for them. Remaining evidence is retained until a proven outcome;
  after publication covers all retained source data and custody clears, diagnostic data expires after 72 hours by default, even if its bytes later change. Publication proof and receipts are preserved.
- Malformed or ambiguous evidence is quarantined instead of being silently
  accepted or discarded.
- Publication uses an atomic rename, so downstream consumers see either a
  complete bundle or nothing.

### Stock pendant gotchas

These are observed limitations of the stock CV1 firmware that materially
affect capture. They are not properties of the external audio format.

#### Recommended operating routine

Keep the pendant powered on whenever possible, including while charging.
Powering it off and back on can leave its clock substantially wrong, which in
turn complicates the recorded timeline. If a shutdown is unavoidable, switch
the pendant on near the collector and leave it there while the collector
automatically corrects the clock and downloads all buffered audio.

Treat each visit to the collector as one complete synchronization session.
Place the pendant close to the Bluetooth adapter, wait until the download has
fully drained, and only then carry it away. Avoid several short approaches and
departures: every interrupted transfer creates another opportunity for the
stock firmware to discard a few records before the collector has stored them.
No manual clock or download command is required; the collector performs both
steps automatically. Its device status should report no unread packets and a
cleanly completed transfer before the pendant is removed.

#### A transmitted packet may already be gone

The stock pendant firmware advances its persisted read checkpoint while data
is being transmitted. Bluetooth transmission completion does not prove that
the collector received a complete record and stored it durably. If the pendant
leaves radio range between those events, reconnecting can start after a small
amount of audio that the collector never received. This is a timing-dependent
race, not a loss on every disconnect; a weak or intermittent link makes it more
likely. The collector detects and measures the resulting cursor gap, but cannot
recover bytes that the stock firmware has already discarded. The confirmed
upstream report is
[BasedHardware/omi#13100](https://github.com/BasedHardware/omi/issues/13100).

The practical mitigation is to avoid repeatedly carrying the pendant through
the edge of Bluetooth range: place it near the server and leave it there until
the current download has drained. There is no ready-made firmware alternative
that eliminates this failure mode. Doing so means forking the stock firmware,
implementing less aggressive checkpointing or a replay window, building it,
and flashing the pendant yourself.

#### The pendant clock can be substantially wrong

Each stored record contains a pendant-generated clock label. The CV1 clock
has been observed ahead of trusted host time by many minutes. Current evidence
does not distinguish among RTC restoration, sleep-time accounting, reset
behavior, or another firmware defect.

The collector records clock observations and verifies clock corrections. It
uses confirmed clock membership or a trusted RTC read to map record labels to
calendar time when possible. In the ready manifest, timeline spans with
`quality: known` or `quality: approximate` carry `unix_seconds` and an
uncertainty; `quality: unknown` carries the original `source_seconds` label,
which must not be interpreted as Unix time. Clock observations survive restart.

A clock correction can make later labels appear earlier. When the collector
cannot establish whether adjacent records belong to comparable clock segments,
it marks the boundary `time_incomparable`, even if their labels look ordered.
A bundle boundary alone does not establish comparability. Record sequence is
the authoritative audio order; calendar labels do not reorder the stream. A
`source_loss` boundary marks confirmed unrecoverable loss. These facts do not
establish exact acoustic capture time or silence duration. See the
[public audio contract](docs/PUBLIC_AUDIO_CONTRACT.md) for the timeline and
boundary rules. Recheck clock and loss behavior after a firmware upgrade; a
new version number alone does not establish that either limitation is fixed.

The optional `--force-1m` weak-RF workaround changes controller-wide PHY state.
It is disabled by default and restores the prior selection after completion,
failure, cancellation, or recovery. See the
[device protocol](docs/DEVICE_PROTOCOL.md) before enabling it.

## Verification

The release gate is:

```bash
just gate-full
```

It runs static and architecture checks, the complete behavioral test suite,
the CRAP complexity gate, the historical suppression-count ceilings, a strict
audit of locked registry dependencies, packaging validation, and a Docker runtime
smoke that includes the image build. The pinned Git fork is source-checked by
repository and commit but is outside PyPI advisory coverage. Coverage is used
only as CRAP input; there is no standalone coverage threshold. Use `just check-unit`
for targeted fast iteration, not as an extra full-verification run.

The production clone scan runs in blocking `just gate-static`. Every accepted finding
has an individual disposition tied to its detector and content-derived pair
identity; new or changed findings need review. See
[Code Clone Review](docs/CODE_CLONES.md). Optional design/maintainability reports
are available via `just report-fitness` (requires `jq`).

## Releases

Release-please opens a release PR from merged Conventional Commits. Use `feat:`
for a minor release, `fix:` for a patch, and `!` for a breaking release. Run
`just check-release-metadata` before opening a releasable PR; multi-commit squash PRs
need a `BEGIN_COMMIT_OVERRIDE` / `END_COMMIT_OVERRIDE` block in their body.
The repository uses the PR title as the squash commit subject and drops commit
bodies. The release check requires an override block when a discarded commit
body contains breaking-change or `Release-As` metadata and checks that the
override preserves it.
Release-please owns `CHANGELOG.md`, `pyproject.toml`, and `uv.lock` version
updates; review and merge its release PR to create the tag and GitHub release.
Published changes are summarized in the [changelog](CHANGELOG.md).

## Documentation

- [Public audio contract](docs/PUBLIC_AUDIO_CONTRACT.md) — current Ogg Opus
  handoff, timeline, ACK, and private replay-custody contract.
- [Device protocol](docs/DEVICE_PROTOCOL.md) — GATT services, ring framing,
  commands, notifications, and firmware behavior.
- [Security](docs/SECURITY.md) — BLE privacy observations and data-handling
  expectations.
- [Best practices](docs/BEST_PRACTICES.md) — concise operational and QA
  guidance.
- [Code clone review](docs/CODE_CLONES.md) — production scan scope and the
  reviewed exception process.
- [Merge, release, and device follow-up](edge.md) — automated gates, merged
  deployment, and pendant acceptance.
- [Transfer-quality evidence](docs/QUALITY_METRICS.md) — the durable metric
  journal and how operators interpret its records.
- [Acceptance specification (Gherkin)](features/opportunistic_collection.feature)
  — presence, transfer, interruption, recovery, and publication behavior.
  The specification is reviewed alongside the executable pytest suite; the
  feature file itself is not an executable test.

The protocol reference is pinned to revision
[`6f7c57a`](https://github.com/BasedHardware/omi/tree/6f7c57ac1545c1931c806a01605646405d398198)
of the official Omi repository. Source comments link back to the corresponding
official firmware and app behavior where it matters.

## Project status

The current release is intentionally narrow: one pendant per service, stock
firmware, Linux/BlueZ, and raw local publication. Reports from other adapters,
distributions, and pendant revisions are welcome.

## License

[PolyForm Noncommercial License 1.0.0](LICENSE). Noncommercial use is
permitted; this is source-available software, not OSI open source. Commercial
use requires a separate license or prior written permission from Max Brashenko.
Omi and Based Hardware are names of their respective owners.
