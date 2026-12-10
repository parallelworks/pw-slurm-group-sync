# pw-groups: ACTIVATE → Slurm Group Sync

Syncs groups and their members from the ACTIVATE computing control plane to Slurm accounts and user associations. Designed to run on cron for continuous synchronization.

## What it does

1. Reads groups and member lists from the ACTIVATE API, or from the local nsscache group cache on hosts that already run nsscache against ACTIVATE
2. Reads the current Slurm accounting state via `sacctmgr`
3. Computes the diff (accounts/associations to add, remove, or update)
4. Applies changes in the correct dependency order

Each ACTIVATE group becomes a Slurm account. Group members become user associations under that account. Users in multiple groups get associations in all of them. A user's `DefaultAccount` is set to their earliest-created group only when they don't have one yet. An existing default, including one set by hand or outside this tool, is left alone. The sync replaces it only when the user is being removed from that account and is still in at least one other synced group. In that case, it switches to the earliest-created of those groups.

Because an existing default is never revisited, the first synced group a user lands in becomes their default whenever they had none before. When rolling out with `SYNC_GROUPS`, include each user's intended primary group in the first stage, or set their `DefaultAccount` by hand afterwards.

## Group sources

- `GROUPS_SOURCE=api` (default): fetches groups from the ACTIVATE API using the `parallelworks-client` SDK. Only `ACTIVATE_API_KEY` is required; the API URL is embedded in the key and the organization comes from the whoami endpoint.
- `GROUPS_SOURCE=nsscache`: reads the group cache file nsscache already maintains on the host (default `/etc/group.cache`). No API access or key needed, and Slurm accounts derive from the same data POSIX identity uses. Requires `SLURM_ACCOUNT_ORG`. Not supported with `SYNC_ALLOCATIONS` (allocation values only exist in the API); DefaultAccount ordering uses gid order, which matches creation order.

In both modes, `SLURM_CLUSTER` defaults to the sole cluster registered in slurmdbd (api mode falls back to the org name first, matching earlier releases).

## Prerequisites

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) package manager
- `sacctmgr` available on `$PATH` (run on the Slurm head node or a host with sacctmgr access)
- An ACTIVATE API key with org read permissions (`api` mode), or an nsscache group cache on the host (`nsscache` mode)

## Setup

1. Clone or copy this directory to the Slurm head node (e.g., `/opt/pw-groups/`)

2. Copy the example environment file and fill in your values:
   ```bash
   cp env.example .env
   # api mode: set ACTIVATE_API_KEY (everything else is derived from it)
   # nsscache mode: set GROUPS_SOURCE=nsscache and SLURM_ACCOUNT_ORG
   ```

3. Install dependencies:
   ```bash
   uv sync
   ```

The script automatically loads `.env` from its own directory — no need to `source` it.

## Testing workflow

Use the gradual rollout approach to validate behavior before syncing all groups.

### Step 1: Dry-run a single group

Set `SYNC_GROUPS` and `DRY_RUN` in your `.env`:
```
SYNC_GROUPS=TeamAlpha
DRY_RUN=true
```

Then run:
```bash
uv run sync_groups.py
```

Review the logged sync plan. No changes are made in dry-run mode.

### Step 2: Apply to that single group

Remove `DRY_RUN` (or set to `false`) in `.env`, keep `SYNC_GROUPS=TeamAlpha`:
```bash
uv run sync_groups.py
```

Verify the result:
```bash
sacctmgr show account withassoc where cluster=mycluster
```

### Step 3: Expand to a few groups

Update `.env`:
```
SYNC_GROUPS=TeamAlpha,TeamBeta,TeamGamma
```

```bash
uv run sync_groups.py
```

### Step 4: Test idempotency

Run the same command again immediately. It should log:
```
Nothing to do, Slurm is already in sync
```

### Step 5: Dry-run all groups

Update `.env`:
```
DRY_RUN=true
# SYNC_GROUPS=          (comment out or remove to sync all)
```

```bash
uv run sync_groups.py
```

### Step 6: Full sync

Update `.env`:
```
# DRY_RUN=true          (comment out or set to false)
# SYNC_GROUPS=          (comment out or remove to sync all)
```

```bash
uv run sync_groups.py
```

## Cron setup

Once validated, set up a cron job for continuous sync. Example crontab entry (syncs every 15 minutes):

```cron
*/15 * * * * cd /opt/pw-groups && /usr/local/bin/uv run sync_groups.py >> /var/log/pw-groups-sync.log 2>&1
```

Adjust the path to `uv` based on your installation. Find it with `which uv`.

To rotate logs, add a logrotate config at `/etc/logrotate.d/pw-groups`:
```
/var/log/pw-groups-sync.log {
    weekly
    rotate 4
    compress
    missingok
    notifempty
}
```

## Running as a container

An alternative to the host cron setup above, for deployments where a
container is easier to schedule (a Kubernetes CronJob next to a SUNK
cluster, Docker on a head node, and so on). The host cron setup remains
fully supported. CI publishes `ghcr.io/parallelworks/pw-slurm-group-sync`
on every GitHub release, tagged with the release version.

Configuration works the same as on a host: environment variables, or a
`.env` mounted at `/opt/pw-slurm-group-sync/.env`.

The image needs three things from the target cluster:

- **slurm.conf** mounted at `/etc/slurm`.
- **Munge**, one of two ways: mount an existing munge socket directory at
  `/run/munge` (for example `-v /run/munge:/run/munge` on a host already
  running munged), or mount the cluster's munge key at
  `/mnt/munge/munge.key` (override with `MUNGE_KEY_SOURCE`) and the
  entrypoint starts a private `munged`.
- **A version-compatible slurmdbd.** The bundled `sacctmgr` is Slurm
  25.05.x; slurmdbd accepts clients up to two major releases older, so pick
  a base image tag near your cluster's version if it differs.

The entrypoint verifies munge, runs one sync, and exits — schedule it with
something that prevents overlap (for Kubernetes, `concurrencyPolicy:
Forbid`). Run it as root or as a Slurm admin uid: slurmdbd treats uid 0 as
an implicit admin.

Local smoke test (fails on missing env after the munge chain comes up,
proving the plumbing works):

```bash
docker build -t pw-slurm-group-sync:dev .
head -c 1024 /dev/urandom > /tmp/munge.key
docker run --rm -v /tmp/munge.key:/mnt/munge/munge.key:ro pw-slurm-group-sync:dev
```

## Configuration reference

All configuration is via `.env` file or environment variables. See [env.example](env.example) for a documented template.

| Variable | Required | Default | Description |
|---|---|---|---|
| `GROUPS_SOURCE` | No | `api` | `api` or `nsscache` |
| `ACTIVATE_API_KEY` | api mode | — | ACTIVATE API key |
| `NSSCACHE_GROUP_FILE` | No | `/etc/group.cache` | Group cache path (nsscache mode) |
| `ACTIVATE_ORG_NAME` | No | derived from API key | Organization slug |
| `ACTIVATE_API_URL` | No | derived from API key | API base URL |
| `SLURM_CLUSTER` | No | org name, else sole slurmdbd cluster | Slurm ClusterName |
| `SLURM_ACCOUNT_ORG` | nsscache mode | `ACTIVATE_ORG_NAME` | Organization field on Slurm accounts |
| `SYNC_GROUPS` | No | (all) | Comma-separated group names to sync |
| `SYNC_ALLOCATIONS` | No | `false` | Sync ACTIVATE allocations to Slurm `GrpTRES` |
| `SLURM_ALLOCATION_TRES` | No | `gres/gpu` | TRES type for allocation limits |
| `DRY_RUN` | No | `false` | Log changes without executing |
| `LOG_LEVEL` | No | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `HEARTBEAT_URL` | No | — | URL pinged on successful sync (e.g., UptimeRobot heartbeat) |

## How sync works

The script only manages Slurm accounts whose `Organization` field matches `SLURM_ACCOUNT_ORG`. It will never modify or delete accounts created outside this tool (e.g., `root`, manually created accounts).

**Execution order** (respects Slurm dependency constraints):
1. Create new accounts (must exist before users can be added)
2. Add user associations (must exist before setting as DefaultAccount)
3. Set DefaultAccount for users who have none, or whose current default is about to be removed
4. Remove stale user associations
5. Remove empty managed accounts

## Troubleshooting

**`Missing required environment variables`** — Ensure `ACTIVATE_API_KEY` is set in `.env` (api mode), or `SLURM_ACCOUNT_ORG` (nsscache mode).

**`API request failed: GET ... -> 401`** — API key is invalid or expired. Generate a new one in ACTIVATE under Account > Authentication > API Keys.

**`sacctmgr failed`** — The script must run as a user with Slurm admin privileges (typically root or the slurm user). Check that `sacctmgr` is on `$PATH`.

**`Cannot connect to ACTIVATE API`** — Check network connectivity and `ACTIVATE_API_URL`. The Slurm head node needs outbound HTTPS access to the ACTIVATE API.

**Cron not running** — Check `crontab -l`, verify paths are absolute, and check `/var/log/pw-groups-sync.log` for output.
