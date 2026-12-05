# Marketlake

Marketlake is a capture-first market data lake. It records full option chains and
equity quotes at one-minute cadence from the Schwab Trader API. Every snapshot not
taken is gone forever. So capture reliability is the first-order concern.

An unbuilt deliverable's issue is the source of truth for its scope. The design doc at
[docs/design.md](docs/design.md) carries the reasoning, the premise, and the
considered-and-rejected register, and it is the source of truth for everything already built.
The build plan at [docs/build-plan.md](docs/build-plan.md) records the slice build, deliverables
D0 through D21, and points at the MVP milestone that holds current work.

## Status

The slice build closed on 2026-10-05. Current work is the
[open MVP milestone](https://github.com/l3a0/marketlake/milestones?state=open), which the build plan names.
The AWS resources the hosted VM needs are code under `infra/`, written for
[OpenTofu](https://opentofu.org/) and applied from CI behind an approval in GitHub,
except the bootstrap that CI itself stands on, which the owner applies from the laptop
([#664](https://github.com/l3a0/marketlake/issues/664)). Today that covers the backup
bucket and its policy, which lets ithildin-runtime read the lake and which the owner applies
from the laptop, as CI only plans it ([#1051](https://github.com/l3a0/marketlake/issues/1051)),
the instance role, the laptop's one IAM user, `marketlake-command`, with the two
roles it assumes ([#737](https://github.com/l3a0/marketlake/issues/737)), the VM
itself ([#686](https://github.com/l3a0/marketlake/issues/686)), the SSM document that
deploys `main` to the VM ([#676](https://github.com/l3a0/marketlake/issues/676)), and the
two schedules that start the VM at 07:30 on weekdays and 19:30 on Sundays
([#867](https://github.com/l3a0/marketlake/issues/867)), which matter once
[#868](https://github.com/l3a0/marketlake/issues/868)'s stop is switched on. The role
`marketlake-backup` reads the bucket, and the role `marketlake-token-writer` writes the
Schwab token to the VM's config parameters. cloud-init takes a new VM from nothing to a
running daemon with no login, through `deploy/vm-bootstrap.sh`. The VM ran as a shadow
beside the laptop until the cutover in
[#638](https://github.com/l3a0/marketlake/issues/638) made it the primary capture host.
Its lake volume holds a window of recent sessions, and the close+15 compaction trims older
chains partitions once each is verified in the bucket ([#787](https://github.com/l3a0/marketlake/issues/787)).
It trims older quotes partitions the same way, each under a landed daily bar
([#794](https://github.com/l3a0/marketlake/issues/794)). It keeps every bars session, since
`config/vm.yaml` gives bars a window of their own that keeps them all
([#953](https://github.com/l3a0/marketlake/issues/953)). A host with a numeric bars window
trims older bars partitions once their day's chains are gone
([#795](https://github.com/l3a0/marketlake/issues/795)). To read a trimmed range, the reading restore brings it from the bucket into a directory
outside the live lake ([#837](https://github.com/l3a0/marketlake/issues/837)).
A merge to `main` reaches the VM through `.github/workflows/deploy.yml`, which asks the VM
to deploy the commit once the run is approved
([#676](https://github.com/l3a0/marketlake/issues/676)). The VM can power itself off once
each day's work is done, through `deploy/vm-stop.sh` every 10 minutes, and does so only
once the owner creates its switch file
([#868](https://github.com/l3a0/marketlake/issues/868)). The schedule that starts it again
each morning is [#867](https://github.com/l3a0/marketlake/issues/867).

A consumer that decides before the close can read the day's quotes before the seal, through
`lake.unsealed` and from the segments the live upload sent
([#1004](https://github.com/l3a0/marketlake/issues/1004)).

[MVP 3](https://github.com/l3a0/marketlake/milestone/6), see what the lake costs, added a
nightly cost read. On a host whose `config.yaml` names `cost_export`, the 18:30 sweep reads the AWS
cost and usage export each night and files a summary under `reports/aws_cost/`, and the
dashboard's Cost panel shows it ([#913](https://github.com/l3a0/marketlake/issues/913)).
The export and its billing bucket are [#912](https://github.com/l3a0/marketlake/issues/912).
A host without the key runs no cost read. Until a cost report is filed, the panel names
the reason from the `config.yaml` the dashboard read when it started. With the key, the
panel says no sweep has filed a report yet. Without it, the panel says the host runs no
cost read. A dashboard serving `--lake-root` reads no `config.yaml`, so its panel names no
reason ([#911](https://github.com/l3a0/marketlake/issues/911)).

The control plane renders for both hosts: launchd jobs for the Mac, installed by hand, and
systemd units for a Linux VM, installed by `deploy/linux-install.sh`.

The first deliverable, D0, is the test harness. It builds the seams the whole suite
leans on. A seam is an injection point where a real dependency is swapped for a fake
one in a test. There are four seams and one builder.

1. An injected clock, so a test decides what time it is.
2. An injected calendar, so a test decides which sessions and half-days exist.
3. The vendor behind an interface, fed by recorded cassettes. A cassette is a saved
   vendor response replayed offline, so a test never touches the network.
4. The lake root as a temporary directory, so a test writes to a throwaway lake.
5. A fixture-lake builder, which assembles a known lake on disk for a test to read.

Three enforcement tests then stay in continuous integration for the life of the
project.

1. One fails the build on any direct clock call outside the clock module.
2. One fails the build on any hardcoded session time outside the calendar module.
3. One fails the build on any reference to the ntfy transport or the healthchecks
   pinger outside the outbox module.

## Layout

Production code lives under `src/lake`. Tests and their fakes live under `tests`.

- `src/lake/clock.py` is the clock module. It is the one place in production code
  that reads wall-clock time.
- `src/lake/calendar.py` is the calendar module. It is the one place in production
  code that names session times.
- `src/lake/vendor.py` and `src/lake/cassette.py` define the vendor interface and the
  cassette format.
- `src/lake/outbox.py` is the one place the ntfy transport and the healthchecks pinger
  are built. Under the config's `role: shadow` it builds recorders instead, which write
  each ping and page to `journal/outbox/` rather than sending it.
- `src/lake/aws_session.py` is the one place an AWS client is built, never from an
  `AWS_*` variable or `~/.aws/`. It builds the bucket's client and the token parameter's
  from `config.yaml` alone. Three clients can sign with the VM's instance profile: the
  bucket's, the token pull's, and the config render's, which takes its settings from the
  tracked `config/vm.yaml` because it writes `config.yaml`. The sweep's cost read builds
  its client the bucket's way, through `bucket.connect`, and so does the daemon's live
  upload.
- `src/lake/token_store.py` carries the Schwab token to a hosted VM through an SSM
  parameter: the re-auth's put and the VM's pull.
- `src/lake/trim.py` is the only code that deletes a sealed partition on its own, and
  the hand-run `compact.recompact_ticker_day` is the only code that replaces one. On a
  primary host with a bucket target whose config sets `lake_window_sessions`, compaction
  drops chains partitions older than the chains window once each is verified in the
  bucket, and records each in `trimmed.jsonl`. It drops a quotes partition older than the
  quotes window the same way, once that ticker-day's daily bar has landed, and a bars
  partition of either frequency older than the bars window once that ticker-day's chains
  partition is gone. Each window is `lake_window_sessions` unless the surface's own key
  overrides it, and `src/lake/window.py` judges all four keys.
- `src/lake/vm_config.py` writes the hosted VM's `config.yaml` from `config/vm.yaml`,
  four SSM parameters and the instance's `marketlake:backup-target` tag, refusing and
  keeping the old file when any input is wrong. An optional `marketlake:cost-export` tag
  fills `cost_export` when its value reads cleanly, and any other outcome leaves the key
  out without failing the render.
- `src/lake/aws_cost.py` is the 18:30 sweep's read of the AWS cost and usage export. It
  lists the export behind its manifest, aggregates the Parquet with pyarrow in a temp
  directory outside the lake, and writes one summary per run under
  `reports/aws_cost/date=D/`, which the dashboard's Cost panel reads. The raw export never
  enters the lake.
- `src/lake/live_upload.py` is the daemon's live upload. On a primary with a bucket
  target, a thread of the daemon sends each quotes segment to the bucket's sibling
  `<prefix>-live/` prefix as soon as its manifest entry lands, create-only and with the
  entry on the object, and never sends `manifest.jsonl`
  ([#943](https://github.com/l3a0/marketlake/issues/943)).
  `python -m lake.live_upload lag --date YYYY-MM-DD` reads how long each segment took to
  arrive, from the bucket alone.
- `src/lake/unsealed.py` is the published reader of a day's quotes before its seal, from the
  segments the live upload put in the bucket
  ([#1004](https://github.com/l3a0/marketlake/issues/1004)).
  [Read an unsealed day](#read-an-unsealed-day) is its contract. `src/lake/segment_join.py` is
  how a ticker-day's segments join by name into one table, which that reader, the seal and the
  day-one measurements all call.
- `src/lake/deploy_window.py` says whether a deploy of the hosted VM may start now, from
  the hours the scheduled jobs run in.
- `src/lake/bar_import.py` imports daily bars marketlake did not capture into `bars/`,
  for sessions before a ticker's capture began.
  `python -m lake.bar_import vintage <csv>...` lands the quantitative-trading vintages and
  the Yahoo Finance files the module lists by SHA-256, the second only inside the window the
  list gives. It runs on the primary only, refuses a damaged manifest and any key the
  manifest names under another source, skips the keys it already imported, and marks each
  bar imported with its source and price basis. `--dry-run` checks every rule and writes
  nothing.
  `python -m lake.bar_import schwab <ticker>...` lands Schwab's daily bars for the
  40 sessions before each ticker's first capture span session, marked imported and
  split-adjusted as of the fetch. `python -m lake.bar_import undo <csv>...` and
  `python -m lake.bar_import schwab-undo <ticker>...` remove an import while its entries are
  still the manifest's last lines and the bucket holds none of it, so only until the next
  upload sends it. Both refuse on an import's file that no manifest line names, which a
  killed import leaves, until a rerun of the import records it.
- `src/lake/partial_replay.py` replays partial chain minutes from the request timing files,
  to judge a paging rule or a capture concurrency value offline
  ([#1065](https://github.com/l3a0/marketlake/issues/1065)).
  `python -m lake.partial_replay <dir> --rule 6/30` prints each session's partial minutes
  per chain, the most of them in any 30 consecutive minutes, and which sessions the rule
  pages, by feeding the partial-loss detector itself. It reads local copies of the files and
  writes nothing.
- `tests/support` holds the fakes, the fixture-lake builder, the enforcement scanners,
  the proxy pool that measures a read's peak Arrow memory, and `status_dom.js`, the DOM
  stub the Cost panel's page test runs the dashboard's script against.
- `infra/bootstrap` is the OpenTofu configuration CI needs before it can run: the bucket
  that holds the infrastructure's state, GitHub's OIDC provider, the plan, apply and
  deploy roles, the scheduler role the start schedules pass, and the role
  ithildin-runtime's broker key drill reads from. The plan and apply roles
  carry the grants that create and read the cost and usage export and deny reads of its
  objects. The owner applies it from the laptop.
- `infra/live` is the configuration CI applies: the backup bucket, the instance role,
  the laptop's IAM user `marketlake-command` with the two roles it assumes, one for the
  bucket and one that writes the Schwab token, and the hosted VM. `infra/live/vm.tf`
  holds the VM, its security group, key pair and lake volume, and
  `infra/live/user-data.sh.tftpl` is the first-boot script it hands to cloud-init.
  `infra/live/deploy.tf` holds the SSM document that deploys `main` to the VM, and
  `infra/live/deploy-step.sh` is the one shell step it runs there.
  `infra/live/schedule.tf` holds the two schedules that start the VM at 07:30 on weekdays
  and 19:30 on Sundays. `infra/live/billing.tf` holds the AWS cost and usage export and
  the billing bucket it delivers to, which the instance role may read under `cur/`.
- `infra/ci` holds the two scripts `.github/workflows/infra.yml` runs. Each configuration
  keeps its own OpenTofu tests under `tests/`.
- `infra/README.md` is the owner's runbook for applying both configurations.
- `deploy/linux-install.sh` is the one install on a Linux host. It renders the systemd
  units from the checkout and installs them. `deploy/vm-bootstrap.sh` calls it at the
  VM's first boot, and every deploy calls it.
- `deploy/vm-bootstrap.sh` takes the VM from a fresh boot to a running daemon: it mounts
  the lake volume, turns on a swap file, installs `uv`, syncs the environment, renders
  `config.yaml`, pulls the token, applies the roster, and only then installs and starts
  the units. It is safe to run again over SSH.
- `deploy/vm-deploy.sh` deploys one commit on `main` to the VM: outside the jobs' hours
  and forward only, it runs the bootstrap, restarts the daemon when that is owed, and
  rolls back a restart that does not hold.
- `deploy/busy-check.sh` holds the check, sourced by the deploy and the stop, that says
  whether a scheduled job or a compaction is running on the VM.
- `deploy/vm-stop.sh` powers the VM off once the day's work is done. Its systemd timer runs
  it every 10 minutes, and it stops the VM only when its switch file exists, the VM has
  been up an hour, no one is at a terminal, nothing is busy, the scheduled jobs' hours
  allow it and no deploy runs.
- `deploy/send-deploy.sh` runs on a GitHub runner for `.github/workflows/deploy.yml`. It
  sends the VM the deploy document for one commit, waits for the result, and prints only a
  summary, because the repository's logs are public. It says so when the VM is stopped.
- `deploy/vm-empty-shadow-lake.sh` empties a shadow VM's lake so a restore can fill it.
  It refuses unless the lake volume is mounted, `role` is `shadow`, every
  `com.marketlake.*` unit is stopped and nothing is mounted below the lake root.
- `config/tickers.yaml` is the capture roster. A change to it is a reviewed pull request,
  and `python -m lake.roster apply` copies it onto a host.
- `config/vm.yaml` holds the VM's settings that are not secret, such as its `role` and
  `lake_root`, so a reviewed pull request is the one way they change.
- `.tool-versions` pins the `uv` version that CI and the VM's bootstrap install.
- `.github/workflows/board.yml` starts the build board's rebuild. It calls the
  reusable workflow `build-board.yml` in
  [l3a0/repo-template](https://github.com/l3a0/repo-template) at a pinned commit.
  That workflow builds the page's `board.json` from GitHub with the template's
  `scripts/build_board.py`, and publishes it beside the template's page on GitHub Pages
  at <https://l3a0.github.io/marketlake/>. The inputs under `with:` turn on what this
  repository's own page drew before [#942](https://github.com/l3a0/marketlake/issues/942)
  moved it there, such as the milestone selector, the note and the `## Review complete`
  rule. So the board changes only when the pin or an input changes here. Its `on:` block
  lists what starts a run, and a submitted review starts none.
- `.github/board/favicon.ico` is the board's tab icon, which the caller's `icon` input
  names. It is the dashboard's mark in blue with a tick, and
  `python -m lake.favicon --board --out .github/board/favicon.ico`
  renders it. Rerun that command after changing the icon.
  The skills that use the board come from the owner's `l3a0` Claude Code plugin,
  [l3a0/claude-plugins](https://github.com/l3a0/claude-plugins), rather than from this
  repository. `/l3a0:update-build-board` states what a session sets on GitHub for the
  board, and when: the `working:` labels, the `Board verdict:` comment line, and the
  `Board order:` and `Board after:` body lines that the shared generator reads.
  `/l3a0:sync-prune-next` runs the status round that prunes finished worktrees, checks
  the board and says what to take next.

Tests sit in one folder per tier, matching the build plan's placement rule.

- `tests/unit` is decided from values alone with every seam faked. It holds the three
  enforcement guards.
- `tests/component` crosses exactly one real boundary: the real filesystem, or the
  real dependency behind a seam.
- `tests/integration` wires two or more subsystems through real boundaries. It is also
  where a test that needs a second real process lives.

## Back up to a bucket

The backup target is an external SSD by default, copied with `rsync`. It can instead be an
S3 bucket, which is what a hosted VM needs, since no SSD is attached to one. The design's
Backup section carries the reasoning, and
[#639](https://github.com/l3a0/marketlake/issues/639) and
[#640](https://github.com/l3a0/marketlake/issues/640) carry the plans for the upload and the
restore. Switching back is one setting: put the path back in `backup_target`. A path target
keeps its `rsync` copy, its scrub and its weekly restore test exactly as before.

The bucket and the IAM principals the laptop signs as are code in `infra/live/`, and
[infra/README.md](infra/README.md) says how to apply them.
`infra/live/bucket.tf` holds the versioning, the encryption, the public-access block and
the five lifecycle rules. Four of them expire noncurrent versions after 30 days under one of
`lake/manifest.jsonl`, `lake/quarantine.jsonl`, `lake/actions/` and `lake/journal/`, the
files rewritten every night. The fifth expires the live prefix's segments by age, as described below.
`lake/trimmed.jsonl`, the ledger of partitions removed on
purpose, takes no rule, so the bucket keeps every version of it, the same as `lake/reference/`.
Partitions keep every version, because with no Object Lock an overwritten
partition's old version is its only good copy. `infra/live/command.tf` holds the `marketlake-backup` role's policy,
which grants exactly `s3:GetObject`, `s3:GetObjectVersion`, `s3:ListBucket`,
`s3:ListBucketVersions` and `s3:GetBucketVersioning`, and nothing that writes, deletes a
version or changes the bucket. The two version actions let a restore read the older version
a stopped upload leaves under a newer one ([#838](https://github.com/l3a0/marketlake/issues/838)).
The role also held `s3:PutObject` while the laptop was the primary, and step 8 of
[#638](https://github.com/l3a0/marketlake/issues/638)'s cutover dropped it once the VM
uploaded as the primary. Making the laptop primary again first puts that action back
through a reviewed pull request and an approved `infra` apply.

The laptop holds one AWS key, the IAM user `marketlake-command`'s, which can do nothing but
assume two roles: `marketlake-backup` to read the bucket, and `marketlake-token-writer` for the
token put below ([#737](https://github.com/l3a0/marketlake/issues/737)). The bucket client signs as `marketlake-backup`, with credentials
that last an hour and refresh on their own. Two steps stay by hand, and nothing here names
a real account, bucket, or key. A hosted VM takes its credentials from an instance profile
instead, and the procedure after the steps says what changes for it.

1. Create an access key for the user `marketlake-command` in the AWS console. The key stays
   out of code, so no secret reaches the infrastructure's state. A key made minutes ago may
   not be active yet.
2. Put the key and the role's ARN in `config.yaml`, run the first upload, restore the lake
   once from the bucket with the `restore` command below, and only then change
   `backup_target`. The laptop's config sets no `lake_window_sessions`, so that restore
   brings back the whole lake.

The lifecycle rules expect the lake under the `lake/` prefix, so `backup_target` ends in
`/lake`, which keeps the live check's probe objects under `live-check/` outside it. The
examples below use the placeholder bucket `example-lake-backup`.

On a primary with a bucket target, the daemon also sends each quotes segment to the sibling
prefix `<prefix>-live/`, which is `lake-live/` for a `/lake` target, as soon as its manifest
entry lands ([#943](https://github.com/l3a0/marketlake/issues/943)). A lifecycle rule
expires each segment seven days after upload and removes its bytes 90 days after that
([#995](https://github.com/l3a0/marketlake/issues/995)). The day's sealed partition holds the
same minutes, or a finding names a segment that left the disk before the seal, usually with
a `segment_lost` gap row ([#998](https://github.com/l3a0/marketlake/issues/998)), and the owner ruled that the runtime's replay reads sealed partitions and that
its monitoring compares against them once a segment is gone. The `lag` command reads how long
each of one day's segments took to arrive, from the bucket alone, and writes nothing. A sealed
day older than a week lists no segments, and an empty answer names both readings, nothing
sent and past the week. On the VM, run it with the daemon's own interpreter, because a plain `uv run` there syncs the
dev group into the daemon's venv:

```bash
~/marketlake/.venv/bin/python -m lake.live_upload lag --date YYYY-MM-DD
```

Read the role's ARN in the owner's own shell, under the admin profile, and write it
straight into the copy of `config.yaml` being edited, so the account id it carries
reaches no transcript or log:

```bash
aws iam get-role --role-name marketlake-backup --query Role.Arn --output text --profile marketlake-admin
```

Step 2's settings in `config.yaml`. They may sit beside a path `backup_target`, which is
how the first upload runs before the switch. Edit the file as a copy and rename it into
place, outside a session, because capture reloads it every minute and a half-written save
stops capture.

```yaml
bucket_credentials: assume_role
command_access_key_id: <access key id>
command_secret_access_key: <secret access key>
bucket_role_arn: <the role's ARN>
bucket_region: <region, like us-east-2>
# Last, after the first upload and one restore have both passed:
backup_target: s3://example-lake-backup/lake
```

`bucket_credentials: keys`, which an absent key means, signs with `bucket_access_key_id`
and `bucket_secret_access_key` instead, the key of the IAM user the laptop used before
[#737](https://github.com/l3a0/marketlake/issues/737). Those two may stay in the file beside `assume_role`, unread, so setting `keys`
again is the rollback.

The client is built from `config.yaml` alone, never from `~/.aws/` or an `AWS_*`
environment variable. On the assume-role path the command key signs only STS's
`AssumeRole`, and the first request is where the role is assumed, so a refused assume
fails that request as one line naming the command key and `bucket_role_arn`. Loading
`config.yaml` never checks these settings, `bucket_credentials` or the bucket's name, so a
mistyped value fails the backup, the first upload or the Sunday scrub that uses it, each
with one line naming the key, and never stops capture.

A hosted VM in the bucket's AWS account signs with short-lived credentials from an
instance profile, an IAM role attached to the instance, so no long-lived key sits on it
([#663](https://github.com/l3a0/marketlake/issues/663)). The bucket is the same, and the
two steps change as follows.

1. Step 1 has no key to create. `infra/live/iam.tf` describes the IAM role and instance
   profile `marketlake-instance`, whose S3 policies carry the six actions the bucket
   client calls, split in two. The read half, `s3:ListBucket`, `s3:ListBucketVersions`,
   `s3:GetBucketVersioning`, `s3:GetObject` and `s3:GetObjectVersion`, is always on, so a
   restore runs on the VM with no stored key. The
   write half, `s3:PutObject` alone, is for a primary VM. The cutover turns it on as the
   VM becomes primary, and a shadow VM holds no write credential to the primary's bucket
   ([#686](https://github.com/l3a0/marketlake/issues/686)). The VM also requires
   metadata tokens.
2. Step 2's key lines become one setting. The VM's `config.yaml` is written at deploy
   time, by [#686](https://github.com/l3a0/marketlake/issues/686)'s bootstrap and
   [#676](https://github.com/l3a0/marketlake/issues/676)'s deploy, from the tracked
   `config/vm.yaml`, the parameters
   [#699](https://github.com/l3a0/marketlake/issues/699) keeps in SSM Parameter Store,
   and the instance tag that names the bucket. The file names the source beside the
   region and holds no key field.

   ```yaml
   bucket_credentials: instance_profile
   bucket_region: <region, like us-east-1>
   ```

3. The VM's `backup_target` names the bucket from its first boot, through that tag. The
   rest of step 2, the first upload and the restore, follows the cutover order on
   [#638](https://github.com/l3a0/marketlake/issues/638).
   Run `first-upload` only on the host whose lake the bucket should hold, because it
   replaces the bucket's `manifest.jsonl`. It refuses when some path's latest entry in the
   bucket's copy is one this lake never recorded, such as the other host's sessions after
   a switch, since replacing the copy would drop them from the bucket's record. After a
   switch, `resync`, command 5 below, brings the lake level instead. Run `live-check` in the
   same order, after the IAM role's write half is turned on, since the check writes probe
   objects. Run it again after the `infra` apply that grants `s3:ListBucketVersions` and
   `s3:GetObjectVersion` ([#838](https://github.com/l3a0/marketlake/issues/838)), since
   before that apply it fails lines 3, 8 and 9.

The client asks the instance metadata service for credentials only when `config.yaml`
says `bucket_credentials: instance_profile`. It then takes them from that service alone,
never from `~/.aws/`, an `AWS_*` variable or a boto config file, and it sends the lookup
through no proxy. An absent
`bucket_credentials` means `keys`. A host where the setting finds no
credentials, such as a VM with no instance profile or a laptop that carries the setting
by mistake, refuses with one line naming both fixes: attach the instance profile, or set
`bucket_credentials: assume_role` in `config.yaml`.

Seven commands go with the bucket. The first two and the range restore refuse with exit 2 on
a shadow host, which is any host whose config sets `role` to something other than `primary`.
The restore, command 3, the resync, command 5, and the reading restore, command 6, run on
either. On the hosted VM, which stops itself once the day's work is done, start it first if
it is stopped and remove the stop's switch before running any of these, then create it
again after, as
[The nightly stop](infra/README.md#the-nightly-stop) in the infrastructure runbook says.
A command run by hand is not a unit the stop can see.

1. `uv run python -m lake.bucket live-check --target s3://example-lake-backup/live-check`
   confirms the four S3 behaviors the design rests on, and is live check 8 in the build
   plan. It writes three probe objects and names the prefix to delete by hand, since the
   bucket's credentials cannot delete. Behavior 3 reads the first version back by its
   `VersionId`. Five more lines prove the read grants the scrub and the restores need.

   1. Line 5, a `ListObjectsV2` under the probe's prefix.
   2. Line 6, `GetBucketVersioning`.
   3. Line 7, a plain `GetObject` of the probe, which has to name the current version's
      `VersionId` as well as return its bytes, because the trim records that id.
   4. Line 8, a `ListObjectVersions` that lists both of the probe's versions, the second as
      latest.
   5. Line 9, a `HeadObject` of the first version that returns the probe's SHA-256.

   Lines 8 and 9, and behavior 3's read, are the calls a restore sends to take an older
   version ([#838](https://github.com/l3a0/marketlake/issues/838)). So one run covers all
   six of the role's S3 actions, even while `backup_target` is still a path. Run it on the
   primary, the VM, whose instance role holds all six. A shadow refuses it, and the laptop's
   role holds no `s3:PutObject`.

2. `uv run python -m lake.bucket first-upload --target s3://example-lake-backup/lake`
   uploads the whole lake, comparing every object, and prints its throughput. Run it on
   an evening after the 18:30 sweep, once the evening upload that follows it has
   finished, since that upload holds the lake-root lock. On the VM,
   `systemctl is-active com.marketlake.eod-sweep.service` prints `inactive` once it
   has. It does not run on Sunday from 19:55 to 23:30, while the Sunday job may be
   scrubbing the bucket, and a run begun just before 19:55 stops when the window opens. Its last step holds the lake-root lock, and that step
   stops 30 minutes before the next session opens, so start it with the evening ahead of
   it. It refuses when the lake's own `manifest.jsonl` is empty or missing while the
   bucket's is not, which is what a wrong `lake_root` looks like. Each stop leaves the
   bucket's `manifest.jsonl` as it was, and running the command again picks up where it
   left off. The same command re-baselines a bucket whose copy of `manifest.jsonl` a
   human repaired, or one stored with no SHA-256, which the nightly upload refuses with a
   line naming it. When the copy stopped being a prefix because some path's latest entry
   in it is one this lake never recorded, from another host's sessions or a lake restored
   from an older copy, the nightly upload's line says not to run `first-upload`, and
   `first-upload` refuses too. The resync, command 5, brings the lake level instead. A
   line damaged in either manifest that still parses reads the same way. When the damage
   is in the lake's own `manifest.jsonl`, the fix is to repair that line, not the resync.
   `networkQuality -s`, built into macOS, measures upload capacity beforehand.
3. `uv run python -m lake.bucket restore <dest> --target s3://example-lake-backup/lake`
   downloads every object into `<dest>`, less what the next sentences leave out. `<dest>`
   must be empty or not exist yet, and the restore verifies each file before it fills
   `<dest>`. A file the manifest records must match its latest entry. When its current
   version does not, which a nightly upload stopped part-way leaves, the restore takes the
   older version that matches and prints one line naming it
   ([#838](https://github.com/l3a0/marketlake/issues/838)). The primary's next nightly
   upload then puts that version's bytes back as the current one. When the
   bucket refuses that lookup, because the role lacks `s3:ListBucketVersions` or
   `s3:GetObjectVersion`, the file fails as before and one more line names the two grants.
   Any other file must match the SHA-256 S3 stored when it was uploaded. A
   journal segment whose day the manifest records as compacted stays out, so the restore
   brings back no segment the lake already compacted. On a host whose config sets no
   `lake_window_sessions`, such as the laptop, the restored lake holds every file the
   bucket's manifest records, including any partition the hosted VM trimmed. On a host
   whose config sets the key, which is the hosted VM, the restore rebuilds that host's
   trimmed lake ([#785](https://github.com/l3a0/marketlake/issues/785)). The per-surface
   window keys play no part in this choice
   ([#953](https://github.com/l3a0/marketlake/issues/953)). It leaves out
   each partition the bucket's `trimmed.jsonl` says was removed on purpose. It also leaves
   out each report whose path names a day the lake's own run reported on, when that day is
   on or before the newest day among those partitions: the nightly files at the root of
   `reports/`, and the files under `reports/close_guard/` and `reports/alerts/`
   ([#796](https://github.com/l3a0/marketlake/issues/796)). The restored lake holds what
   the bucket holds, less those, and every other report comes back. A partition trimmed
   after the ledger last uploaded comes back, and the next trim removes it again. A removed
   partition the bucket no longer holds is named on its own line and fails nothing. A
   malformed window key, or one under the smallest window the lake's own readers need,
   refuses with exit 2 before any request. For a one-off whole-lake restore on such a
   host, pass `--config` naming a copy of `config.yaml` with the `lake_window_sessions`
   line deleted, not blanked, since a blank value refuses. The VM's restore reaches the
   bucket through its instance profile and uses none of the four secrets every config
   holds, so placeholder values serve for those in that copy. A whole lake restored into
   the VM's own `lake_root` lasts only until the trim runs again. Each partition it brings
   back beside a trim line takes the trim's recovery path and is trimmed again. On a host
   whose bars window is `all`, such as the VM, a bar brought back that way gets a restore
   line instead and stays. The download lands in a hidden working directory, `<dest>/.marketlake-restoring`, and its
   files are moved up into `<dest>` only once every file has verified, with
   `manifest.jsonl` moved last. A file that fails is named on its own line, `<dest>` gets
   no `manifest.jsonl`, and the command exits 1. Running it again resumes in the working
   directory and downloads only what is not already there and correct, and a run killed
   while moving files in finishes the move. Before moving anything it checks that each
   verified file is still there at its recorded size, and refuses when `<dest>` has gained
   a `manifest.jsonl` or a name it is about to move in, which is what a daemon started on
   that root looks like. It refuses
   with exit 2 when `<dest>` holds anything but `lost+found` and the working directory,
   which keeps it off a live lake, when `<dest>` or its working directory is a symbolic
   link, when `<dest>` cannot be read, and when its filesystem is too small. Too small
   means short of the download, or short of the download plus the journal reserve, 13
   times the busiest sealed day in the bucket, which the next session's journal needs on
   the same volume. The reserve line says how much to
   free. On the hosted VM it also names the fix: raise `lake_volume_gib`, apply, and rerun
   the bootstrap, as [infra/README.md](infra/README.md) says. On a host that keeps a
   window, the restore also refuses with exit 2, before any data file downloads, when the
   bucket's manifest records a `trimmed.jsonl` the bucket lacks, one that is damaged, or one
   with no version that matches the manifest's entry. A bucket whose manifest records no
   `trimmed.jsonl` does not refuse. Two keys that differ only by case are named as failures, because on
   macOS one would overwrite the other. A year-end lake is about 154 GB. `<dest>` may be a
   volume's mount point, which is how a new host's empty `lake_root` is seeded. This
   restore uploads nothing and takes no lock, which is why a shadow host may run it.
4. `uv run python -m lake.bucket restore-range --surface chains --ticker SPY --from 2026-09-01 --to 2026-09-30`
   puts chosen chains, quotes or bars partitions back into the live lake at `lake_root`, for
   a partition lost by accident or a rollback of trimming. `--surface bars` takes both
   frequencies. One run takes one surface, so a rollback runs it once each with
   `--surface chains`, `--surface quotes` and `--surface bars` over the same days. A chains
   run alone leaves those days' bars trimmed, and nothing fetches them back. While the
   host's config sets `lake_window_sessions`, a rollback lasts only until the trim runs with
   a split checkpoint from a session after the restore's day, which drops each restored
   partition outside its surface's window again. A lasting rollback removes
   `lake_window_sessions` and every per-surface window key from `config/vm.yaml` together,
   because the render refuses a per-surface key left on its own and keeps the old
   `config.yaml`, which leaves the trim running. Raising a window brings nothing back either,
   so a surface whose window grows needs this command for what the old window trimmed, as
   the one-time bars restore in [infra/README.md](infra/README.md) does
   ([#958](https://github.com/l3a0/marketlake/issues/958)). `--from` may fall before the
   calendar's first session, since the range is selected by manifest dates. Leave out
   `--ticker` to take every ticker. It restores only partitions the lake's manifest records, verifies
   each download against the manifest's sha before it moves the file into place, and
   leaves a partition already on disk with that sha as it is. A partition trimmed on
   purpose gets a restore line in `trimmed.jsonl`, which a lost one does not. It hashes and
   downloads with the lake-root lock released, and takes the lock only for short steps:
   listing the targets' directories,
   reading the ledgers, each partition's rename, and each ledger line. So it blocks capture
   for no more than a moment. It removes a
   temp file a crashed run left beside a target, and finishes what a crashed run left
   unrecorded, so running it again is always safe. It refuses with exit 2 on Sunday from
   19:55 to 23:30, inside a session or within 30 minutes of its open, when a partition on disk
   differs from its manifest entry, when the bucket's current version does not match, and
   when the volume would be left with less free space than the journal reserve, 13 times the
   busiest sealed day, counted with the restored partitions in place. A partition on disk
   that differs is moved out of the lake by hand, and the next run restores the bucket's
   copy. A version that does not match is repaired by "Putting a version back for the range
   restore" below, and a refusal for a trimmed partition names the version its trim line
   recorded.
5. `uv run python -m lake.bucket resync --target s3://example-lake-backup/lake` brings this
   lake level with the bucket on a host about to become primary again, after the other host
   was primary ([#832](https://github.com/l3a0/marketlake/issues/832)). It reads the
   bucket's `manifest.jsonl` and finds the entries both copies share. Past them, the
   bucket's copy holds the other host's sessions, and this lake holds what it captured,
   compacted, swept and judged with the battery while it was the shadow. It plans to
   download each file the bucket's entries name that this lake lacks or holds with other
   bytes, and to drop this lake's own entries. On a host that trims, it also downloads each
   partition this lake trimmed after its last upload, since the close+15 uploads before it
   trims and the bucket's `trimmed.jsonl` lacks those lines. It then takes the bucket's
   `trimmed.jsonl`, or deletes this lake's when the bucket names none. It prints one line
   per download and per deletion, then a last line counting them and naming the time the run
   must stop by. It sends no write to the bucket, so it runs under either role. It refuses
   with exit 2 when this lake's own `manifest.jsonl` is empty or missing, which is what a
   wrong `lake_root` looks like, when the bucket holds no `manifest.jsonl`, when run as
   root, on Sunday from 19:55 to 23:30, and inside a session or within 30 minutes of its
   open. It refuses when either `manifest.jsonl` holds a line past the entries both share
   that is not a whole entry, other than a torn last line, and names that line for a repair
   by hand. A damaged line among the shared entries refuses nothing, since both copies hold
   it. It also refuses when the two copies differ only by a hand repair, which
   `first-upload` is for, and when they share no whole line, since the rewrite would empty
   this lake's `manifest.jsonl` before writing the bucket's. When the bucket's current
   version of a file is newer than its `manifest.jsonl` names, which the other host's
   unfinished upload leaves, the resync takes the older version the entry names and prints a
   warning naming it. It refuses there only when no version matches or the bucket refuses
   that lookup. A bucket `trimmed.jsonl` newer than its manifest entry is read the same way.
   It refuses, too, when this lake holds a file the bucket's copy would
   lose or leave unrecorded. That covers a chains or quotes partition or a journal segment
   the bucket does not hold, and any other file only this lake's own entries name, whatever
   bytes it holds now, except the covered segments and `bars/` partitions it deletes. It
   covers a partition the bucket's `trimmed.jsonl` says was removed on purpose while this
   lake still holds a file there with other bytes. A file with the trimmed bytes themselves
   stays. It also covers an `onboard`, `retire` or `seed_spans` change to the capture spans,
   a quarantine sign-off and a `bars/` partition `python -m lake.bar_import` wrote, while the
   file still holds this lake's own version. No sweep regenerates an import, so it is never
   among the `bars/` partitions the resync deletes
   ([#950](https://github.com/l3a0/marketlake/issues/950)). Move such
   a file out of the lake by hand, or redo the decision on the new primary after the switch,
   then run it again. It refuses when a file it would download or delete differs only by
   case from another path either manifest names, because on macOS the two are one file. It
   refuses when the volume would be left with less free space than the journal reserve, 13
   times the busiest sealed day in the bucket, counted with the downloads in place, and when
   a directory or another file that is not a regular file sits where a download lands. Run
   it again with `--apply` to carry the plan out, as the owner and not under `sudo`, with
   the daemon stopped. It refuses while the daemon, the 18:30 sweep or the Sunday job is
   executing, or while `launchctl` or `systemctl` cannot say whether one is. It downloads
   each file beside its target with the lake-root lock released, then takes the lock to move
   the files in, delete the planned files, and rewrite `manifest.jsonl` in place to equal
   the bucket's. A run that stops discards its downloads, and running it again finishes what
   a crash left. Its last lines are the roster check's verdict, the running schema
   version's, and, when `backup_target` is not the bucket it read, a line saying so, since
   that host's next close+15 would not upload there.
6. `uv run python -m lake.bucket restore-for-reading <dir> --surface chains --ticker SPY --from 2026-09-01 --to 2026-09-30 --target s3://example-lake-backup/lake`
   restores a chosen range from the bucket into an empty directory outside the live lake, so
   a session the VM's trim removed can be read there
   ([#837](https://github.com/l3a0/marketlake/issues/837)). It takes the range `restore-range`
   takes on chains or quotes, selected from the bucket's own `manifest.jsonl`, and brings what a reader needs
   beside it: each ticker's next chains partition after the range, the same tickers' `bars/`
   on the range's days, the corporate-actions and quarantine ledgers, and everything under
   `reference/`. It downloads, verifies and moves files in as the restore, command 3, does,
   and it leaves out no partition the trim removed. It runs on either role, so the laptop
   can run it. `<dir>` must be empty or not exist yet, and the command refuses with exit 2
   when `<dir>` is `lake_root` or sits inside it. A finished directory is no longer empty,
   so a second range goes to a new directory. Put `<dir>` on a disk, not on a `tmpfs`, which
   holds its files in memory and may be what `/tmp` is on the VM. The command refuses with
   exit 2 a read that would leave its filesystem short of free space. On `lake_root`'s
   filesystem, which on the laptop every directory is, it must leave the journal reserve
   free. On any other filesystem it must leave 1 GB free, so a read on the VM's root volume
   keeps room for `token.json` and the other files a session writes there.
   A file whose current version is newer than its entry, which an upload running or stopped
   part-way leaves, is taken from the older version that matches. A file that fails is named
   with what it is to the range, `<dir>` holds no reading set, and the command exits 1. A
   file that still does not match its SHA-256 adds one line for its cause. When the bucket
   refused the lookup, the "When the lake is gone" steps below put the matching version into
   `<dir>/.marketlake-restoring` with no write to the bucket. When no version matches, copy
   a file that hashes to its entry from outside the bucket, such as the other host's. A
   partition the trim removed usually has a single bucket version, so it has none to
   recover.
   A reading set is as current as the last complete nightly upload, so a quarantine verdict
   written after that upload does not reach `<dir>`. The directory is for reading only. Its
   `manifest.jsonl` names partitions it does not hold, so never make it a daemon's or a
   job's `lake_root`. Pass `lake_root=` to every read, since a call without it reads the
   configured live lake. Read only the range's own days. The next chains partition is there
   so the range's last day reads as on the full lake, and `oi_view` on that partition's own
   day answers `pending` where the full lake answers `settled`, since the session after it
   was not restored. Pass `end` at the range's last day to `continuity_view` and
   `load_contract_life`, which otherwise read the next partition too.
   `uv run python -m lake.dashboard --lake-root <dir> --port <free port>` shows it, on a port
   other than the resident dashboard's 8765.
7. The nightly upload needs no command. Once `backup_target` names the bucket, the
   close+15 compaction uploads to it in place of `rsync`, and the Sunday job scrubs it and
   downloads the week's share of it to verify. A `shadow` host does neither.
   On a weekday the 18:30 vendor sweep then hands off to compaction again, with
   `python -m lake.compact --after-vendor-sweep`, which uploads the bars and actions the
   sweep just wrote and pings the `evening-upload` check
   ([#833](https://github.com/l3a0/marketlake/issues/833)). Each run prints the upload's
   throughput to its log, in the line the first upload prints. The close+15 run's line lands
   in the daemon's log, and the evening run's lands in the eod-sweep job's log after the
   sweep's own block and its `sweep: handing off` line.

**The trim needs no command either, and only the VM runs it.** `config/vm.yaml` sets
`lake_window_sessions`, and on a primary host with a bucket target the close+15 compaction
then drops each chains partition older than that many sessions once its bucket copy hashes
to the manifest, recording it in `trimmed.jsonl` ([#787](https://github.com/l3a0/marketlake/issues/787)).
It drops each quotes partition older than the window the same way, under a landed daily bar
([#794](https://github.com/l3a0/marketlake/issues/794)). A quotes day whose daily bar never
lands, such as an outage day with no 1-minute bars to gate its daily bar against, stays for good. On a
host with a numeric bars window it drops each bars partition of either frequency older than
that window the same way, once that day's chains partition is gone, so a bar goes no sooner
than the night after its chain ([#795](https://github.com/l3a0/marketlake/issues/795)).

Each surface can have a window of its own
([#953](https://github.com/l3a0/marketlake/issues/953)).
`lake_window_sessions_chains`, `lake_window_sessions_quotes` and `lake_window_sessions_bars`
each override `lake_window_sessions` for one surface, and a surface without its own key
takes `lake_window_sessions`'s value. The quotes and bars keys also take `all`, which keeps
every session of that surface. `config/vm.yaml` sets `lake_window_sessions_bars: all`, so
the VM keeps every bars session and trims chains and quotes at 22. Only
`lake_window_sessions` turns trimming on, and the render refuses a per-surface key without
it. The split checkpoint is cut at the chains window's edge, so the chains key cannot say
`all`. The trim's summary line, which starts `trim     window=22 edge=<day>`, names the
chains window and edge, and it gains a pair at its end for each surface whose window
differs, such as `quotes=25/<edge>` or `bars=all`. A quotes or bars
window the jobs refuse, or whose edge the calendar cannot count, keeps that surface whole for
the night and prints `trim     bars refused: <why>` after the summary, while the other
surfaces trim on. The 18:30 sweep files an action line for it too, `lake window refused:`
or `lake window edge not found:` naming the key.

The summary's `trimmed=N` counts all three surfaces, so count `trimmed.jsonl` lines by their
`chains/`, `quotes/` or `bars/` prefix to see what each one lost. The trim's lines, then any pruned ticker directories, end
the compaction log. They also end the eod-sweep job's log,
because the compaction run the vendor sweep hands off to reaches the trim too. That run
normally prints `trim     refused: the checkpoint is tonight's`, since the sweep has just
written tonight's split checkpoint and a trim runs only on a session after the checkpoint's.
The laptop's `config.yaml` must never set `lake_window_sessions`. Since the cutover
([#638](https://github.com/l3a0/marketlake/issues/638)) the laptop runs `role: shadow`,
which the trim's role gate refuses. A switch back to `primary` would pass that gate, and
the laptop's `s3://` target passes the bucket gate, so the key's absence would then be the
only thing that keeps the laptop's own compaction from trimming. A laptop that resyncs from
the bucket after a trim keeps its own copy of each partition it held before the switch,
because those partitions sit in the entries both copies share, and the resync, command 5
above, downloads and deletes only what the entries past them name. Each kept copy reads as
present beside its trim line, and the scrub passes. A partition the VM both sealed and
trimmed while it was the primary is not downloaded, since the bucket's trimmed ledger
explains its absence. The key stays unset either way, for the reason above.

The restore takes the version a file's manifest entry names, current or older, so a file
that still fails it has no version that matches, or the bucket refused the lookup. Either
is repaired by hand. Which repair fits depends on whether the lake still holds a good copy.

While the lake is alive and still holds the file, the repair is the lake's own copy. A
partition the VM's trim removed has no lake copy. Its single bucket version is its only
copy, so rot in it has no repair here. The Sunday job's sample reads only objects whose
stored SHA-256 the scrub matched, so a sample mismatch is rot at rest in an object whose
stored checksum is right. A sealed partition is written once, so its rotted current version
is usually its only version, and neither upload replaces an object whose stored checksum
matches. Once the Sunday lake scrub passes on the file, put the primary's copy back as a
single PUT carrying its SHA-256, in three steps. The VM has no `aws` command, and the
laptop's own lake is the shadow's, whose bytes can differ from the primary's entry. The
laptop's role `marketlake-backup` holds no put either, so the put runs in the owner's admin
session.

1. Copy the file from the primary's lake, the VM's `/srv/marketlake/<path>`, to the laptop,
   for example with `scp`.
2. Check that `shasum -a 256` of the copy equals the path's latest entry in the bucket's
   `manifest.jsonl`.
3. Put the copy back.

   ```bash
   aws s3api put-object --bucket example-lake-backup --key lake/<path> --body "<the copied file>" --checksum-algorithm SHA256 --profile marketlake-admin
   ```

When the lake is gone, a file the manifest records that the restore still fails gets its copy
from one of two places, chosen by the line the failure printed.

1. **The bucket refused the lookup.** The role lacks `s3:ListBucketVersions` or
   `s3:GetObjectVersion`, which the `infra` apply grants. The owner's admin session can still
   read the version in the S3 console: open the bucket, turn on **Show versions**, go to the
   file's key under the lake's prefix, and download the latest version uploaded before the
   damage.
2. **No version matches.** The console shows the same versions the lookup saw, so the copy
   has to come from outside the bucket, such as the other host's file when it hashes right.
   The usual cause is a `quarantine.jsonl` or actions ledger version past its 30 days.

Then check `shasum -a 256` of the copy against the file's latest entry in
`<dest>/.marketlake-restoring/manifest.jsonl`, which a failed restore leaves there. Put the
copy at the file's path under `<dest>/.marketlake-restoring` and run the restore again. It
finds the manifest's hash there and downloads nothing for that file. A file the manifest does
not record is checked against the current version's stored checksum instead, so an earlier
version of one never verifies.

A day no nightly upload reached is not in the bucket's lake at all. Its quotes may survive
under `lake-live/` for about 97 days, as
[infra/README.md](infra/README.md#stop-the-live-rule-or-read-a-live-segment-back) says.

On a host that keeps a window, the restore reads the bucket's `trimmed.jsonl` before any data
file, and takes the older version when a stopped upload left the current one newer than its
entry. When no version matches, or the bucket refused the lookup, the restore refuses, names
the entry's SHA-256, and leaves `<dest>/.marketlake-restoring` holding the bucket's
`manifest.jsonl`. Get a copy with that SHA-256 from the place its line names, check it, and put
it at `<dest>/.marketlake-restoring/trimmed.jsonl`. The next run reads it there and sends no
request for the bucket's copy. When the bucket holds no current `trimmed.jsonl` at all, put
the matching version back as the current one, as the next procedure describes, checking the
download against the SHA-256 the refusal names.

**Putting a version back for the range restore.** The range restore reads current versions
only, so a partition it refuses because the bucket's current version does not match the
manifest needs a matching version made current again. The lake is alive, so the manifest to
check against is the lake's own.

1. Open the bucket, turn on **Show versions**, and go to the partition's key under the lake's
   prefix. For a trimmed partition, the refusal names the version its trim line verified.
   Otherwise pick the latest version uploaded before the damage.
2. Download that version, and check `shasum -a 256` of the download against the partition's
   latest entry in `<lake_root>/manifest.jsonl`.
3. Put it back as the current version with the put-object command above, with `--body`
   naming the download.
4. Run `restore-range` again.

Versioning keeps every version of a partition and 30 days of the files rewritten nightly,
per the lifecycle rules above.

## Read an unsealed day

A consumer that decides before the close cannot wait for the close+15 seal, so `lake.unsealed`
reads a day's quotes from the capture segments the bucket already holds
([#1004](https://github.com/l3a0/marketlake/issues/1004)). A *segment* is the Arrow file one
capture cycle writes for one ticker, and the *seal* joins a ticker-day's segments into one
Parquet partition. Both join segments through `lake.segment_join`, so a row read before the seal
is the row `load_quotes` returns after it, apart from
[the differences below](#where-the-door-and-the-sealed-day-differ). This section is the contract a
consumer may depend on. Anything it does not state may change without notice.

### How to read the rows captured by a time

1. List the bucket's keys under `<prefix>-live/` plus `segment_prefix(ticker, day)`, in pages.
2. Ask each object's stored SHA-256 with a `GET` or `HEAD` in checksum mode, and decode it from
   base64 to hex.
3. Download each object to its lake-relative path under a directory, and put that directory's
   `quarantine.jsonl` beside them as [What the door reads](#what-the-door-reads) says.
4. Call the door with the paths and digests, and take the row with the latest `fetch_end_ts`.
5. Judge that row. The door judges its schema version, its kind, its ticker, its day, its `extra`
   and that its response landed by `at`, however long before. It judges no other value in it, nor
   whether its stamps agree. So a price can be null, not finite or not positive, and it can be old
   in a row captured a second ago. `fetch_end_ts` dates the capture, and Schwab's own stamps date
   the price. The caller sets its own limit on the age of each. An empty table says that no named
   data row was captured by `at`.

```python
from lake.unsealed import load_unsealed_quotes, segment_prefix

prefix = segment_prefix("SPY", "2026-11-24")
# 'journal/date=2026-11-24/surface=quotes/ticker=SPY/'

rows = load_unsealed_quotes(
    "SPY",
    "2026-11-24",
    at,  # a datetime with a UTC offset
    segments=segments,  # {lake-relative path: SHA-256 as 64 lowercase hex digits}
    lake_root=mirror,  # the directory the segments were downloaded under
)
```

### What each function returns and raises

Three functions are published, and every call is safe to repeat.

1. `load_unsealed_quotes(ticker, day, at, *, segments, lake_root)` returns a `pyarrow.Table` of
   the data rows the named segments hold whose `fetch_end_ts`, the instant the response landed,
   is at or before `at`. No such row is an empty table with its columns. `lake_root` has no
   default.
2. `segment_prefix(ticker, day)` returns the path prefix a caller lists. It ends in `/`, so a
   listing for SPY never returns SPYG's segments. It raises `UnsealedArgument`.
3. `captured_by(table, at)` keeps the data rows a table holds that were captured by `at`, as the
   door does. A replay makes the same cut with it on what `load_quotes` returns. It raises
   `UnsealedArgument` for a naive `at`, and `UnsealedRefused` for a missing column, a row with no
   `row_kind`, or a data row whose `fetch_end_ts` names no instant.

**Table:** What `load_unsealed_quotes` raises

| Case | Raised | Its message says |
| --- | --- | --- |
| No segment is named | `SegmentAbsent`, with `segment` `None` | which ticker and day, and that none was named |
| A named segment is not under the root | `SegmentAbsent` | the path, and to download it again |
| A named segment's bytes differ from its digest | `SegmentMismatch`, with `expected` and `actual` | the path, both digests, and to download it again |
| A row's version is unknown to this code | `SchemaVersionUnknown`, with the segment's unknown `versions`, a tuple with `None` first | the path, the versions, and to raise the marketlake pin |
| A bad argument | `UnsealedArgument`, also a `ValueError` | the argument |
| Any other refusal | `UnsealedRefused` | the path where one segment is at fault, and the ticker and day otherwise |

`UnsealedRefused` is a `loader.LoadError` and the base of the other four, so one `except` catches
every refusal. Its `segment` is the lake-relative path at fault, or `None`. Every path in a
message is lake-relative, apart from a bad argument, which is quoted as given. `lake.unsealed`'s
docstring lists the eight steps and what each one refuses. Two things escape as themselves:
`MemoryError`, and an `OSError` from opening a named segment other than a missing file, such as a
permission refused, because it says nothing about the bytes.

A bad segment after `at` refuses too, as `load_quotes` refuses a whole day.

### What the door reads

The door reads only the root it is given. It opens no connection, reads no clock and no
`config.yaml`, and writes nothing. It opens three kinds of file.

1. The segments the caller names, and no other file beside them.
2. `quarantine.jsonl`, for the validation battery's verdict on the ticker-day. A missing one reads
   as no verdict, so a caller checks that its copy is there. A day the battery withholds is
   refused, and no argument reads it anyway.
3. `reference/schema_versions.parquet`, only when a row is at an older version than this code
   writes. `load_quotes` always needs it.

The last two are files `lake.paths.is_reader_file` names. A caller checks their digests against
the bucket's `manifest.jsonl` through `lake.manifest.latest_entries`, as it does for a sealed
partition.

### What the object and its digest are

Each quotes segment is one object at `<prefix>-live/` plus its lake-relative path, which is
`lake-live/journal/date=D/surface=quotes/ticker=T/seg-….arrows` for a `/lake` target. Nothing
else sits under `segment_prefix`. The name is `seg-`, then ASCII letters, digits and `-`, then
`.arrows`. It is opaque apart from that and one thing more: paths under one prefix sort by cycle
start.

The digest is the whole-object SHA-256 S3 stores with the object, `ChecksumSHA256` in base64. It
is the one marketlake's manifest records, because S3 refuses the upload otherwise. A caller passes
it as hex, and the door's verdict is the check. The object's user metadata is not part of this
contract.

`SegmentMismatch` and `SegmentAbsent` speak of the copy under the root. So the caller downloads
the same object version again, and halts when a fresh copy still differs. A `SegmentAbsent` whose
`segment` is `None` has nothing to download.

**The check covers the object as uploaded and the download after it.** It cannot see an overwrite
of the key. The uploader never replaces a key the bucket still holds, and sends one again only
when its day is still unsealed after the object expired, with the same bytes. S3 itself refuses no
overwrite until [#985](https://github.com/l3a0/marketlake/issues/985) closes. So #985 is due
before a reader trades on these rows.

### How long a segment is readable

A segment is readable for seven days after its upload, and its versions for about 90 more
([#995](https://github.com/l3a0/marketlake/issues/995)). Compaction does not remove it. Once the
day is sealed, read it through `load_quotes`, which raises `PartitionAbsent` until then.

### How late a segment may be

From the cycle's start to its segment in the bucket, the bound is 90 seconds
([#943](https://github.com/l3a0/marketlake/issues/943)). The largest of 1,624 segments measured
10.7 seconds on 2026-11-03 ([#984](https://github.com/l3a0/marketlake/issues/984)), and
`python -m lake.live_upload lag --date YYYY-MM-DD` measures any day within its last week.

**Nothing enforces the bound.** The capture host pages, at most once a day, when a segment has
waited ten minutes since the running daemon first read its manifest entry. So no page says
nothing about lag, and a segment may never arrive. A listing taken at `at` plus 90 seconds and
the two hosts' clock offset holds every uploaded row captured by `at` when the bound held.

A listing is not a prefix of capture order, because one segment the host cannot read waits while
later ones go up. A cycle's segments land one ticker at a time.

**`at` is compared with the capture host's clock**, because that clock stamps `fetch_end_ts`. A
capture clock running behind lets through a row that landed after `at`. marketlake publishes no
bound on the offset. Its own check asks only whether the clock is synchronized, once each weekday
morning before the open. So the consumer sets the margin it needs.

### What an absent minute means

A segment the caller names and does not hold is refused. A minute no named segment covers is no
row, and the door cannot say whether capture missed it, the upload is late or the segment was
lost. The caller's own age limit decides.

A caller may name any subset, such as the last few. The answer's columns are then those the named
segments hold, and behind them any column none of them holds that the door lifts a value into from
`extra`. So a column that arrived later in the day can be absent rather than null, or sit in another
place than `load_quotes` gives it. Read a column by name.

To reproduce a decision, pass the mapping it used. Once that refuses, because the segments expired
or the sealed day was withheld, the decision's own snapshot is the record.

### Which row is the newest

Row order is the seal's, which is not time order. One minute can hold two rows, and a stamp
compares as an instant, never as text. The newest row is the one with the latest `fetch_end_ts`.

One batched request gives every ticker of a cycle the same `fetch_end_ts`. So a consumer that
needs two tickers of one cycle matches them on it. The door answers one ticker and cannot check
that.

A replay reads the sealed day in four steps.

1. Call `load_quotes` at the decision's minute, an Eastern `HH:MM`. `SnapAbsent` means that minute
   holds no data row.
2. Cut the answer with `captured_by` at the decision's instant.
3. Step back a minute until a row is left, as far as the session's open by the consumer's own
   calendar, and take the newest.
4. For two tickers, step both until one minute holds a matching pair.

Over one set of rows, the walk reaches the newest, because the capture loop abandons a cycle before
the next minute's can land. A cycle that lands later than that, such as one run by hand, is the
exception.

**The sealed day's rows are not always the rows a decision read.** It can hold one the decision's
listing did not, and lack one it did, as
[the next section](#where-the-door-and-the-sealed-day-differ) says, and nothing in it says when a
row became readable. So a replay can take a newer row than the decision could see, or an older one,
with no refusal. Where the two differ, only the decision's own mapping reproduces it, or its own
snapshot once that refuses. A backtest has no mapping, so it cuts earlier than the instant it decides
at, by the lag it allows. That cut covers a late row, and not one that never reached the bucket.

### Where the door and the sealed day differ

For the segments named, each minute equals what `load_quotes` returns for it after the seal. The
partition itself can differ where `load_quotes` does not. A field promoted partway through the day
stays in `extra` on its earlier rows there, so compare through `load_quotes` rather than with the
Parquet. Five differences are part of the contract.

1. **The seal holds more.** A row from a segment with no manifest entry never reaches the bucket's
   live prefix, and a listing misses what lands after it. `load_quotes` may also carry a column
   that only a segment the caller did not name holds, such as a gap marker's, null on these rows,
   and it may place a lifted column elsewhere.
2. **The seal holds less.** A segment lost from the capture host after its upload is usually a
   `segment_lost` gap row. It has no row when its minute already held one, or when a restore lost
   its manifest entry too.
3. **The seal refuses** the day, for a segment the caller did not name.
4. **The door refuses** where the seal or `load_quotes` answers: a version unknown to this code, an
   older one the root's ledger lacks and another minute carries, a torn or empty segment, a row
   with no capture instant or of another day or ticker, or a retype an operator authorized through
   `recompact_ticker_day`.
5. **`load_quotes` refuses** where the door answered: a schema-version ledger that lacks the
   running version or holds another shape for it, or a verdict written since. Where that other
   shape lacks a column, the door refuses a value routed to `extra` that `load_quotes` lifts.

### What the columns are

The stamps sit on two clocks. `snap_ts`, `fetch_ts` and `fetch_end_ts` are the capture host's, and
`snap_ts` is the minute the cycle fired for. The other four are Schwab's. `vendor_quote_ts` is
marketlake's rendering of its `quoteTime`, and `bid_time`, `ask_time` and `trade_time` are its
epoch milliseconds. Only `trade_time` dates `last`.

A vendor field is as received. marketlake states no venue coverage, session scope or delay for
`bid`, `ask` and `last`, no counting rule for `total_volume` and no normal value for
`security_status`. `realtime` is Schwab's own flag. No validation has run on these rows.

The door checks the type of `schema_version`, `row_kind`, `fetch_end_ts`, `snap_ts`, `ticker` and
`extra`, and of no other column. The rest hold the types below in every version so far. A caller
that needs them at those types checks the table it got.

**Table:** The published columns, at the Arrow types this package pins

| Column | Arrow type | May be null | What it is |
| --- | --- | --- | --- |
| `snap_ts` | `string` | no | the minute slot the cycle fired for, ISO with an offset |
| `fetch_ts` | `string` | yes | when the request went out, ISO with an offset |
| `fetch_end_ts` | `string` | no | when the response landed, ISO with an offset |
| `vendor_quote_ts` | `string` | yes | Schwab's `quoteTime`, ISO with an offset |
| `bid_time` | `int64` | yes | Schwab's epoch milliseconds for the bid |
| `ask_time` | `int64` | yes | Schwab's epoch milliseconds for the ask |
| `trade_time` | `int64` | yes | Schwab's epoch milliseconds for `last` |
| `ticker` | `string` | no | the ticker asked for |
| `bid` | `double` | yes | Schwab's `bidPrice` |
| `ask` | `double` | yes | Schwab's `askPrice` |
| `last` | `double` | yes | Schwab's `lastPrice` |
| `bid_size` | `int64` | yes | Schwab's `bidSize` |
| `ask_size` | `int64` | yes | Schwab's `askSize` |
| `last_size` | `int64` | yes | Schwab's `lastSize` |
| `total_volume` | `int64` | yes | Schwab's `totalVolume` |
| `security_status` | `string` | yes | Schwab's `securityStatus` |
| `realtime` | `bool` | yes | Schwab's `realtime` flag for the symbol |
| `close_tag` | `string` | yes | `option_close` or `spot_close` on a close cycle's rows |
| `session_phase` | `string` | yes | `post_equity_close` on a row past the equity close |
| `row_kind` | `string` | no | `data` on every row the door returns |
| `schema_version` | `int64` | no | the version of the code that captured the row |

### How a consumer pins it

A consumer depends on the package at one full commit SHA on `main`, since marketlake has no tags.
It imports `lake.unsealed`, `lake.loader`, `lake.paths.is_reader_file` and
`lake.manifest.latest_entries`, among the modules
[Which install to use](#which-install-to-use) lists. That install leaves out capture's packages,
`schwab-py` among them.

- **Raise the pin before the capture host's version moves.** A pinned reader reads every version up
  to its own `SCHEMA_VERSION`, and refuses a newer one. A bump on any surface moves the version on
  quotes rows, so a pin older than the deployed capture refuses every read until it is raised. A
  newer pin reads older rows. So the pin is raised first, before the first read of a session
  captured under the new version, and marketlake does not wait for it. The version has moved once,
  from 1 to 2, for bars alone.
- **Match the join.** The rows equal the seal's only while the pin's `lake.segment_join` and
  pyarrow match the deployed ones. A change to what that module does is a change to this contract.
- **Pin pyarrow to the version `uv.lock` holds at that commit.** The capture host installs that
  one, and marketlake's suite runs on no other. `pyproject.toml` admits older ones, and on some of
  them `load_quotes` raises.
- **Watch `main` for what is coming.** Every deployed commit is on `main` first. A higher
  `lake.journal.SCHEMA_VERSION` there says to raise the pin now. A change to what `lake.segment_join`
  does or to the pyarrow in `uv.lock` says that the host's join will move. A merge can wait days for
  its deploy, a rollback can move the host back, and this contract promises no record of the commit
  the host runs. Until the deploy the old pin matches and afterwards the new one does, and nothing
  here says which. So raise for the join alone only once the deploy is known by other means. Where the
  same raise carries a higher version, raise now, because a refused version stops every read, and take
  its rows as possibly unequal to the seal's until then.

## Read the bucket from another AWS account

ithildin-runtime's shadow and paper environments each run in an AWS account of their own, and
their data workers read the lake from the bucket rather than from the VM. A bucket in this account
answers another account's role only where its own policy names that role, so this section is what
marketlake grants a reader there and what the reader can rely on
([#1051](https://github.com/l3a0/marketlake/issues/1051)). The runtime's side of the contract is
its architecture's
[Who can read marketlake's bucket](https://github.com/l3a0/ithildin-runtime/blob/main/docs/architecture/07-deployment.md#who-can-read-marketlakes-bucket).

### What a reader may do

Each reader may call three actions, and no other.

1. `s3:GetObject`, which also answers a `HEAD` and a read in checksum mode.
2. `s3:GetObjectVersion`, for a segment a snapshot names by its S3 version.
3. `s3:ListBucket`, only with a prefix that falls under one of the keys below.

**Table:** The keys a reader may read and list, for a `/lake` target

| Keys | What they hold |
| --- | --- |
| `lake/chains/*`, `lake/quotes/*`, `lake/bars/*` | the sealed partitions |
| `lake/manifest.jsonl` | the bucket's manifest |
| `lake/quarantine.jsonl`, `lake/actions/corporate_actions.jsonl`, `lake/reference/*` | every file `lake.paths.is_reader_file` names |
| `lake-live/journal/*` | the live segments, as [What the object and its digest are](#what-the-object-and-its-digest-are) says |

Everything else stays closed, such as `lake/journal/` and `lake/reports/`. No reader may write,
delete or change a setting. The bucket is encrypted with SSE-S3, so no KMS key is shared.

### How a reader is named

The statements name the reader's account as the principal and limit it to one role's full ARN,
path included, through the condition `aws:PrincipalArn`. Three things follow.

1. The reader's own account must also allow the same three actions in that role's IAM policy,
   because a read across accounts needs both sides.
2. A statement may name a role that does not exist yet. It matches nothing until the role is
   created, and a role deleted and created again under the same name keeps the read.
3. An account that does not exist makes S3 refuse the whole policy, so the apply fails and the
   bucket keeps the policy it had.

Each reader gets two statements, a read and a list, because the prefix condition on the list would
refuse a `GetObject`, whose request carries no prefix.

### Which environments are readers

Only `shadow` and `paper`. The runtime's test environment reads no lake, and a live reader waits on
[#985](https://github.com/l3a0/marketlake/issues/985), so either takes a change to
`infra/live/variables.tf`. The owner names each role in the laptop's `live.tfvars`, applies it from
the laptop and puts the same map in the `RUNTIME_READERS` secret that CI plans from, as
[infra/README.md](infra/README.md#the-runtimes-read-of-the-bucket) says, so no tracked file names a
runtime account. Ask for a reader on an issue here, naming the environment and never the role's
ARN, because the ARN names the runtime's account and this repository is public.

### What is not yet measured

S3 answers a missing key with 404 only to a caller allowed to list the bucket. A `GetObject`
carries no `s3:prefix`, so a reader's prefix-limited list may not count, and a missing key may come
back as 403. The runtime's drill of the three actions measures it once a statement is applied, and
how a reader treats the answer is the reader's own rule.

## Which install to use

A program that only reads the lake needs none of capture's vendor client, `schwab-py`, nor the AWS
and DuckDB clients the bucket jobs and the dashboard use, and an image that carries them costs every
security review of it more to read
([#1024](https://github.com/l3a0/marketlake/issues/1024)). So the package installs two ways.

**Table:** what each install carries and who uses it

| Install | How | Carries | Used by |
| --- | --- | --- | --- |
| Reader | a dependency on `marketlake @ git+https://github.com/l3a0/marketlake@<sha>` | `exchange-calendars`, `pyarrow`, `pyyaml` | a consumer, such as ithildin-runtime |
| Capture | `uv sync` in a checkout | the reader's packages, and the `capture` group: `boto3`, `duckdb`, `schwab-py` | the VM, the laptop and CI |

The reader install imports these modules, which are every one that ithildin-runtime's code and
tests import:

- `lake.actions`, `lake.config`, `lake.loader`, `lake.manifest`, `lake.paths` and `lake.unsealed`,
  which its code imports.
- `lake.bar_import`, `lake.battery`, `lake.calendar`, `lake.capture_spans`, `lake.gap`,
  `lake.journal`, `lake.schema_versions`, `lake.security_master` and `lake.segment_join`, which its
  tests import to build and check a fixture lake.

Any other module may need capture's packages. So may a function inside one of these that reaches
a capture module when it runs, such as `lake.bar_import`'s undo, which reads the bucket.

`[tool.uv] default-groups` in `pyproject.toml` puts the `capture` group in every `uv sync` in a
checkout, so `uv sync --frozen --no-dev`, which `deploy/linux-install.sh` runs on the VM, installs
it and leaves out only the `dev` group. A consumer's installer reads `[project] dependencies` alone,
so it never sees the group. Never sync a checkout that captures in a way that leaves out the
`capture` group, such as with `--no-default-groups`, `--no-group capture`, `--only-dev` or an
`--only-group` that names another group, or with `UV_NO_DEFAULT_GROUPS` or `UV_NO_GROUP` set.

`tests/component/test_reader_install.py` checks both installs.

1. It syncs the reader form into a clean virtualenv and imports each module above with no capture
   package present.
2. It fails when one of those modules' own source imports a capture package, inside a function
   included, and when this list and its own differ.
3. It fails when the flags `deploy/linux-install.sh` syncs with leave out a package any module in
   `src/lake` imports.

## Install on a Linux host

A VM runs the control plane under systemd, and one tracked script installs it. Run it as
root from the checkout, which the owner account owns:

```bash
sudo deploy/linux-install.sh --owner <account> --lake-mount <path> [--config <path>]
```

`--lake-mount` is the lake volume's mount point, or `lake_root` when the lake sits on the
root volume. Every service waits for that mount. The script needs `uv` installed for the
owner at `~/.local/bin/uv`, and none of the files the jobs read. It is safe to run again,
and it restarts nothing that is running.

It renders the units afresh on every run into `<owner home>/.local/state/marketlake/systemd/`,
beside `install.sh`, `restart.sh` and `uninstall.sh`. A running service keeps its old unit
until it restarts:

```bash
sudo ~/.local/state/marketlake/systemd/restart.sh          # the dashboard only
sudo ~/.local/state/marketlake/systemd/restart.sh daemon   # the daemon, and a role change
sudo ~/.local/state/marketlake/systemd/restart.sh all      # both
```

A bare `restart.sh` restarts the dashboard alone, because restarting the daemon costs its
in-flight cycle. A role change in `config.yaml` reaches the daemon only through
`restart.sh daemon`.

New code does not wait for a restart. `lake` is an editable install, so once the checkout
moves or the install runs, the timer jobs, the compaction the daemon starts at close+15,
and any module the running daemon imports for the first time all run the new code. So
`deploy/vm-deploy.sh` moves the checkout, installs and restarts only outside the hours the
scheduled jobs run, which end at 18:45 Eastern on a weekday
([#676](https://github.com/l3a0/marketlake/issues/676)). `python -m lake.deploy_window`
says whether a deploy may start now, and a deploy started by hand can override it
([#987](https://github.com/l3a0/marketlake/issues/987)), as `infra/README.md`'s "Override
the deploy window" says. On a weekday evening a deploy also waits for the
upload after the vendor sweep, which runs in the eod-sweep unit from about 18:32 ET and can
run past 20:00 on a night it retries a failed seal or upload
([#833](https://github.com/l3a0/marketlake/issues/833)). The script refuses with exit 3
while that unit reads `activating`. Once it has finished,
`systemctl is-active com.marketlake.eod-sweep.service` prints `inactive`.

Each unit logs to journald. The VM's clock runs in UTC, so read a unit's lines in Eastern
time:

```bash
TZ=America/New_York journalctl -u com.marketlake.daemon
```

On the hosted VM, `deploy/vm-bootstrap.sh` runs this install at first boot, after it has
rendered `config.yaml`, pulled the token and applied the roster, so after a render that
succeeded the residents start with their config in place.
[The hosted VM](infra/README.md#the-hosted-vm) in the infrastructure runbook says how to
create the VM, rerun the bootstrap, deploy a commit and restore its lake. The design doc's
Deployment section carries the reasoning for each unit setting.

## Carry the Schwab token to a hosted VM

The VM has no browser, so it cannot run the weekly Schwab login. The laptop's re-auth puts
the token into the SSM parameter `/marketlake/config/schwab-oauth-token`, and the VM copies
it into its own `token.json`. The design's Auth section carries the reasoning, and
[#636](https://github.com/l3a0/marketlake/issues/636) carries the plan.

One key in each host's `config.yaml` says what the host does with the token:

**Table:** What each `token_store` setting writes, and who uses it

| `token_store` | `reauth.sh` writes | Used by |
| --- | --- | --- |
| absent or `file` | `token.json` | the laptop before the VM exists |
| `both` | `token.json`, then the parameter | the laptop once the VM exists |
| `store` | `token.json`, then the parameter | the VM |

Any other value prints one line naming it, writes `token.json`, and puts the parameter
when the keys below allow it. The put signs only as the role `marketlake-token-writer`,
which may only put this one parameter, and the command key from the bucket section above
assumes it ([#737](https://github.com/l3a0/marketlake/issues/737)). The put never falls back to the `bucket_*` keys. Read the role's ARN
the way that section reads the bucket's role, straight into the copy of `config.yaml`:

```bash
aws iam get-role --role-name marketlake-token-writer --query Role.Arn --output text --profile marketlake-admin
```

`token_store_region` is the parameter's region, `us-east-1`, which the role's grant names,
and not the bucket's:

```yaml
token_store: both
command_access_key_id: <access key id>
command_secret_access_key: <secret access key>
token_store_role_arn: <the role's ARN>
token_store_region: us-east-1
```

Under `both` or `store`, a missing or malformed key stops `reauth.sh` with exit 2 before the
browser opens. Set `both` only once these keys are in place, because a refusal there costs
the week's login until they are. A put that succeeds adds a line to the sign-off block naming the parameter's
version number:

```text
  parameter:     /marketlake/config/schwab-oauth-token version <n>
```

The laptop has no grant to read the parameter, so that line is the only proof at the
terminal that it changed. Exit 3 means `token.json` was written and the parameter was not.
Its one line names the token's path and the fix, which depends on the step that failed.

1. STS refused the assume, shown as `(AssumeRole <code>)`. The command key or the role's
   policy and trust are the fix, and a key made minutes ago may not be active yet. Another
   login fails the same way until the assume works.
2. SSM denied the put after a good assume. Check `token_store_role_arn` and
   `token_store_region`, since the role's grant names the parameter in us-east-1 only.
3. Any other error is fixed by running `reauth.sh` again.

The first `both` re-auth comes before the VM's first boot, in this order:

1. `marketlake-command` and the role `marketlake-token-writer` exist, and the command key,
   `token_store_role_arn` and `token_store_region` are in the laptop's `config.yaml`.
2. The laptop's checkout carries this code. `reauth.sh` runs the checkout's Python, and
   older code ignores `token_store`, writes the file, puts nothing, and exits 0 without a
   word.
3. Set `token_store: both`. Edit `config.yaml` outside a session, because capture reloads
   it every minute and a broken edit stops capture.
4. Run `reauth.sh` once, and check that it printed a version number.

To rotate the command key:

1. Create a second access key for `marketlake-command`.
2. Put it in `command_access_key_id` and `command_secret_access_key`.
3. Run `reauth.sh` and restore one day for reading into a new empty directory, and see
   both succeed. The read assumes `marketlake-backup` with the new key.

   ```bash
   uv run python -m lake.bucket restore-for-reading "<new dir>" --surface chains --ticker SPY --from "<day>" --to "<day>" --target s3://example-lake-backup/lake
   ```

   Do not run `live-check` here. It writes probe objects, so it runs only on the primary
   VM, and the laptop refuses it as a shadow.
4. Deactivate the old key. A role session the old key already started stays valid until
   it expires, within the hour.

The VM copies the parameter with one command, run as the account that runs the daemon,
because a run as root leaves a `token.json` the daemon cannot read:

```bash
uv run python -m lake.token_store pull [--config <path>] [--token <path>]
```

It reads the parameter with the instance profile, as the bucket client does, and writes
`token.json` only when the local file is absent or unreadable, or the parameter was minted
later. It prints one line and exits with one of four codes:

1. 0 when it wrote the file or found it current.
2. 1 when the parameter is older, unusable, or minted more than an hour in the future, or
   when `token.json` could not be written.
3. 2 for a mistake in `config.yaml`.
4. 3 when the instance profile is not serving credentials yet, which is worth retrying.

The VM's first boot runs it
([#686](https://github.com/l3a0/marketlake/issues/686)). After that it runs before each
Sunday canary attempt, and the daemon spawns it while capture is down on a dead token or
a `token.json` it cannot read, on the first such minute and at most once every 5 minutes
after ([#702](https://github.com/l3a0/marketlake/issues/702)). Both run only under
`token_store: store` or an unknown value. After a re-auth on the laptop, the VM resumes
capture at the daemon's next pull. Running the command by hand skips that wait.

A pull that fails on a Sunday canary attempt rides that evening's re-auth reminder as
`Token pull: <outcome>`, and an `unreadable` pull adds its reason in parentheses. The
pull's full line, which names the token's path, goes only to the Sunday job's log. Each
outcome the reminder can carry asks for one fix:

1. `store older`: the VM's `token.json` was minted later than the parameter. No scheduled
   writer produces that, only a token or a parameter version placed by hand. Run
   `reauth.sh` on the laptop under `both`, and check that it printed a version number.
2. `unreadable (ParameterNotFound)`: the laptop never put the token. The same fix.
3. `unreadable` with a phrase about the value, such as `the parameter is empty`,
   `the parameter is not JSON`, or one naming a missing token or mint time: the put
   carried a bad value. The same fix. For `its mint time is in the future`, check the
   VM's clock first.
4. `unreadable (AccessDeniedException)`, `unreadable (UnrecognizedClientException)`, or
   `unreadable (AssumeRole <code>)`: the pull is not signing as the instance role, which
   can read the parameter. Check that the VM's `config.yaml` says
   `bucket_credentials: instance_profile`.
5. `unreadable` with a botocore class name, or with any other AWS error code such as
   `ThrottlingException` or `InternalServerError`, or `no credentials`: the network, the
   instance metadata service, or a transient or unknown service error. The next attempt
   retries. Only the same outcome on every attempt calls for an SSH session, which reads
   the pull's full line in the Sunday job's log and runs the pull by hand later.
6. `config refused`: the VM's bucket settings in `config.yaml` could not build the pull's
   client. Fix them, then run the pull by hand.
7. `not written`: the pull could not replace `token.json`. Either the daemon's account
   cannot write or search the token's directory, or the write failed another way, such as
   a full disk. A root-owned `token.json` alone does not cause this, because the pull
   replaces the file whenever the account can write its directory. Return the directory
   to that account or free the disk, then run the pull by hand.

On the laptop, a reminder that names a token pull at all means the laptop's
`token_store` value is mistyped. The laptop pulls only under a value the job does not
recognise, and the job's log names that value. Fix the value in the laptop's
`config.yaml` rather than the VM's config.

## Reach the dashboard on a hosted VM

The dashboard binds the loopback address and serves only requests whose `Host` names
`localhost` or `127.0.0.1`, so on a VM it is unreachable from anywhere but the VM itself.
An SSH local forward reaches it from the laptop without opening another port. The forward
is a port on the laptop that ssh carries through its session to an address on the VM, so
it uses only the SSH port the VM already allows from the owner's address. The design's
dashboard section carries the reasoning, and
[#637](https://github.com/l3a0/marketlake/issues/637) carries the plan.

The VM stops itself once each day's work is done
([#868](https://github.com/l3a0/marketlake/issues/868)), so once its switch is on the
dashboard is dark from about 19:00 ET on a weeknight until the VM starts again. With
[#867](https://github.com/l3a0/marketlake/issues/867)'s schedule applied, that is 07:30 the
next weekday, and the VM is dark over the weekend except while Sunday's maintenance job
runs, from 19:30 to about 23:40. An open forward does not hold the VM up, because
`ssh -N` opens no terminal, so `who` on the VM does not list it. Each start brings a new
public address, which [Find the VM's address](infra/README.md#find-the-vms-address)
prints.

Nothing is installed on the VM for this. The forward needs only a running dashboard and
the SSH port. The dashboard runs on the VM under its systemd unit,
`com.marketlake.dashboard.service`, which the Linux install places. While it is down
nothing listens on the VM's `127.0.0.1:8765`, and the forward reports the refusal
described at the end of this section. On the laptop, open the forward and leave it running:

```bash
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -L 127.0.0.1:8766:127.0.0.1:8765 <vm>
```

Then browse to `http://127.0.0.1:8766/`. Four choices in the command matter.

1. **The laptop side is `127.0.0.1:8766`.** While the laptop runs its own dashboard, that
   one holds `127.0.0.1:8765`. Given a bare port, ssh listens on every loopback address
   it can and counts the forward as working if any one of them binds. A forward on a bare
   8765 would still take `::1`, and `http://localhost:8765/` would then show the VM's
   page at the address of the laptop's. Naming one address makes a collision total, and
   `ExitOnForwardFailure=yes` turns it into an exit rather than a warning.
2. **The VM side names `127.0.0.1` rather than `localhost`.** The dashboard listens on
   IPv4 only. sshd would fall back to `127.0.0.1` after a refused `::1`, but naming the
   address spares that attempt and any dependence on the VM's `/etc/hosts`.
3. **`ServerAliveInterval=15`** makes ssh notice a network that vanished and close the
   forward within about a minute. Without it a dead forward can sit open for hours. The
   page marks itself stale only when its requests fail, so a forward that neither answers
   nor closes leaves the last data on screen unmarked
   ([#678](https://github.com/l3a0/marketlake/issues/678)). Once ssh has exited, after
   the laptop sleeps for example, run the command again and the page recovers on its own.
4. **`-N`** runs no remote command, so the session exists only to carry the forward.

The same forward as an entry in `~/.ssh/config`, with `marketlake-vm` as a placeholder
host name:

```text
Host marketlake-vm
    HostName <vm address>
    HostKeyAlias marketlake-vm
    User <vm user>
    LocalForward 127.0.0.1:8766 127.0.0.1:8765
    ExitOnForwardFailure yes
    ServerAliveInterval 15
```

`ssh -N marketlake-vm` then opens it. `HostKeyAlias` files the VM's host key under the
entry's name rather than its address, so the address that changes at every start asks
nothing new. Update `HostName` after each start.

When the dashboard is not running on the VM, ssh prints `channel N: open failed: connect
failed: Connection refused` once for each connection the browser opens. A page already
open shows a banner saying the query service is unreachable, and clears it on its own at
the first refresh after the dashboard is back. Opened while the dashboard is down, the
page never loads, since the dashboard serves it, and the browser shows its own connection
error until a reload after the dashboard is back.

## Change the roster

The roster says which tickers to capture. The repository tracks it as
`config/tickers.yaml`, so a change to it is a reviewed pull request. Every process on a
host still reads `~/.config/marketlake/tickers.yaml`, and
`python -m lake.roster apply` copies the tracked file there. It refuses a roster that
does not parse, one with no enabled ticker, a host with no `config.yaml`, and a run as
root. It replaces the host's file when the bytes differ, leaves it alone when they match,
and prints which. It never restarts the daemon, which reads the new roster on its next
cycle.

Before any write, and even when the bytes match, `apply` checks the roster against the
host's lake ([#692](https://github.com/l3a0/marketlake/issues/692)). It refuses a roster
that leaves out a ticker whose capture span is open, has that ticker disabled, or turns
its `options` off while the span records options. The refusal prints the entry to add or
the two ways to fix it, and leaves the host's roster as it was. It also refuses when a
reference file under `lake_root` cannot be read, or is missing on any host whose `role`
is not exactly `shadow`, since that means an unmounted or unrestored lake. A pass prints
how many open spans it checked. On a host whose `role` is exactly `shadow`, a missing
security master or capture spans file skips the check, and the skip says so.

On the VM, `deploy/vm-bootstrap.sh` runs it at first boot and on every rerun
([#686](https://github.com/l3a0/marketlake/issues/686)), and every deploy
([#676](https://github.com/l3a0/marketlake/issues/676)) runs it again through the bootstrap.

On the laptop, run it from the main checkout after a `git pull`. Call the checkout's own
venv interpreter, the way the rendered `reauth.sh` does. `uv run` would sync the venv
the live daemon imports from before running anything.

```bash
git pull
.venv/bin/python -m lake.roster apply < config/tickers.yaml
```

Before the pull request that first adds `config/tickers.yaml` merges, check that it
matches the laptop's roster byte for byte, so the running daemon sees no change. `cmp`
prints nothing when the two files are equal.

```bash
cmp ~/.config/marketlake/tickers.yaml config/tickers.yaml
```

`lake.onboard` and `lake.retire` still write the host's copy, so a roster change is two
steps, and the order matters.

1. **To onboard,** merge the roster pull request after the close, then run
   `lake.onboard` the same evening. Capture keeps an enabled ticker the security master
   cannot resolve yet, so a forgotten onboard loses no minute. That same capture seals
   the ticker's day at close+15, so an onboard on a later evening is refused, and so is
   one on a day with no session. Both refusals name the fix, which is to onboard on a
   session day before its close+15.
2. **To retire,** run `lake.retire` after the close, then merge the roster pull request
   before 09:30 ET. A retire pull request merged before `lake.retire` has run is refused
   by the lake check, because the ticker's span is still open. A host that already has a
   roster keeps it and keeps capturing the ticker. A host with no roster yet, such as a
   rebuilt instance, gets nothing written, so its daemon stays down until the capture
   dead-man pages. Either way the refusal says to run `lake.retire` after the close and
   deploy again. The other order is loud too. Run first and left unmerged,
   the next apply puts the entry back, and the daemon pages during the session that an
   enabled ticker sits outside every span.

## Apply the infrastructure

The hosted deployment's AWS resources are code under `infra/`, in two OpenTofu
configurations. The owner applies `infra/bootstrap/` from the laptop, and
`.github/workflows/infra.yml` applies `infra/live/` after a merge to `main` once the run
is approved. `.github/workflows/deploy.yml` deploys `main` to the VM after each merge,
once that run is approved too. [infra/README.md](infra/README.md) is the runbook,
from the first bootstrap through recovery, and lists the secrets and the variables both
workflows read.

## Develop

The toolchain is [uv](https://docs.astral.sh/uv/). `.tool-versions` pins the version CI
and the hosted VM install. Nothing checks it on the laptop, so a `uv` upgraded there by
Homebrew keeps working. Set up the environment, then run the linter and the test suite.

```bash
uv sync
uv run ruff check
uv run ruff format --check
uv run pytest -n 8
```

`-n 8` spreads the suite across eight worker processes with
[pytest-xdist](https://pytest-xdist.readthedocs.io/). Leave `-n` off when running a
single file or test, as in `uv run pytest tests/unit/test_clock_wait.py`. Starting the
workers costs 2 to 3 seconds, so a small run gains almost nothing. CI runs a pull
request's suite with `-n auto`, one worker per physical core on its runner, and runs it in
one process on every push to `main`. A worker that crashes after its last test leaves a
parallel run green, and the serial run on `main` is what catches that crash.

The page test runs the dashboard's Cost panel's script, in
`tests/component/test_status_page_cost.py`, under `node` where it is installed, as on
CI's runner. Otherwise it runs it under `osascript -l JavaScript`, which ships with macOS,
so it runs on a Mac without `node`. With neither, it skips. The build board's page and
generator are tested in l3a0/repo-template, and `tests/component/test_board_workflow.py`
checks only this repository's caller. To rebuild the live board without waiting for an
event, start the workflow, which runs on the default branch, `main`.

```bash
gh workflow run board.yml --repo l3a0/marketlake
```

The infrastructure under `infra/` needs OpenTofu, and applying it needs the AWS CLI. Both
come from Homebrew.

```bash
brew install awscli opentofu
```

`.github/workflows/infra.yml` runs these checks on every pull request that changes the
workflow or a file under `infra/` other than Markdown, with no AWS credentials. The tests
run against a mock AWS provider. The first `init` downloads the AWS provider, about
750 MB unpacked, and setting `TF_PLUGIN_CACHE_DIR` to a directory shares one copy between
the two configurations.

```bash
tofu fmt -check -recursive infra/
tofu -chdir=infra/bootstrap init -backend=false -lockfile=readonly
tofu -chdir=infra/bootstrap validate
tofu -chdir=infra/bootstrap test
tofu -chdir=infra/live init -backend=false -lockfile=readonly
tofu -chdir=infra/live validate
tofu -chdir=infra/live test
```

Eight things those checks cannot see are covered by `uv run pytest` instead.

1. `prevent_destroy` on each resource whose loss would lose backups, captured minutes or
   the infrastructure's state, on the laptop's user, its two roles and their policies,
   which CI cannot delete, and on the billing bucket and its export, which keep every
   month's raw cost record.
2. The exact set of policies each bootstrap role and each live IAM user and role carries,
   distinct names for the inline policies on one role, and no permissions boundary or
   path on a bootstrap role.
3. The live backend's state key matching what the apply role may write.
4. No resource or data source that would store an SSM parameter's value in state.
5. The VM's `ignore_changes` list and the grants it waits for, the one zone its volume
   and subnet share, and the template that becomes its first-boot script taking only the
   owner and the volume id.
6. Every variable `infra/live/` requires reaching both plans in `infra.yml`, and the
   `replace_instance` input naming only the instance.
7. The deploy: the document's shell step run under dash, `deploy/send-deploy.sh` run
   against a fake `aws`, the guards in `deploy.yml`, and the document name, tag and
   timeouts that `deploy.yml` shares with both configurations.
8. The start schedules: the role each passes, its name and group, and the role's tag
   condition, each against what `infra/bootstrap/` declares, every `iam:PassRole` naming
   the one service its role goes to, and each start's time against the roster's jobs and
   the morning check that pages when the VM is not up.

### Keep development runs off the real config directory

`~/.config/marketlake/` holds the live Schwab token, and several commands default to it.
`python -m lake.reauth` and `python -m lake.token_store pull` with no `--token` write the
standard location, which is right for the weekly ritual and the VM's pull and wrong for
anyone exercising either tool. On 2026-09-13 that is how a stub reached the production
token path and a working token was lost.

`MARKETLAKE_CONFIG_DIR` moves the whole directory for one process. Set it and the run
cannot reach the real token, the real `config.yaml`, or the real roster, whatever it is
given on the command line.

```bash
MARKETLAKE_CONFIG_DIR=/tmp/marketlake-dev uv run python -m lake.reauth
```

It has to be set before the process starts, because setting it part-way through a run
moves only what is resolved afterwards. Exporting it in the shell being worked in covers
that whole session.

Do not put it in a shell profile. The weekly re-auth runs in that same shell, so a
profile export would send the week's token to a throwaway directory while the daemon
kept reading the real one as it expired. The rendered `reauth.sh` unsets the variable to
make the ritual immune to this, and a re-auth run any other way prints the token path it
wrote, so the sign-off block is where to check it landed where you meant.

The test suite needs none of this, because `tests/conftest.py` covers it three ways. A
guard there fails any test that writes the real directory and names the path. That guard
is a monkeypatch, so it reaches no child process, and the same file therefore exports
`MARKETLAKE_CONFIG_DIR` at a throwaway directory when it is imported. A child inheriting
the suite's environment picks that up, whether or not the test that spawned it arranged
anything. Both of those are checks on the attempt, so the directory is also listed at the
start of a run and again at the end, and a run that changed it fails even when every test
passed.
