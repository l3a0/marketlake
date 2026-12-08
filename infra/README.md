# Infrastructure runbook

The hosted deployment gets rebuilt at the cutover from the laptop to a hosted VM, after a
VM dies, at a resize, and in a disaster restore. With its AWS resources in code, each
rebuild is one reviewed change instead of a walk through the console, and this runbook is
the part that code cannot do for itself. The design's
[Deployment section](../docs/design.md#deployment-laptop-now-dedicated-later) carries the
reasoning, under "Infrastructure, defined", and
[#664](https://github.com/l3a0/marketlake/issues/664) carries the plan.

The code is two OpenTofu configurations. A plan lists the changes OpenTofu would make, and
an apply makes them. OpenTofu keeps a record of which real resources each configuration
manages, called its state, and both states sit in one S3 bucket under separate keys.

1. `infra/bootstrap/` holds what CI needs before it can run: the state bucket, GitHub's
   OIDC provider, and three roles that GitHub Actions assumes without a stored AWS key.
   The OIDC provider lets a workflow trade a short-lived token that GitHub signs for
   temporary AWS credentials. The plan role reads, and pull requests may assume it. The
   apply role writes, and only the `infra` environment on `main` may assume it. The
   deploy role can only ask the VM to deploy a commit, and only the `deploy` environment
   on `main` may assume it. A fourth role, `marketlake-scheduler`, can only start the VM,
   and only EventBridge Scheduler, for a schedule in the account's `default` group, may
   assume it ([#867](https://github.com/l3a0/marketlake/issues/867)). A fifth role,
   `marketlake-key-read-drill`, may only try to read an ithildin-runtime broker key, and
   only the owner's `ithildin-owner` sign-in may assume it, as
   [The broker key drill's role](#the-broker-key-drills-role) says
   ([#1060](https://github.com/l3a0/marketlake/issues/1060)). CI cannot apply the
   configuration that creates them, so the owner applies this one from the laptop.
2. `infra/live/` holds the backup bucket and its policy, which lets each ithildin-runtime
   environment's data worker read the lake, the instance role `marketlake-instance` with its
   read of the bucket and the config parameters, the laptop's one IAM user,
   `marketlake-command` ([#737](https://github.com/l3a0/marketlake/issues/737)), the
   hosted VM with its security group, key pair and lake volume, the SSM document
   `marketlake-deploy` that [Deploy from CI](#deploy-from-ci) sends to the VM, and the
   two schedules in [The start schedule](#the-start-schedule) that start the VM, and the
   cost and usage export with its billing bucket, which
   [The cost and usage export](#the-cost-and-usage-export) describes. That user can only
   assume two roles: `marketlake-backup`, which reads the bucket, and
   `marketlake-token-writer`, which writes the Schwab token's parameter.
   `.github/workflows/infra.yml` plans it on each pull request from a branch here, and
   applies it after a merge to `main` once the run is approved. Either starts on
   its own only when the pull request or merge changes the workflow or a file under
   `infra/` other than Markdown, since no configuration reads Markdown. A manual run can
   also replace the VM, as [The hosted VM](#the-hosted-vm) says.

The laptop also applies any change the apply role may not make, such as the backup
bucket's versioning or its policy, or a role's trust policy. A trust policy says who may assume the
role, that is, take on its permissions.

This repository is public, so every value below appears as a placeholder. Seven values
stay out of every tracked file, every issue and every comment.

1. The account id, which step 2 prints and no command below needs.
2. `<state-bucket>`, the state bucket's name.
3. `<backup-bucket>`, the backup bucket's name.
4. `<billing-bucket>`, the name of the bucket the cost and usage export delivers to,
   which the owner chooses
   ([#912](https://github.com/l3a0/marketlake/issues/912)).
5. The owner's home address, which may SSH to the VM. The commands below read it from
   the network and never print it.
6. `<shadow-role-arn>` and `<paper-role-arn>`, the ithildin-runtime data worker roles
   that may read the bucket, whose ARNs name the runtime's accounts
   ([#1051](https://github.com/l3a0/marketlake/issues/1051)). Like the owner's address,
   they stay readable to the plan role, whose `ReadOnlyAccess` reads the bucket's policy,
   so an edited workflow on a branch could print them.
7. `<ithildin-owner-arn>`, the ARN of the IAM user the owner signs in as in
   ithildin-runtime's management account, which names that account
   ([#1060](https://github.com/l3a0/marketlake/issues/1060)). Like the role ARNs above, it
   stays readable to the plan role, which reads the drill role's trust.

The rest are read when they are needed.

- `<github-user-id>` is the owner's numeric GitHub id, which step 8 reads.
- `<backup-key-id>` is the id of the old `marketlake-backup` user's access key, and
  `<policy-name>` is the name of that user's inline policy. Both are read in
  [Retire the old users](#retire-the-old-users).
- `<switch-time>` is when the laptop's `config.yaml` moved to `assume_role`, in UTC as
  `2026-10-07T21:00:00Z`. The CloudTrail lookup reads every event since then.
- `<start-time>` is a moment shortly before the scheduled start to look up, in UTC as
  `2026-10-12T11:00:00Z`, half an hour before Monday's 07:30 start in daylight saving
  time.
- `<branch>` and `<n>` are the pull request's branch and number.
- `<run-id>`, `<lock-id>`, `<branch-head>` and `<merge-commit>` are ids that an earlier
  command prints, named where each one appears.
- `<instance-id>` and `<vm-address>` are the VM's instance id and public address, which
  [Find the VM's address](#find-the-vms-address) prints.
- `<export-arn>` is the cost and usage export's ARN, which
  [Recover an export the apply left outside state](#recover-an-export-the-apply-left-outside-state)
  reads.

Every placeholder on a command line sits inside double quotes, because a bare `<x>` left
unreplaced is a redirection in zsh.

## The first run, in order

This section records the run for
[PR #698](https://github.com/l3a0/marketlake/pull/698), merged 2026-10-06, which added
`infra.yml`. A rerun with `infra.yml` already on `main`, such as a rebuild into a fresh
account, differs in four steps.

1. Step 3 finds no `marketlake-backup` user, so it skips the user lookups.
2. Step 7 applies the bootstrap from a worktree at `origin/main` rather than at a pull
   request's branch.
3. Step 10 drops out, since no pull request needs a plan.
4. Step 11 replaces the merge with a manual run of `infra.yml` on `main`, which is
   `gh workflow run infra.yml --repo l3a0/marketlake --ref main`. Its first apply in a
   fresh account also creates `aws_iam_role_policy_attachment.instance_ssm`, which
   [#695](https://github.com/l3a0/marketlake/issues/695) added after the recorded run, and
   `marketlake-command` with its two roles, which
   [#737](https://github.com/l3a0/marketlake/issues/737) added. After that apply, create
   the user's access key and read the roles' ARNs by hand, as
   [Create the token writer, in order](#create-the-token-writer-in-order) says.

### 1. Install the tools

```bash
brew install awscli opentofu
```

`aws login` needs AWS CLI 2.32.0 or later, so check the version.

```bash
aws --version
```

OpenTofu must be 1.13 or a later 1.x release, which both configurations require. CI pins
its own copy in `infra.yml`. AWS CloudShell, the browser terminal in the AWS console, does
not work for any of this, because its 1 GB home directory cannot hold the AWS provider,
the plugin OpenTofu downloads to talk to AWS.

### 2. Open an admin session under a named profile

```bash
aws login --profile marketlake-admin
```

The first `aws login` prompts for a region. Answer `us-east-1`.

Never run a plain `aws login`. It writes the `default` profile, and then every process on
the laptop that looks for AWS credentials without naming a profile, agent sessions
included, acts as account admin. Check that the session works.

```bash
aws sts get-caller-identity --profile marketlake-admin
```

It prints the account id. Never paste that id into an issue or a comment. Without the
profile, no credentials should be found, so the same command without it fails.

```bash
aws sts get-caller-identity
```

A command run through Claude Code's `!` prefix may start a fresh shell, so an `export`
does not last from one command to the next. That is why every `aws` command below passes
`--profile marketlake-admin` and every `tofu` command starts with
`AWS_PROFILE=marketlake-admin`.

### 3. Read the values recorded nowhere

Nothing tracked names the backup bucket, or says whether the account already holds a
GitHub OIDC provider, so read both from AWS.

List the buckets, to find `<backup-bucket>`.

```bash
aws s3api list-buckets --profile marketlake-admin
```

The next two commands read the old `marketlake-backup` user, which the recorded run
imported. [#737](https://github.com/l3a0/marketlake/issues/737) replaced that user with a
role of the same name and stopped importing it. The owner deleted the user on 2026-10-09,
so there is no user left to read, and a rerun skips both.

List the IAM users, to confirm `marketlake-backup` exists.

```bash
aws iam list-users --profile marketlake-admin
```

List the user's inline policies. An import adopts a resource that already exists into
the state, rather than creating it. The recorded run's import of the user's policy needed
the one name this printed, so there was no safe guess.

```bash
aws iam list-user-policies --user-name marketlake-backup --profile marketlake-admin
```

Read the backup bucket's lifecycle rules. The output may open in a pager, a full-screen
viewer like `less`. Press `q` to leave it.

```bash
aws s3api get-bucket-lifecycle-configuration --bucket "<backup-bucket>" --profile marketlake-admin
```

The code in `infra/live/bucket.tf` expects five rules, with these ids.

1. `manifest`
2. `quarantine`
3. `actions`
4. `journal`
5. `live`

Each of the first four has a `Filter.Prefix` under `lake/` and expires noncurrent versions
after 30 days. The fifth has the prefix `lake-live/` and expires current objects after
seven days and noncurrent versions 90 days after that
([#995](https://github.com/l3a0/marketlake/issues/995)). A different id or shape shows up in
the first plan as an in-place update. On 2026-10-06 the first four rules matched the code,
and the fifth did not exist yet.

List the account's OIDC providers.

```bash
aws iam list-open-id-connect-providers --profile marketlake-admin
```

An account holds one provider per issuer. When the list shows
`token.actions.githubusercontent.com`, set `adopt_github_oidc_provider = true` in step 4's
`bootstrap.tfvars`, so the bootstrap adopts that provider rather than failing to create a
second. On 2026-10-06 no provider existed, so the value stayed `false`.

### 4. Write the four input files

The laptop keeps each configuration's inputs in `~/.config/marketlake/infra/`, outside
every checkout. A new git worktree, a second checkout of the repository, starts without
the files git ignores, so inputs kept inside a checkout would be missing from it.

```bash
mkdir -p ~/.config/marketlake/infra
```

`bootstrap.tfbackend` names the state bucket for `infra/bootstrap/`. OpenTofu calls the
place it keeps state the backend. Choose a new name for `<state-bucket>`. S3 bucket names
are unique across all of AWS, so a common name may be taken.

```bash
printf 'bucket = "%s"\n' "<state-bucket>" > ~/.config/marketlake/infra/bootstrap.tfbackend
```

`bootstrap.tfvars` holds the five values the bootstrap needs. The recorded run wrote
the first three, [#912](https://github.com/l3a0/marketlake/issues/912) added
`billing_bucket`, and [#1060](https://github.com/l3a0/marketlake/issues/1060) added
`key_read_drill_principal`, the last line, which
[The broker key drill's role](#the-broker-key-drills-role) reads. Choose a new name for
`<billing-bucket>`, as for the state bucket.

```bash
cat > ~/.config/marketlake/infra/bootstrap.tfvars <<'EOF'
state_bucket               = "<state-bucket>"
backup_bucket              = "<backup-bucket>"
adopt_github_oidc_provider = false
billing_bucket             = "<billing-bucket>"
key_read_drill_principal   = "<ithildin-owner-arn>"
EOF
```

`live.tfbackend` names the same bucket for `infra/live/`.

```bash
printf 'bucket = "%s"\n' "<state-bucket>" > ~/.config/marketlake/infra/live.tfbackend
```

`live.tfvars` holds the two buckets' names. The recorded run wrote the backup bucket's
alone, with `backup_policy_name`, which
[#741](https://github.com/l3a0/marketlake/issues/741) removed.
[#912](https://github.com/l3a0/marketlake/issues/912) added `billing_bucket`, with the
same name as in `bootstrap.tfvars`.

```bash
cat > ~/.config/marketlake/infra/live.tfvars <<'EOF'
backup_bucket  = "<backup-bucket>"
billing_bucket = "<billing-bucket>"
EOF
```

[#1051](https://github.com/l3a0/marketlake/issues/1051) added `runtime_readers`, which
holds the same map as the `RUNTIME_READERS` secret, and
[The runtime's read of the bucket](#the-runtimes-read-of-the-bucket) writes it.

Since [#686](https://github.com/l3a0/marketlake/issues/686) added the VM, the file needs
two more lines, which [Add the VM's two lines to `live.tfvars`](#add-the-vms-two-lines-to-livetfvars)
writes.

### 5. Create the state bucket

```bash
aws s3api create-bucket --bucket "<state-bucket>" --region us-east-1 --profile marketlake-admin
```

In `us-east-1` the command takes no `--create-bucket-configuration`. A new bucket comes
encrypted and with public access blocked, but not versioned. The bootstrap adopts it and
turns versioning on.

### 6. Check the repository's OIDC subject format

The trust policy of each role GitHub assumes, the plan, apply and deploy roles, matches
the `sub` claim, a field GitHub writes into each token.
Read the format this repository uses before applying those policies, because a mismatch
needs a code change and checking first costs nothing.

```bash
gh api repos/l3a0/marketlake/actions/oidc/customization/sub
```

The `sub` conditions in `infra/bootstrap/roles.tf` must start with the `sub_claim_prefix`
it returns. On 2026-10-06 it returned `use_immutable_subject: true`, which makes GitHub
write the owner's and the repository's numeric ids into each subject. A trust policy
written as `repo:l3a0/marketlake:*` would then match no token at all. A prefix that
differs from the code's needs a code change before step 7, and a role whose trust matches
nothing fails the plan job in step 10 at its credentials step.

### 7. Apply the bootstrap from a separate worktree

Apply the bootstrap from the pull request's branch at its final head, in a worktree of
its own. Never switch the main checkout to the branch, because the main checkout is the
code the live daemon runs. The first two commands run in the main checkout, where a new
shell starts.

```bash
git fetch origin
```

```bash
git worktree add --detach "$HOME/marketlake-infra-<n>" "origin/<branch>"
```

Every later command names the worktree, with `git -C` or `tofu -chdir`, rather than
changing into it. A command run through Claude Code's `!` prefix may start a fresh shell,
and a `cd` to a directory outside the project may not last into the next command.

Check that the worktree sits at the pull request's final head. The two commands should
print the same full commit id.

```bash
git -C "$HOME/marketlake-infra-<n>" rev-parse HEAD
```

```bash
gh pr view "<n>" --repo l3a0/marketlake --json headRefOid --jq .headRefOid
```

Initialize the configuration against the state bucket.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-<n>/infra/bootstrap" init -backend-config="$HOME/.config/marketlake/infra/bootstrap.tfbackend"
```

Plan it, and read the plan before applying anything.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-<n>/infra/bootstrap" plan -var-file="$HOME/.config/marketlake/infra/bootstrap.tfvars"
```

On a first run today the plan imports the state bucket and creates fifteen resources.

1. The state bucket's versioning.
2. The GitHub OIDC provider.
3. The plan role.
4. The plan role's attachment of AWS's `ReadOnlyAccess`.
5. The plan role's inline policy.
6. The plan role's second inline policy, `read-cost-export`, which
   [#912](https://github.com/l3a0/marketlake/issues/912) added.
7. The apply role.
8. The apply role's attachment of `ReadOnlyAccess`.
9. The apply role's inline policy.
10. The deploy role, `marketlake-deploy`, which
    [#676](https://github.com/l3a0/marketlake/issues/676) added after the recorded run.
11. The deploy role's inline policy.
12. The scheduler role, which [#867](https://github.com/l3a0/marketlake/issues/867)
    added.
13. The scheduler role's inline policy.
14. The drill role, `marketlake-key-read-drill`, which
    [#1060](https://github.com/l3a0/marketlake/issues/1060) added.
15. The drill role's inline policy.

When step 3 found an existing provider, the plan imports the provider instead of creating
it, so it shows two imports and fourteen creates. The plan destroys nothing. A later run,
against state that already exists, plans only what the pull request changes. Treat a plan
that destroys anything as coming from a stale checkout until shown otherwise.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-<n>/infra/bootstrap" apply -var-file="$HOME/.config/marketlake/infra/bootstrap.tfvars"
```

The apply plans again and prints its own summary line. Type `yes` only if that line
matches the plan just read. On 2026-10-06 the first apply reported 1 imported, 8 added,
0 changed and 0 destroyed.

### 8. Create the `infra` environment

Only the owner runs this step. An agent session may approve a waiting run in the `deploy`
and `infra` environments only on the conditions that rule names. That rule is the "Deployment approvals" section of
[`CLAUDE.md`](../CLAUDE.md#deployment-approvals-owner-directive-2026-10-06).

The environment must exist before the first apply job starts, because GitHub creates a
missing environment with no protection rules. On the first run, the merge that added
`infra.yml` started its apply job at once. On a rerun, the manual run that replaces the
merge in step 11 starts it. Read the owner's numeric id first. It is `<github-user-id>`
below.

```bash
gh api user --jq .id
```

Create the environment with the owner as the required reviewer and a custom branch
policy.

```bash
gh api -X PUT repos/l3a0/marketlake/environments/infra --input - <<'EOF'
{"prevent_self_review": false,
 "can_admins_bypass": false,
 "reviewers": [{"type": "User", "id": <github-user-id>}],
 "deployment_branch_policy": {"protected_branches": false, "custom_branch_policies": true}}
EOF
```

Each setting has a reason.

1. `prevent_self_review` is off, because agent sessions merge as the owner, and the owner
   could not approve a run that their own merge started.
2. Setting `can_admins_bypass` to `false` is optional. GitHub defaults it to `true`, which
   lets a repository admin deploy past the approval, and every agent session acts with
   the owner's admin token. GitHub's published REST description of this `PUT` call does
   not list the field, although the `GET` returns it, so the read-back below is what shows
   whether it took effect. The owner's 2026-10-06 command left the line out, so the
   environment kept `true`. Leave the line out to keep the default.
3. The reviewer is the owner alone.
4. The custom branch policy lets the next command limit deployments to `main`.

```bash
gh api -X POST repos/l3a0/marketlake/environments/infra/deployment-branch-policies -f name=main -f type=branch
```

Read the protection back before anything merges. The first command must list
`required_reviewers` and `branch_policy`.

```bash
gh api repos/l3a0/marketlake/environments/infra --jq '[.protection_rules[].type]'
```

The second must print `["main"]`.

```bash
gh api repos/l3a0/marketlake/environments/infra/deployment-branch-policies --jq '[.branch_policies[].name]'
```

The third prints `false` when the `can_admins_bypass` line took effect, and `true` when it
was left out or ignored.

```bash
gh api repos/l3a0/marketlake/environments/infra --jq .can_admins_bypass
```

A rebuild also creates the `deploy` environment, which arrived after the recorded run.
[The `deploy` environment and its secret](#the-deploy-environment-and-its-secret) gives
its commands.

### 9. Set the secrets and the variables

Nothing tracked names the account, the buckets, the owner's address or the VM's key, so
the workflow reads them from eight settings.

1. The secret `AWS_APPLY_ROLE_ARN`, the apply role's ARN, the identifier AWS gives each
   resource. It sits on the `infra` environment, so the apply job can read it only after
   the approval.
2. The secret `AWS_PLAN_ROLE_ARN`, the plan role's ARN, on the repository.
3. The secret `TF_STATE_BUCKET`, the state bucket's name, on the repository.
4. The secret `BACKUP_BUCKET`, the backup bucket's name, on the repository.
5. The secret `BILLING_BUCKET`, the billing bucket's name, on the repository.
6. The secret `OWNER_SSH_CIDR`, the owner's address as a `/32`, the one address that may
   SSH to the VM, on the repository.
7. The variable `SSH_PUBLIC_KEY`, the public half of the VM's SSH key, on the
   repository.
8. The secret `RUNTIME_READERS`, the data worker role of each ithildin-runtime environment
   that may read the bucket, on the repository. `{}` names none.

`OWNER_SSH_CIDR` and `SSH_PUBLIC_KEY` arrived with the VM in [#686](https://github.com/l3a0/marketlake/issues/686),
`BILLING_BUCKET` with the cost and usage export in
[#912](https://github.com/l3a0/marketlake/issues/912), and `RUNTIME_READERS` with the
runtime's read in [#1051](https://github.com/l3a0/marketlake/issues/1051), all after the recorded run. Every
setting but the first sits on the repository, because the pull request's `plan` job runs
in no environment and reads only repository values. The plan and the apply both refuse
an empty `BILLING_BUCKET` or `RUNTIME_READERS`, so every infra run fails until both exist.

Each command below takes its value from AWS or from a placeholder, so no value lands in a
tracked file.

```bash
aws iam get-role --role-name marketlake-apply --query Role.Arn --output text --profile marketlake-admin | gh secret set AWS_APPLY_ROLE_ARN --env infra --repo l3a0/marketlake
```

```bash
aws iam get-role --role-name marketlake-plan --query Role.Arn --output text --profile marketlake-admin | gh secret set AWS_PLAN_ROLE_ARN --repo l3a0/marketlake
```

```bash
printf '%s' "<state-bucket>" | gh secret set TF_STATE_BUCKET --repo l3a0/marketlake
```

```bash
printf '%s' "<backup-bucket>" | gh secret set BACKUP_BUCKET --repo l3a0/marketlake
```

```bash
printf '%s' "<billing-bucket>" | gh secret set BILLING_BUCKET --repo l3a0/marketlake
```

`RUNTIME_READERS` starts as `{}`, and
[The runtime's read of the bucket](#the-runtimes-read-of-the-bucket) says how to add a reader.

```bash
printf '%s' '{}' | gh secret set RUNTIME_READERS --repo l3a0/marketlake
```

The owner's address comes from AWS's address echo service, which answers with the
address the request came from. The command pipes it straight into the secret, so it
never appears on screen or in shell history. The plan refuses an IPv6 address, a CIDR
with host bits set, and a prefix shorter than `/16`, each with a message that names no
value. The `/16` floor keeps a pasted `0.0.0.0/0` from opening SSH to the whole internet,
and still leaves room for a provider's range.

```bash
printf '%s/32' "$(curl -fsS https://checkip.amazonaws.com)" | gh secret set OWNER_SSH_CIDR --repo l3a0/marketlake
```

The VM's key pair takes the public half of the laptop's existing key,
`~/.ssh/marketlake_vm.pub`, which also reaches the measurement VM. The owner set the
variable from it on 2026-10-07. If the key does not exist, as in a rebuild on a new
laptop, generate it first with this command.

```bash
ssh-keygen -t ed25519 -f ~/.ssh/marketlake_vm -C marketlake_vm
```

```bash
gh variable set SSH_PUBLIC_KEY --body "$(cat ~/.ssh/marketlake_vm.pub)" --repo l3a0/marketlake
```

Then check the names against what the workflow reads. This lists every secret and
variable `infra.yml` names.

```bash
grep -oE '(secrets|vars)\.[A-Z_]+' "$HOME/marketlake-infra-<n>/.github/workflows/infra.yml" | sort -u
```

The repository's secrets should include the six repository-scoped names.

1. `AWS_PLAN_ROLE_ARN`
2. `TF_STATE_BUCKET`
3. `BACKUP_BUCKET`
4. `BILLING_BUCKET`
5. `OWNER_SSH_CIDR`
6. `RUNTIME_READERS`

```bash
gh secret list --repo l3a0/marketlake
```

The environment's secrets should include `AWS_APPLY_ROLE_ARN`.

```bash
gh secret list --env infra --repo l3a0/marketlake
```

The repository's variables should include `SSH_PUBLIC_KEY`.

```bash
gh variable list --repo l3a0/marketlake
```

A rebuild also sets `AWS_DEPLOY_ROLE_ARN` on the `deploy` environment, as
[The `deploy` environment and its secret](#the-deploy-environment-and-its-secret) says.

### 10. Re-run the pull request's plan

The `tofu plan (live)` job fails until steps 7 and 9 are done, because it refuses an
empty secret and cannot assume a role that does not exist yet. Find the pull request's
latest run of `infra.yml`.

```bash
gh run list --repo l3a0/marketlake --branch "<branch>" --workflow infra.yml --limit 1
```

Re-run its failed jobs, with the id the list printed in place of `<run-id>`.

```bash
gh run rerun "<run-id>" --failed --repo l3a0/marketlake
```

The plan appears only in the run page's job summary, never in the log. The repository is
public, so the job sends OpenTofu's output to `/dev/null` and writes only addresses,
actions and attribute names to the summary. On the first run the summary should show
these actions, as it did on 2026-10-06.

**Table:** Expected addresses and actions in the pull request's plan

| Address | Action |
| --- | --- |
| `aws_iam_instance_profile.instance` | create |
| `aws_iam_role.instance` | create |
| `aws_iam_user.backup` | no-op (import) |
| `aws_iam_user_policy.backup` | no-op (import) |
| `aws_s3_bucket.backup` | no-op (import) |
| `aws_s3_bucket_lifecycle_configuration.backup` | no-op (import) |
| `aws_s3_bucket_public_access_block.backup` | no-op (import) |
| `aws_s3_bucket_server_side_encryption_configuration.backup` | no-op (import) |
| `aws_s3_bucket_versioning.backup` | no-op (import) |

The bucket, its four settings, the user and its policy import with no change. The
instance role and its profile are the only creates, and nothing is destroyed or
replaced. Before the merge, adopt any in-place update the summary shows into code, or
list it on the pull request's issue.

### 11. Merge, approve, and confirm nothing is left to change

Merge the pull request. Then approve the `tofu apply (live)` run in the
Actions tab, outside 09:25 to 16:15 ET, so an apply never runs while the market is open
and the daemon is capturing.

A run that waits for approval waits in the `infra` environment. To approve it, open the
run in the Actions tab, click **Review deployments**, tick `infra`, then click **Approve
and deploy**. Step 8 says who may approve.

After the first green apply, two runs confirm that nothing is left to change.

1. A manual run of `infra.yml` on `main` waits for the owner's approval, and its apply
   should find nothing to change.
2. A laptop plan of `infra/bootstrap/` from `main`'s merge commit, in the same worktree,
   should report no changes.

Start the manual run.

```bash
gh workflow run infra.yml --repo l3a0/marketlake --ref main
```

Move the worktree to `main`'s head.

```bash
git -C "$HOME/marketlake-infra-<n>" fetch origin
```

```bash
git -C "$HOME/marketlake-infra-<n>" switch --detach origin/main
```

Check it. The two commands should print the same full commit id.

```bash
git -C "$HOME/marketlake-infra-<n>" rev-parse HEAD
```

```bash
gh api repos/l3a0/marketlake/commits/main --jq .sha
```

The `-reconfigure` flag sets the backend up again from the file and never offers to move
state.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-<n>/infra/bootstrap" init -reconfigure -backend-config="$HOME/.config/marketlake/infra/bootstrap.tfbackend"
```

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-<n>/infra/bootstrap" plan -var-file="$HOME/.config/marketlake/infra/bootstrap.tfvars"
```

A change here means a review fix was pushed after the bootstrap apply, or a stale
checkout applied the bootstrap.

Then confirm again that the environment is protected.

```bash
gh api repos/l3a0/marketlake/environments/infra --jq '[.protection_rules[].type]'
```

It must still list `required_reviewers` and `branch_policy`. An unprotected environment
named `infra` runs the same apply, and its run is just as green.

A later merge that changes `infra.yml`, or anything under `infra/` other than Markdown,
while a run waits starts a newer run. After its approval, the older run checks `main`
again, finds the newer commit, and skips itself as stale. The newer run applies
everything once it is approved. So approving waiting runs out of order never
applies an older commit last. A merge that changes only Markdown under `infra/` starts
no run, and the older run reads it as fresh and applies.

### 12. End the session

```bash
aws logout --profile marketlake-admin
```

An admin session lasts up to 12 hours, and anything on the laptop that sets the profile
can apply without approval until it ends. Then remove the worktree, from the main
checkout.

```bash
git worktree remove "$HOME/marketlake-infra-<n>"
```

## Apply `infra/live/` from the laptop

Some changes to `infra/live/` need more than the apply role may do, such as the backup
bucket's versioning or a role's trust policy. Merge such a change first, then apply it
from the laptop under the admin profile. Three things set this apply apart from CI's.

1. It bypasses the approval gate, so only the owner's own reading of the plan stands
   before the apply.
2. It shares the CI apply's state lock, the file beside the state that stops two runs
   writing it at once. That file is `live/terraform.tfstate.tflock`, so whichever of the
   two starts second fails on the lock.
3. It must come from `main`'s head. A checkout that predates a merged change reads the
   same state and plans that change away.

With no approval gate, two rules that an approval would enforce fall to the owner. Once
the VM exists, start it if it is stopped, as in
[Start a stopped instance](#start-a-stopped-instance), before running any plan. A started
VM gets an hour before it may stop again, so remove the switch, as
[The nightly stop](#the-nightly-stop) says, when the work may take longer, and create it
again after. Never
apply between 09:25 and 16:15 ET on a session day, the window
[Replace the instance, and the approval window](#replace-the-instance-and-the-approval-window)
sets for CI's apply.

Once `infra/live/` describes the VM, a laptop plan also needs the two lines in
[Add the VM's two lines to `live.tfvars`](#add-the-vms-two-lines-to-livetfvars), and
since [#1051](https://github.com/l3a0/marketlake/issues/1051) the `runtime_readers` line
that [The runtime's read of the bucket](#the-runtimes-read-of-the-bucket) writes. A laptop
plan compares that line with the policy last applied. A plan that shows
`aws_s3_bucket_policy.backup` created, changed or destroyed applies the line's map, so
apply it only when the line holds the readers intended, and set the secret to match.

Create a worktree at `main`'s head, from the main checkout.

```bash
git fetch origin
```

```bash
git worktree add --detach "$HOME/marketlake-infra-main" origin/main
```

Check it. The two commands should print the same full commit id.

```bash
git -C "$HOME/marketlake-infra-main" rev-parse HEAD
```

```bash
gh api repos/l3a0/marketlake/commits/main --jq .sha
```

Initialize, plan and read the plan, then apply.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-main/infra/live" init -backend-config="$HOME/.config/marketlake/infra/live.tfbackend"
```

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-main/infra/live" plan -var-file="$HOME/.config/marketlake/infra/live.tfvars"
```

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-main/infra/live" apply -var-file="$HOME/.config/marketlake/infra/live.tfvars"
```

When done, end the admin session as in step 12, and remove the worktree from the main
checkout.

```bash
git worktree remove "$HOME/marketlake-infra-main"
```

## Recovery

A change made in the console shows up as a difference in the next plan. Adopt it into
code or revert it. A manual run of `infra.yml` from `main` reverts it behind the same
approval, with no code change. The backup bucket's versioning and its policy are the
exceptions, because the apply role cannot write either, so only a laptop apply reverts
them.

A green apply that turns out wrong is undone by a revert pull request, applied like any
other change, with the same review and the same approval window. A revert not approved
by 09:25 ET waits until 16:15 ET on a session day, so an apply that breaks capture at
08:30 ET can leave it broken for the session. A revert does not bring back a replaced
instance, deleted data or lost minutes.

A failed apply keeps the state of what it changed and releases its lock, so the next run
plans only what is left. The cost and usage export is the one exception, because an
apply can create it in AWS and still fail before it reaches the state.
[Recover an export the apply left outside state](#recover-an-export-the-apply-left-outside-state)
covers that case. When a runner, the GitHub machine that runs the job, dies in the
middle of an apply, its lock file, `live/terraform.tfstate.tflock`, stays behind, and the
next run's error prints the lock's id. Clear it from an admin session, in a worktree at
`main`'s head made as in the section above. Initialize that worktree against
`live.tfbackend`.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-main/infra/live" init -backend-config="$HOME/.config/marketlake/infra/live.tfbackend"
```

Then release the lock, with the id the error printed in place of `<lock-id>`.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-main/infra/live" force-unlock "<lock-id>"
```

### Stop the live rule, or read a live segment back

The `live` lifecycle rule removes segments under `lake-live/` by age
([#995](https://github.com/l3a0/marketlake/issues/995)). Each segment stays a current object
for about seven days, then a noncurrent version for about 90 more, and then its bytes are
gone.

To stop the rule, or to take it back, open a pull request that sets its `status` to
`Disabled` or reverts it, and change both tests that compare the rule list,
`lifecycle_rules_are_exactly_the_five` and `test_lifecycle_rules_are_exactly_these_five`. The
apply then writes the whole list. Never run `aws s3api put-bucket-lifecycle-configuration` by
hand, because it replaces every rule, including the four under `lake/`. Stopping the rule
brings nothing back.

An apply waits for the hours
[Replace the instance, and the approval window](#replace-the-instance-and-the-approval-window)
allows, so a stop can take a while. Reading a segment needs neither a stop nor an apply.

A live segment can be the only good copy of a quotes segment, for about 97 days, in three
cases.

1. Compaction refused its ticker-day because a segment no longer matches its manifest entry.
   A refused day has no partition in the manifest, so compaction seals it once the segment's
   good bytes are back at its path. Repairing such a day is
   [#557](https://github.com/l3a0/marketlake/issues/557)'s. While the bucket's manifest does
   not yet carry the segment's entry, and the bucket does not hold its digest, the upload stops
   with `ChecksumRefused`. `bars/` and `chains/` partitions still go up. The `journal/` keys
   sorted after it, every pending `quotes/` partition, the refused day's included, `reference/`
   and `reports/` stay off the bucket for every ticker, the bucket's manifest stays where it
   was, the trim does not run, and the `compaction` and `evening-upload` checks page.
2. The lake volume was lost before a nightly upload carried the day to the bucket, as
   segments under `lake/journal/` or as a sealed partition.
3. A manifested segment left the disk before the seal. Compaction seals the day and sends the
   `Damaged segment at the merge` page once, and a finding under `reports/damaged_segments/`
   names the segment and any minute marked ([#998](https://github.com/l3a0/marketlake/issues/998)).
   The minute usually gets a `segment_lost` gap row. It keeps a `daemon_dead` row if a daemon
   start reached the hole first, and gets none if the cycle's fetch crossed into a minute that
   holds a row. The upload carries on, apart from a day compaction refuses, such as one with a
   damaged segment, because that keeps the gone file's entry pending. A repair needs every segment of the day back and a
   hand-run `recompact_ticker_day` before the next compaction, because compaction deletes a
   segment copied back after the seal, unread. A lone returned chains segment repairs nothing,
   so keep it outside `journal/`. A rebuild replaces the partition with what the returned set
   holds, so it loses every other row, gap rows included, and the no-shrink guard compares row
   counts alone, so it cannot tell which rows go.
   [#999](https://github.com/l3a0/marketlake/issues/999) owns the procedure. A
   chains segment no upload carried has no copy, so its minute stays a gap. If a resync stopped
   part-way on this host, run it again, because that puts the bucket's partition back before or
   after the seal. A ticker-day with no segment left gets no damage page or finding at first.
   `ManifestedFileMissing` and the Sunday scrub name it until the next daemon start marks the
   day and the next compaction seals it, which pages once. A ticker disabled since gets no marker, so a person
   has to clear that day.

No tested procedure reads one back yet, and [#999](https://github.com/l3a0/marketlake/issues/999) owns it. Its
[first comment](https://github.com/l3a0/marketlake/issues/999#issuecomment-6652469966) holds
the untested commands. After about seven days a segment
sits behind a delete marker, so only a listing of versions shows it, and its `sha256` metadata
holds the digest to check the copy against. A day's chains have no live copy. Two facts bound
any attempt by hand.

1. A segment copied back after the day's partition is manifested is deleted as debris, with a
   healthy ping.
2. On a lost volume, a segment copied back after the daemon has started leaves a false gap
   row beside each real minute.

## Changing the bootstrap

Apply any later change to `infra/bootstrap/*.tf` from the laptop first, as in
step 7, then approve its live apply. The live apply needs the VM running, so start it
first if it is stopped, as in [Start a stopped instance](#start-a-stopped-instance). A
started VM gets an hour before it may stop again. Remove the switch, as
[The nightly stop](#the-nightly-stop) says, when the plan and the apply may take longer,
and create it again after. Apply it only from the bootstrap pull
request's branch at its final head, and only when its plan changes nothing that pull
request does not change. Every checkout reads the same backend file in
`~/.config/marketlake/infra/`, so a checkout that predates a merged change plans that
change away, and OpenTofu gives no warning. After the merge, plan the bootstrap from
`main`'s merge commit, as in step 11, and expect no changes.

### When the merge came before the bootstrap apply

A bootstrap pull request can merge before its bootstrap apply, as
[PR #719](https://github.com/l3a0/marketlake/pull/719) did on 2026-10-06. Its
`tofu apply (live)` run then waits for approval in the `infra` environment. Leave that
run waiting when its live change needs a permission the bootstrap change adds. The run
uses the apply role's old permissions, so it applies what the old role allows and fails
on each call it does not. Approved first,
[PR #719](https://github.com/l3a0/marketlake/pull/719)'s run would have created
`aws_iam_role_policy.instance_config_read` and failed at `iam:CreateUser`.

The rule above, to apply from the branch's final head, assumes the apply comes before
the merge. After the merge, apply the bootstrap from the merge commit instead, in this
order.

1. Read the pull request's final head and its merge commit. They are `<branch-head>` and
   `<merge-commit>` below.

   ```bash
   gh pr view "<n>" --repo l3a0/marketlake --json headRefOid,mergeCommit --jq '.headRefOid, .mergeCommit.oid'
   ```

2. Make the worktree at the merge commit, from the main checkout. A merge deletes the
   branch, so fetch the head from the pull request's own ref. When a worktree for this
   pull request already exists, remove it first, as in step 12.

   ```bash
   git fetch origin main "pull/<n>/head"
   ```

   ```bash
   git worktree add --detach "$HOME/marketlake-infra-<n>" "<merge-commit>"
   ```

3. Compare the bootstrap at the two commits. An empty diff means the merge commit carries
   the bootstrap the pull request reviewed. A difference comes from another merge, and the
   plan must still change nothing this pull request does not change.

   ```bash
   git -C "$HOME/marketlake-infra-<n>" diff "<branch-head>" "<merge-commit>" -- infra/bootstrap
   ```

4. Run step 7's `init`, `plan` and `apply` commands, and read the plan before the
   apply. Skip step 7's worktree and head checks, which the steps above replace.
5. Approve the waiting run, as in
   [step 11](#11-merge-approve-and-confirm-nothing-is-left-to-change).

A run approved before the bootstrap apply has failed, and [Recovery](#recovery)
covers what a failed apply leaves behind. Once the bootstrap is applied, start a new run
with step 11's `gh workflow run infra.yml --repo l3a0/marketlake --ref main`, and
approve it as in step 11.

### Reading a statement inserted into a policy

OpenTofu 1.13 shows a statement inserted into an inline policy's `Statement` list as a
change to the statement that held its slot. The statements after it can then show as
changed, removed and added again, though none of them changed. To check such a plan,
collect the old side of every entry shown as changed or removed, and the new side of
every entry shown as changed or added. Match the two sets by `Sid` and compare each
pair. When the only statement without a twin is the new one, the only real change is the
insertion.

A statement inserted just before the last one shows the shortest form of this. The last
statement's slot changes into the new statement, and the last statement is added again
at the end.

[PR #719](https://github.com/l3a0/marketlake/pull/719)'s bootstrap plan read
`Plan: 0 to add, 1 to change, 0 to destroy`. The pull request inserted
`TokenWriterUserWrite` before `Ec2InHomeRegion` in `aws_iam_role_policy.apply`. The plan
showed `Ec2InHomeRegion`'s slot changing into `TokenWriterUserWrite`, with its `Action`,
`Condition`, `Resource` and `Sid` all marked changed, and `Ec2InHomeRegion` added again
at the end, unchanged. Nothing about EC2 changed.

## The config parameters

The hosted VM's `config.yaml` is written at deploy time from SSM Parameter Store, so a VM
can be rebuilt and a secret rotated without logging in to it
([#699](https://github.com/l3a0/marketlake/issues/699)). Five `SecureString` parameters
sit under `/marketlake/config/`, the four secrets and the token. Each one but the token
is the `config.yaml` key it fills, written in kebab case.

1. `/marketlake/config/schwab-api-key`, for `schwab_api_key`.
2. `/marketlake/config/schwab-app-secret`, for `schwab_app_secret`.
3. `/marketlake/config/healthchecks-ping-key`, for `healthchecks_ping_key`.
4. `/marketlake/config/ntfy-topic`, for `ntfy_topic`.
5. `/marketlake/config/schwab-oauth-token`, the contents of `token.json`.

The VM's `backup_target` is not a parameter. It arrives as the instance tag
`marketlake:backup-target`, which `infra/live/vm.tf` sets to `s3://<backup-bucket>/lake`
from the bucket variable OpenTofu already holds, by the owner's decision of 2026-10-07
([#686](https://github.com/l3a0/marketlake/issues/686)). The instance serves its tags
through instance metadata, because `vm.tf` sets `instance_metadata_tags`, and the render
reads the tag there. So no hand step puts the bucket's name, and a bucket change reaches
the VM with the apply that changes the tag in place.

`python -m lake.vm_config render < config/vm.yaml` writes the VM's `config.yaml`. It
joins the four secret parameters and the tag with the tracked `config/vm.yaml`, which
holds the settings that are not secret. The token goes to `token.json` through its own
pull ([#636](https://github.com/l3a0/marketlake/issues/636)). A backup target's tag
the metadata service does not serve gives exit 3, which the first boot retries,
because AWS does not document that a tag given at launch is served from the first
moment of the first boot. The line names both causes. Either the tag is not served
yet, or the instance has no tag or has `instance_metadata_tags` disabled, which the owner fixes in
`vm.tf`. Metadata that does not answer also gives exit 3. Any other HTTP error from
it gives exit 1, and so does a redirect, which the render never follows. A tag value
that is empty, padded or not UTF-8 makes the render refuse with exit 2. The optional
`marketlake:cost-export` tag never fails the render, since any outcome of its lookup
but a clean value only leaves `cost_export` out
([#913](https://github.com/l3a0/marketlake/issues/913)).

The code manages no parameter and names only the path. A parameter resource needs its
value at apply time, so CI would hold every secret, and a data source writes the decrypted
value into the state. So the owner puts each value from the laptop. `marketlake-instance`
reads the path, and neither CI role can. AWS's `AmazonSSMManagedInstanceCore`, which
[#695](https://github.com/l3a0/marketlake/issues/695) attaches, lets the instance role
read every parameter in the account, which holds no other secret. The role
`marketlake-token-writer` can only overwrite the token, and only `marketlake-command` may
assume it ([#737](https://github.com/l3a0/marketlake/issues/737)). The laptop's weekly
re-auth does that when its `config.yaml` sets `token_store: both`
([#636](https://github.com/l3a0/marketlake/issues/636)).

### Create the token writer, in order

Since [#737](https://github.com/l3a0/marketlake/issues/737) the token writer is a role,
and the live apply creates it together with the role `marketlake-backup` and the laptop's
one user, `marketlake-command`, which assumes both. This heading keeps its old name so
that links to it still work. The pull request that added them changed the bootstrap too,
so it follows [Changing the bootstrap](#changing-the-bootstrap).

1. Apply the bootstrap from the laptop, from the pull request's branch at its final head,
   as in step 7. That gives the apply role `iam:CreateUser` and `iam:PutUserPolicy` on
   `marketlake-command`, and `iam:CreateRole` and `iam:PutRolePolicy` on the two roles.
   When the pull request merged first, follow
   [When the merge came before the bootstrap apply](#when-the-merge-came-before-the-bootstrap-apply)
   in place of this step and the next.
2. Merge, then approve the `tofu apply (live)` run, as in
   [step 11](#11-merge-approve-and-confirm-nothing-is-left-to-change), which creates the
   user, the two roles and their policies. That apply's plan summary also showed four
   `forget` rows, one for each old user and its policy, which left the state and kept
   existing in AWS. Since [#741](https://github.com/l3a0/marketlake/issues/741) deleted
   those `removed` blocks, a plan shows none.
   Every approved apply carries everything on `main`, so refuse a run whose plan summary
   shows `aws_instance.vm` or `aws_ebs_volume.lake`. That run would boot the hosted VM
   early. Merge and apply this before the hosted VM's pull request merges, or hold that
   pull request until this apply has run.
3. Wait until [#737](https://github.com/l3a0/marketlake/issues/737)'s code pull request
   has merged and `main` is deployed to the laptop, because no earlier code reads the keys
   below. Then create an access key for `marketlake-command` in the AWS console. The key goes into the
   laptop's `config.yaml` as `command_access_key_id` and `command_secret_access_key`, and
   it stays out of code, so no secret reaches the state.
4. Write each role's ARN into the laptop's `config.yaml`, `marketlake-backup`'s as
   `bucket_role_arn` and `marketlake-token-writer`'s as `token_store_role_arn`. An ARN
   carries the account id, so each command below writes it straight into a copy of the
   file and prints nothing, and the account id reaches no transcript or log. The copy is
   renamed into place at the end, because capture reads `config.yaml` every minute and a
   half-written file would stop it. Make the copy.

   ```bash
   cp -p "$HOME/.config/marketlake/config.yaml" "$HOME/.config/marketlake/config.yaml.new"
   ```

   Add the backup role's ARN.

   ```bash
   A=$(aws iam get-role --role-name marketlake-backup --query Role.Arn --output text --profile marketlake-admin) && printf '\nbucket_role_arn: %s\n' "$A" >> "$HOME/.config/marketlake/config.yaml.new"; unset A
   ```

   Add the token writer's ARN.

   ```bash
   A=$(aws iam get-role --role-name marketlake-token-writer --query Role.Arn --output text --profile marketlake-admin) && printf '\ntoken_store_role_arn: %s\n' "$A" >> "$HOME/.config/marketlake/config.yaml.new"; unset A
   ```

   Each line starts with a newline, because a copy whose last line has none would
   otherwise join the new key to it and stop `config.yaml` from loading. A `get-role` that
   fails appends nothing, so check that both keys landed before going on.

   ```bash
   grep -q '^bucket_role_arn:' "$HOME/.config/marketlake/config.yaml.new" && grep -q '^token_store_role_arn:' "$HOME/.config/marketlake/config.yaml.new" && echo both-present
   ```

   Finish the copy's other settings, which
   [#737](https://github.com/l3a0/marketlake/issues/737)'s step 6 lists, then rename it
   into place only once the check printed `both-present`.

   ```bash
   mv "$HOME/.config/marketlake/config.yaml.new" "$HOME/.config/marketlake/config.yaml"
   ```

Never create the user or either role by hand. The live apply creates them, and its
`CreateUser` or `CreateRole` fails with `EntityAlreadyExists` when one already exists.

A rebuild into a fresh account puts all five values below before its first live apply,
because that apply also creates the VM, and the VM's first boot reads them. The bucket's
name needs no put, because the same apply sets the instance tag that carries it. The puts
need only the admin session. The rebuild creates `marketlake-command`'s key and reads
both ARNs after that live apply.

### Move the laptop onto `marketlake-command`

Before [#737](https://github.com/l3a0/marketlake/issues/737), the laptop's AWS key
belonged to the user `marketlake-backup`, and the user `marketlake-token-writer` never got
one. The move runs once, around the merge of
[#737](https://github.com/l3a0/marketlake/issues/737)'s infra pull request.
[#737](https://github.com/l3a0/marketlake/issues/737)'s body carries every step and its
rollback, and this section carries the commands for three of them.

#### Probe the name rule

Before the bootstrap apply, check that a user and a role may share a name, because the
role `marketlake-backup` arrives while the user `marketlake-backup` still exists. AWS's
documentation is ambiguous here. If they cannot, the live apply's `CreateRole` fails after
the merge, and the roles need new names before merging. The probe creates a user and a
role under one throwaway name, then deletes both. The commands are joined with `;`, so both
deletes run even when a create fails.

Never use a real role name for the probe. A role made by hand makes the live apply's
`CreateRole` fail with `EntityAlreadyExists`, and the apply role may not delete it.

```bash
aws iam create-user --user-name marketlake-name-probe --query User.UserName --output text --profile marketlake-admin; aws iam create-role --role-name marketlake-name-probe --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' --query Role.RoleName --output text --profile marketlake-admin; aws iam delete-role --role-name marketlake-name-probe --profile marketlake-admin; aws iam delete-user --user-name marketlake-name-probe --profile marketlake-admin
```

A `create-role` that prints the new role means the names may be shared. One that fails
with `EntityAlreadyExists` means they may not. Its `delete-role` then fails with
`NoSuchEntity`, which is expected.

#### Look the calls up in CloudTrail

After the laptop's bucket `live-check` and a re-auth have run under the roles, look their
calls up in CloudTrail's event history, allowing about 5 minutes for delivery. Event
history records management calls only, so it shows each `AssumeRole`,
`GetBucketVersioning` and `PutParameter`, and never an object read or write. The command
prints each event's time, its name, the caller's ARN with its account prefix stripped, and
for an `AssumeRole` the session name. It never prints `roleArn`, which carries the account
id. It sets a start time rather than a result limit, because a limit turns off the CLI's
paging, and the instance profile's own `AssumeRole` events could fill the one page.

```bash
for e in AssumeRole GetBucketVersioning PutParameter; do aws cloudtrail lookup-events --region us-east-1 --profile marketlake-admin --lookup-attributes "AttributeKey=EventName,AttributeValue=$e" --start-time "<switch-time>" --output json | jq -r '.Events[].CloudTrailEvent | fromjson | [.eventTime, .eventName, ((.userIdentity.arn // "-") | sub("^arn:aws:[a-z]+::[0-9]+:"; "")), (.requestParameters.roleSessionName? // "-")] | @tsv'; done
```

The calls to look for are these three.

1. `AssumeRole` by `user/marketlake-command`, once with the session name
   `marketlake-bucket` and once with `marketlake-token-put`.
2. `GetBucketVersioning` by `assumed-role/marketlake-backup/marketlake-bucket`.
3. `PutParameter` by `assumed-role/marketlake-token-writer/marketlake-token-put`.

The bucket's session is assumed through STS in the bucket client's region, and S3 records
its calls in the bucket's region. When `bucket_region` is not `us-east-1`, run the command
again with `--region` set to it, to find the `AssumeRole` for `marketlake-bucket` and the
`GetBucketVersioning`.

#### Retire the old users

Delete the old users only once three things hold.

1. The bucket check and the re-auth above both passed.
2. A nightly upload has run under the role, if the laptop's backup target is the bucket by
   then.
3. `marketlake-backup`'s key was last used before its last copy was removed, and a
   nightly cycle has passed since, by the check below.

CloudTrail's event history never shows an object call, so the key's last use is the only
record that the nightly job, and the copy of the key that
[#686](https://github.com/l3a0/marketlake/issues/686) put on the measurement VM, have
stopped using it. First remove the `bucket_*` key values from the laptop's `config.yaml`
and from the measurement VM, or terminate that VM.

Read the old key's id. It is `<backup-key-id>` below.

```bash
aws iam list-access-keys --user-name marketlake-backup --profile marketlake-admin
```

Read when it was last used. Go on only when `LastUsedDate` is earlier than the removal of
the key's last copy, from the laptop or the measurement VM, and a nightly cycle has passed
since that removal. A use after the switch but before the removal does not block the
gate.

```bash
aws iam get-access-key-last-used --access-key-id "<backup-key-id>" --profile marketlake-admin
```

Delete the key.

```bash
aws iam delete-access-key --user-name marketlake-backup --access-key-id "<backup-key-id>" --profile marketlake-admin
```

List the user's inline policies. The one name it prints is `<policy-name>`.

```bash
aws iam list-user-policies --user-name marketlake-backup --profile marketlake-admin
```

```bash
aws iam delete-user-policy --user-name marketlake-backup --policy-name "<policy-name>" --profile marketlake-admin
```

`delete-user` fails with `DeleteConflict` while the user keeps an access key, a policy, a
group, a console password or an MFA device. The first four commands below should each
print an empty list, and the fifth should fail with `NoSuchEntity`, which means the user
has no console password.

```bash
aws iam list-access-keys --user-name marketlake-backup --profile marketlake-admin
aws iam list-attached-user-policies --user-name marketlake-backup --profile marketlake-admin
aws iam list-groups-for-user --user-name marketlake-backup --profile marketlake-admin
aws iam list-mfa-devices --user-name marketlake-backup --profile marketlake-admin
aws iam get-login-profile --user-name marketlake-backup --profile marketlake-admin
```

```bash
aws iam delete-user --user-name marketlake-backup --profile marketlake-admin
```

The user `marketlake-token-writer` holds no key, and its one policy is
`put-schwab-oauth-token`.

```bash
aws iam delete-user-policy --user-name marketlake-token-writer --policy-name put-schwab-oauth-token --profile marketlake-admin
```

Run the same five checks for it.

```bash
aws iam list-access-keys --user-name marketlake-token-writer --profile marketlake-admin
aws iam list-attached-user-policies --user-name marketlake-token-writer --profile marketlake-admin
aws iam list-groups-for-user --user-name marketlake-token-writer --profile marketlake-admin
aws iam list-mfa-devices --user-name marketlake-token-writer --profile marketlake-admin
aws iam get-login-profile --user-name marketlake-token-writer --profile marketlake-admin
```

```bash
aws iam delete-user --user-name marketlake-token-writer --profile marketlake-admin
```

The IAM console's delete of a user is the alternative to these commands. It removes the
user's keys, policies and other attachments before the user itself. It still waits for
the `get-access-key-last-used` check above.

### Put the values

Every command below passes `--profile marketlake-admin` and `--region us-east-1`. The CI
roles' Deny and the VM's read both name that region, so a parameter put anywhere else is
readable by the plan role and out of the VM's reach. Each passes `--tier Standard`,
because a parameter once put as Advanced never moves back to Standard, and
[#636](https://github.com/l3a0/marketlake/issues/636)'s re-auth puts the token as
Standard, so its puts would then fail. Each also passes `--overwrite`, so a re-run
replaces the value instead of failing with `ParameterAlreadyExists`.

Each of the four secrets is read from the keyboard into a variable.
A value typed on the command line lands in shell history. A value kept in a file picks up
the editor's trailing newline, and the put stores that newline as part of the secret.
`read -rs` echoes nothing and writes nothing to disk, and `unset` drops the value after
the put. The value is piped into the put and read from `file:///dev/stdin`, so it never
appears in any command's arguments. `ps` shows every argument of a running command, and on
macOS it shows them across users. `printf '%s'` adds no newline. Passing `--value "$V"`
would also fail with `expected one argument` for a value that starts with `-`, and would
read a value that starts with `file://` as a path. Each command prints a prompt. Paste the
value and press Enter. The prompt comes from `printf`, because zsh's `read -p` means a
coprocess and leaves the variable empty. The variable lives in one command line, because a
command run through Claude Code's `!` prefix may start a fresh shell.

```bash
printf 'Schwab API key: '; read -rs V && echo && printf '%s' "$V" | aws ssm put-parameter --name /marketlake/config/schwab-api-key --value file:///dev/stdin --type SecureString --tier Standard --overwrite --profile marketlake-admin --region us-east-1; unset V
```

```bash
printf 'Schwab app secret: '; read -rs V && echo && printf '%s' "$V" | aws ssm put-parameter --name /marketlake/config/schwab-app-secret --value file:///dev/stdin --type SecureString --tier Standard --overwrite --profile marketlake-admin --region us-east-1; unset V
```

```bash
printf 'Healthchecks ping key: '; read -rs V && echo && printf '%s' "$V" | aws ssm put-parameter --name /marketlake/config/healthchecks-ping-key --value file:///dev/stdin --type SecureString --tier Standard --overwrite --profile marketlake-admin --region us-east-1; unset V
```

```bash
printf 'ntfy topic: '; read -rs V && echo && printf '%s' "$V" | aws ssm put-parameter --name /marketlake/config/ntfy-topic --value file:///dev/stdin --type SecureString --tier Standard --overwrite --profile marketlake-admin --region us-east-1; unset V
```

The backup target has no put. The instance tag in
[The config parameters](#the-config-parameters) carries it.

The token comes from its file, which `src/lake/reauth.py`'s `write_token` writes with no
trailing newline. Skip this put when
[#636](https://github.com/l3a0/marketlake/issues/636)'s re-auth has already written the
token.

```bash
aws ssm put-parameter --name /marketlake/config/schwab-oauth-token --value "file://$HOME/.config/marketlake/token.json" --type SecureString --tier Standard --overwrite --profile marketlake-admin --region us-east-1
```

Optionally, check that all five landed. The listing shows each parameter's name, type
and tier, and never a value.

```bash
aws ssm describe-parameters --profile marketlake-admin --region us-east-1 --parameter-filters "Key=Path,Values=/marketlake/config"
```

### Recover from a leaked `marketlake-command` key

The laptop's one key reaches both roles, so a leaked key can write the token and read
objects in the bucket. It can also read every old version, since
`marketlake-backup` holds `s3:GetObjectVersion` and `s3:ListBucketVersions`
([#838](https://github.com/l3a0/marketlake/issues/838)). It cannot overwrite an object,
because step 8 of [#638](https://github.com/l3a0/marketlake/issues/638)'s cutover dropped
the role's `s3:PutObject`. If the laptop becomes the primary again, the role holds that
action again, and versioning then keeps the copy each overwrite replaced, so the bucket's
recovery is the version recovery by hand that `README.md` describes. The token needs more. A put can
change more than the value. It can move the parameter to the
Advanced tier, attach a parameter policy, set an allowed pattern, or store a forged token
that the VM's pull accepts. So recovery deletes the parameter whatever its listing shows,
and a fresh re-auth puts the real token back.

1. Deactivate the key for `marketlake-command` in the AWS console. Deactivating stops the
   key itself and nothing it already minted. A role session issued before it keeps working
   for up to an hour, the roles' session limit. A session token from `sts:GetSessionToken`,
   which needs no permission to mint, lasts up to 36 hours and can still assume both roles.
2. Revoke what the key already minted, in the admin session. Deny the user every request
   signed with a token issued before now. A request signed with an access key carries no
   token issue time, so the new key in step 3 is unaffected.

   ```bash
   aws iam put-user-policy --user-name marketlake-command --policy-name revoke-older-sessions --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Deny\",\"Action\":\"*\",\"Resource\":\"*\",\"Condition\":{\"DateLessThan\":{\"aws:TokenIssueTime\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}}}]}" --profile marketlake-admin
   ```

   Then, on each of the roles `marketlake-backup` and `marketlake-token-writer`, open the
   console's **Revoke sessions** tab and revoke active sessions, which denies every role
   session issued before then. Neither policy is one the live apply manages, so the apply
   leaves both alone. Delete `revoke-older-sessions` from the user after 36 hours.
3. Create a new access key for the same user, and put it in the laptop's `config.yaml` as
   `command_access_key_id` and `command_secret_access_key`.
4. Delete the parameter.

   ```bash
   aws ssm delete-parameter --name /marketlake/config/schwab-oauth-token --profile marketlake-admin --region us-east-1
   ```

5. Run the weekly re-auth, the rendered `reauth.sh`, which creates the parameter again as
   a Standard `SecureString`. While the laptop's `config.yaml` leaves `token_store` absent
   or `file`, the re-auth puts nothing, so put the token again with the `file://` command
   above instead.
6. Delete the deactivated key in the console. A user holds at most two access keys, and a
   deactivated key counts toward the two.

Step 4 mints a new token rather than putting the laptop's existing `token.json` again. A
forged token can carry a later mint time than that file, and the VM's pull never writes
an older mint over a newer one. The guard against a forged token belongs to
[#636](https://github.com/l3a0/marketlake/issues/636)'s pull, which refuses a mint time
more than an hour past its own clock. So if capture has not recovered, re-auth once more
after that hour.

## The hosted VM

The VM that captures for the hosted deployment is code in `infra/live/vm.tf`
([#686](https://github.com/l3a0/marketlake/issues/686)), so a rebuild after a dead VM, a
resize or a restore is one reviewed apply. cloud-init, the tool that runs an instance's
first-boot script, takes each new VM from nothing to a running daemon with no login. This
section holds what the code cannot do: the owner's steps before the first apply, and the
hand steps after one. The design's "Infrastructure, defined" carries the reasoning.

Every `aws` command below runs in an admin session, as in
[step 2](#2-open-an-admin-session-under-a-named-profile), and passes
`--profile marketlake-admin` and `--region us-east-1`. Commands shown as run on the VM
run in an SSH session as `ubuntu`, Ubuntu's default account, which owns the checkout and
runs the daemon.

### The owner's steps, in order

1. **Check the five parameters.** The four secrets and the token each sit in their
   `SecureString` parameter, with the commands in [Put the values](#put-the-values). The
   VM's render refuses to write `config.yaml` while a secret is missing. The bucket's name
   needs no put, because the apply sets the `marketlake:backup-target` tag that carries
   it. In a rebuild into a fresh account, every parameter goes in before the first live
   apply, as [Create the token writer, in order](#create-the-token-writer-in-order) says.
2. **Make the token's weekly put work before the first boot.** Done on 2026-10-07. The
   owner put `/marketlake/config/schwab-oauth-token` at version 1 on 2026-10-06.
   [#737](https://github.com/l3a0/marketlake/issues/737)'s pull requests,
   [PR #743](https://github.com/l3a0/marketlake/pull/743) and
   [PR #744](https://github.com/l3a0/marketlake/pull/744), merged on 2026-10-07, and
   [PR #743](https://github.com/l3a0/marketlake/pull/743)'s live apply ran the same day.
   The laptop then moved onto `marketlake-command`, with `bucket_credentials:
   assume_role` and `token_store: both` in its `config.yaml`, and its re-auth put version
   2 of the token through the role `marketlake-token-writer`. So the weekly put reaches
   the parameter with no key for a token writer user. What remains of
   [#737](https://github.com/l3a0/marketlake/issues/737) is its step 8, deleting the old
   users once their keys go idle, which the VM does not wait on. The VM only pulls the
   token, through its instance role, so
   [#737](https://github.com/l3a0/marketlake/issues/737) changes nothing on the VM.

   The order of the merges matters.
   [#737](https://github.com/l3a0/marketlake/issues/737)'s infra pull request,
   [PR #743](https://github.com/l3a0/marketlake/pull/743), merged on 2026-10-07, and its
   apply ran the same day, so the rule that it run before
   [PR #742](https://github.com/l3a0/marketlake/pull/742) merges already holds. An
   approved `infra` apply carries all of `main`, so once
   [PR #742](https://github.com/l3a0/marketlake/pull/742) is on `main`, any approved
   apply, [#737](https://github.com/l3a0/marketlake/issues/737)'s included, creates the
   VM and starts its first boot.
3. **Set the two CI inputs before the VM's pull request is planned.** The owner set the
   `OWNER_SSH_CIDR` secret and the `SSH_PUBLIC_KEY` variable on 2026-10-07, the variable
   from the existing `~/.ssh/marketlake_vm.pub`. A rebuild sets them with the commands
   in [step 9](#9-set-the-secrets-and-the-variables). Until both are set, the pull
   request's `plan` job refuses, and its red result waits on the owner, since `plan` is
   not a required check. A merge with either one unset applies nothing, because the
   `apply` job's refusal exits before `init`. Re-running that apply after both are set
   applies. CI reads only the secret and the variable, so nothing else is needed before
   the first apply.
4. **Check the account.** The account needs a default VPC with a default subnet in
   `us-east-1c`, and no key pair or security group named `marketlake-vm`.
   [The duplicate-name check](#the-duplicate-name-check) covers the names. This command
   prints the default subnet's id, and prints nothing when the account has no default
   VPC or no default subnet in that zone.

   ```bash
   aws ec2 describe-subnets --filters Name=default-for-az,Values=true Name=availability-zone,Values=us-east-1c --query 'Subnets[].SubnetId' --output text --profile marketlake-admin --region us-east-1
   ```

   Without a default VPC, the pull request's plan fails at the `data "aws_vpc"` lookup,
   before anything is created. The zone is a literal in the code. On
   2026-11-25 `aws ec2 describe-instance-type-offerings` listed `t4g.small`, `t4g.medium`,
   `t4g.large` and `m7g.medium` there.

   The image lookup in `infra/live/vm.tf` names Ubuntu's images by a pattern. On
   2026-10-07 this command printed `ubuntu-noble-24.04-arm64-server-20261004`, so the
   pattern finds an image. Run it again before a later apply if Canonical's naming may
   have changed. The command prints the newest matching image's name.

   ```bash
   aws ec2 describe-images --owners 099720109477 --filters Name=name,Values='ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-arm64-server-*' --query 'sort_by(Images,&CreationDate)[-1].Name' --output text --profile marketlake-admin --region us-east-1
   ```

   `None`, or an error, means the pattern matches no image. Then the plan fails at the
   `data "aws_ami"` lookup, and the pattern in `vm.tf` needs a reviewed fix.
5. **Approve the apply on the evening before
   [#638](https://github.com/l3a0/marketlake/issues/638)'s shadow day**, outside
   [the approval window](#replace-the-instance-and-the-approval-window). Two things set
   that time.
   1. The VM captures from its first boot. The owner's waiver on
      [#638](https://github.com/l3a0/marketlake/issues/638) accepts the chain windows the
      laptop loses to Schwab's rate limit while both hosts capture, about 27 a session,
      for the shadow day only. Every earlier session the VM runs costs the laptop the
      same.
   2. The VM runs the commit it cloned at first boot, and nothing pulls new code onto it
      until a deploy runs, as [Deploy a commit](#deploy-a-commit) says. So the apply
      follows the merges of the two blockers of
      [#638](https://github.com/l3a0/marketlake/issues/638) that change code the VM runs:
      [#702](https://github.com/l3a0/marketlake/issues/702), and
      [#669](https://github.com/l3a0/marketlake/issues/669)'s
      [PR #731](https://github.com/l3a0/marketlake/pull/731). Both have merged:
      [PR #731](https://github.com/l3a0/marketlake/pull/731) on 2026-10-07, and
      [#702](https://github.com/l3a0/marketlake/issues/702)'s code in
      [PR #750](https://github.com/l3a0/marketlake/pull/750) and
      [PR #751](https://github.com/l3a0/marketlake/pull/751) the same day. With
      [#702](https://github.com/l3a0/marketlake/issues/702) on the VM from its first boot,
      the VM pulls each weekly token on its own. A merge after the apply reaches the VM
      only through a deploy, as [Deploy a commit](#deploy-a-commit) describes.

   Whether the VM keeps capturing between the shadow day and the cutover is
   [#638](https://github.com/l3a0/marketlake/issues/638)'s call.
6. **Terminate `marketlake-measure` once the new VM runs.** The owner installed it by
   hand, and the code does not import it.

A home address that changes locks SSH out until an approved apply updates the rule. Set
the secret again with step 9's command, update the line in `live.tfvars`, start a manual
run with `gh workflow run infra.yml --repo l3a0/marketlake --ref main`, and approve it
outside the window.

### Create the VM

The approved apply of the VM's pull request creates the VM. The pull request's plan
summary shows these six creates, and no destroy or replace. The owner confirmed the table
on 2026-10-07 in the step summary of the pull request's plan at `fcd37f9`, the first plan
to run past the check for empty inputs. The count comes from the code: the five
resources in `vm.tf`, and the read half from the instance role's split. The
`marketlake:backup-target` tag is an argument of `aws_instance.vm`, so it adds no
resource.

**Table:** Expected addresses and actions when creating the VM

| Address | Action |
| --- | --- |
| `aws_ebs_volume.lake` | create |
| `aws_iam_role_policy.instance_s3_read` | create |
| `aws_instance.vm` | create |
| `aws_key_pair.vm` | create |
| `aws_security_group.vm` | create |
| `aws_volume_attachment.lake` | create |

The read half of the instance role's S3 policy is the one IAM change. The write half,
`s3:PutObject` alone, stayed off until
[#638](https://github.com/l3a0/marketlake/issues/638)'s cutover turned it on on 2026-10-08.

At first boot, cloud-init runs the shim that `infra/live/user-data.sh.tftpl` renders. A
shim here is a short script whose only job is to hand over to the tracked bootstrap. It
is the instance's `user_data`, and it carries nothing secret, because anyone who can
describe the instance can read it. The boot takes two steps.

1. The shim writes the owner and the lake volume's id to
   `/etc/marketlake/bootstrap.conf`, clones `main` into `~/marketlake` as the owner, with
   up to 10 attempts 30 seconds apart, and runs `deploy/vm-bootstrap.sh`.
2. The bootstrap mounts the lake volume at `/srv/marketlake`, formatting it only when
   `blkid` finds no filesystem and no ext4 superblock sits where the bootstrap's own
   `mkfs` puts one. It writes the volume's `/etc/fstab` line, and stops when it
   cannot read the old file or when the new one would hold no entry for `/`. It makes a
   1 GiB swap file at `/swapfile` and turns it on, and a failure anywhere in that step
   prints one line and the boot carries on. It installs the `uv` version `.tool-versions` pins, with a download that `curl` retries up to 5
   times on any error. Then it syncs the environment with
   `deploy/linux-install.sh --sync-only`, which starts nothing. From that environment it
   renders `config.yaml` from `config/vm.yaml`, the parameters and the tag, pulls the
   token, and applies the roster. It takes the install lock around each attempt of
   these steps and releases it during the 20 seconds it waits before a retry. One
   attempt against an SSM endpoint that hangs holds the lock about 160 seconds, four
   botocore attempts of up to 40 seconds each, well under the 600 seconds another
   install waits for it. A metadata read cannot hang that long, because each request
   to the metadata service times out after a second. Last, it runs
   `deploy/linux-install.sh` again without the flag, which installs and starts the
   units, so the residents start with their config already in place. That install runs
   even when the swap step or a config step failed.

Each line the bootstrap prints starts `vm-bootstrap:`, and a run that finished prints
`vm-bootstrap: done` last. A failed first boot shows in `/var/log/cloud-init-output.log`
and the journal, not in healthchecks. A VM runs as the `role` that `config/vm.yaml` names.
As `primary`, which it has been since [#638](https://github.com/l3a0/marketlake/issues/638)'s
cutover, its pings reach healthchecks. As `shadow`, they go to its own `journal/outbox/`
instead.

Read the first boot on the apply's evening. Find the address as in
[Find the VM's address](#find-the-vms-address), then open a session from the laptop.

```bash
ssh -i ~/.ssh/marketlake_vm ubuntu@"<vm-address>"
```

On the VM, cloud-init's summary says `status: done` for a boot whose script exited 0.

```bash
cloud-init status --long
```

Each step prints lines that start with its own name, and a step that refuses says why
on one of them. The bootstrap's lines start `vm-bootstrap:`, and each install's lines start
`linux-install:`. The config steps print `vm_config:`, `token_store:` and `roster:`
lines. Inside the last install, the render of the units prints `render:` lines and the
rendered `install.sh` prints `install.sh:` lines. This search shows every one of them.

```bash
grep -E '^(vm-bootstrap|linux-install|render|install\.sh|vm_config|token_store|roster): ' /var/log/cloud-init-output.log
```

The rendered `install.sh` also prints lines that carry no step's name. Before each
command it runs, it prints the command on a line that starts `+`, and it closes by
reading back each resident's state on indented lines such as `  ActiveState=active`.
The search above leaves those out, so print the log from the line that starts the last
install to the end. That shows the last install whole, its read-back included, and the
bootstrap's closing line.

```bash
sed -n '/^vm-bootstrap: installing and starting the units/,$p' /var/log/cloud-init-output.log
```

These reads assume `config/vm.yaml` says `role: shadow`, as it did for the first boots in
[#686](https://github.com/l3a0/marketlake/issues/686). Since
[#638](https://github.com/l3a0/marketlake/issues/638)'s cutover it says `primary`. A primary
on an empty lake refuses its roster, and its daemon exits 2 at start, so a VM built from
scratch as primary needs [Restore the lake](#restore-the-lake) before these reads mean
anything.

The daemon prints its role at every start, so its journal should hold `daemon: role=` and
the role `config/vm.yaml` names.

```bash
TZ=America/New_York journalctl -u com.marketlake.daemon | grep 'role='
```

The daemon writes `journal/metadata.json` every idle minute, so its time should move
between two runs a minute apart.

```bash
stat -c %y /srv/marketlake/journal/metadata.json
```

The root volume is 16 GiB, which `df -h` reported as 15G. On 2026-10-09, two days after the
first boot, 2.9G of it was used. `uv`'s cache held 391M and the venv 28M of that.

```bash
df -h /
```

```bash
du -sh ~/.cache/uv ~/marketlake/.venv
```

The token file lives on the root volume too, so a full or broken root volume fails the
token's write each time the access token is refreshed, about every 25 minutes. Capture
goes on, because the daemon keeps the refreshed token in memory and retries the write on
every cycle ([#860](https://github.com/l3a0/marketlake/issues/860)). If Schwab ever rotated
the refresh token on a refresh, which it did not when measured, the refreshing request
would still fail about every 25 minutes, with a line saying the refresh token rotated. The daemon prints one
line when that starts, naming the errno and the path, and another when the file catches
up. A full disk may keep the first line from being stored at all, so search for both.

```bash
TZ=America/New_York journalctl -u com.marketlake.daemon | grep 'token file'
```

The errno says what to repair. `ENOSPC` means free space on `/`, and `EROFS` or `EIO`
mean the filesystem needs repair. Hold deploys and restarts until the recovery line
prints. That line says the token file now holds a token at least as new as the
process's. A restart drops the token the daemon holds, so it starts again from the stale
file. That costs one refresh, or a re-auth after a line saying the refresh token rotated.
A session can approve a deploy, so add the stop entry that `CLAUDE.md`'s "Deployment
approvals" names for as long as the hold lasts.

At the next open, data segments appear under `/srv/marketlake`. A shadow's pings land as
lines in the outbox under `/srv/marketlake/journal/outbox/`, and a primary's reach
healthchecks instead. The build plan lists both reads as a
live check, beside the replacement in
[Replace the instance](#replace-the-instance-and-the-approval-window), which runs on the
same evening as the first boot.

### Rerun the bootstrap

`deploy/vm-bootstrap.sh` can run again at any time, as root, over SSH. Each step skips
work that is already done, so a second run under the same conditions changes nothing.
Start the VM first if it is stopped, as in
[Start a stopped instance](#start-a-stopped-instance), and remove the switch that lets it
stop, as [The nightly stop](#the-nightly-stop) says. Create the switch again once the run
has ended.

```bash
sudo ~/marketlake/deploy/vm-bootstrap.sh
```

Each failure prints one line naming the step, and the exit code says how the run ended.

1. Exit 0 means every step passed.
2. Exit 2 means the bootstrap itself refused, which happens only before the first
   install, such as on a bad `bootstrap.conf` or an `/etc/fstab` with no entry for `/`.
   It also refuses three states of the lake volume, and formats nothing in any of them.
   1. The volume holds something other than ext4.
   2. A read of 4 KiB block 0 or 32768 failed or came back short.
   3. `blkid` finds no filesystem, but an ext4 superblock sits in block 0 or 32768. The
      line prints a read-only `e2fsck -n` command, and
      [When the lake volume holds an unreadable ext4](#when-the-lake-volume-holds-an-unreadable-ext4)
      says what to do.
3. Exit 1 covers every failure of a disk step or an install. A disk step that fails
   stops the run at once, and so does the first install, the one that syncs the
   environment, even when it refused with its own exit 2. The last install, the one that starts the units, runs whatever the
   swap step and the config steps returned. When it fails, its line says whether a rerun
   installs and starts the units, and the run ends with exit 1.
4. Exit 4 means the last install installed and started the units, but the swap step, a
   render, a token pull or a roster apply failed, even when the step itself refused with
   its own exit 2. Each of those skips only the steps that need it, and
   [When the swap step fails](#when-the-swap-step-fails) covers the first. A deploy reads
   exit 4 as units in place, so it still restarts the daemon when a restart is owed, and
   it writes no record of the deploy until a run passes every step.

So read every line, not only the last.

Three things call for a rerun.

1. **A parameter or the tag was missing at first boot.** A missing parameter makes
   the render refuse, and a missing tag makes it exit 3 on all six attempts. Either
   way the bootstrap ended with exit 4, and the daemon restarts every ten seconds
   without a `config.yaml`. Put a missing parameter, or fix a missing tag in
   `infra/live/vm.tf` through an approved apply, as the render's line says. Then rerun.
2. **Code merged after the apply.** A merge reaches the VM through
   [Deploy from CI](#deploy-from-ci) once its run is approved, or by hand, as
   [Deploy a commit](#deploy-a-commit) says. The deploy runs the bootstrap and restarts
   the daemon when it is owed, because the install restarts nothing. Timers start fresh
   processes and pick up new code by themselves.

3. **A larger lake volume.** Raise `lake_volume_gib` in a reviewed pull request. The
   apply grows the volume in place, and nothing grows the ext4 filesystem on it until the
   bootstrap's `resize2fs` runs. So rerun the bootstrap after the apply, then check the
   size.

   ```bash
   df -h /srv/marketlake
   ```

   `resize2fs` prints `Nothing to do!` while the kernel still sees the old size, so a
   size that has not changed means rerun a minute later. AWS cannot shrink a volume, so
   the size only grows.

   When the volume filled before it grew, the daemon may have lost minutes it fetched.
   Each segment the disk refused printed one line to journald, which lives on the root
   volume, and the line says whether a gap row landed for it
   ([#769](https://github.com/l3a0/marketlake/issues/769)). Find them this way.

   ```bash
   TZ=America/New_York journalctl -u com.marketlake.daemon | grep 'segment write failed'
   ```

   A gap row that did not land with a `FileExistsError` found a file already at the
   path. That is usually a segment whose rows were durable and whose end-of-stream
   marker failed, so its minute is captured and needs nothing. Any other minute whose
   gap row did not land is recorded only by a restart, which marks it `daemon_dead`,
   and only before compaction next seals that day. The bootstrap's install restarts
   nothing, so restart the daemon once the volume has grown.

   ```bash
   sudo ~/.local/state/marketlake/systemd/restart.sh daemon
   ```

**When the clone failed.** A clone that fails all 10 attempts leaves no bootstrap on
disk, so nothing ran. `cloud-init status --long` reports the boot as an error, and the
log's last line says the clone failed. The shim wrote `bootstrap.conf` before the clone,
so clone by hand as the owner, then run the bootstrap.

```bash
git clone --branch main https://github.com/l3a0/marketlake.git ~/marketlake
```

```bash
sudo ~/marketlake/deploy/vm-bootstrap.sh
```

A clone cut off partway can leave `~/marketlake` with no valid `HEAD`, and then the
clone refuses because the directory exists. When
`git -C ~/marketlake rev-parse --verify HEAD` fails, delete `~/marketlake` and clone
again.

#### When the lake volume holds an unreadable ext4

The bootstrap refuses with exit 2 when `blkid` finds no filesystem on the lake volume but
the ext4 magic sits in 4 KiB block 0 or 32768. The refusal names the block and the
device. Three things leave a volume that way.

1. A lake whose primary superblock is damaged.
2. An earlier `mkfs` that was interrupted after it wrote the backup superblocks.
   `ext2fs_flush` writes the backups before the primary.
3. A chance match in a fresh volume's random content, about once in 32,768 volumes.

Never run `mkfs.ext4` on this volume, because it erases the volume. The first two
causes hold an ext4 that `e2fsck` can repair. Check the volume read-only first. `-n`
opens it read-only and answers no to every question.

```bash
sudo e2fsck -n <dev>
```

When the primary superblock has a bad magic, fails its checksum or is corrupt, `e2fsck`
looks for group 1's backup on its own and prints `Superblock invalid, trying backup
blocks...`. It skips that search when the primary fails in other ways, such as a
revision too high to read. So read the backup directly as well.

```bash
sudo e2fsck -n -b 32768 -B 4096 <dev>
```

1. **Either check finds a filesystem.** It runs its passes, starting with
   `Pass 1: Checking inodes, blocks, and sizes`, and lists what it would fix. The volume
   holds ext4, a damaged lake or an interrupted `mkfs`. Repair the primary from group 1's
   backup, then rerun the bootstrap.

   ```bash
   sudo e2fsck -b 32768 -B 4096 <dev>
   ```

2. **Both checks find none.** Each prints that the superblock could not be read or does
   not describe a valid ext2/ext3/ext4 filesystem. The bytes the guard matched describe no
   ext4 that `e2fsck` can open, which on a fresh volume is the chance match. Only then
   clear the block the refusal named, then rerun the bootstrap. This writes 4 KiB of zeros
   to the volume. If the volume is known to have held a lake, stop and investigate
   instead.

   ```bash
   sudo dd if=/dev/zero of=<dev> bs=4096 seek=<block> count=1 conv=fsync
   ```

### See how much swap the VM uses

The bootstrap gives the VM a 1 GiB swap file at `/swapfile`, so a shortage of memory slows
a job rather than the kernel killing it. Past what memory and swap hold together, which
`free -m` prints, the kernel kills again. Do not run the sweep by hand during a session,
because a job that pages then could delay capture cycles, and that delay is unmeasured.

Read the swap's use on the VM.

```bash
swapon --show
free -m
vmstat 1 5
```

`swapon --show` lists the file and how much of it is in use. In `vmstat`, the `si` and
`so` columns count what moves in from swap and out to it each second, and both read 0
while nothing moves pages. A little swap in use with those columns at 0 means the
pages sit idle. Swap in use is not a shortage by itself, as the design's paragraph "The VM is
a `t4g.medium`" says. A kernel kill is, and the kernel log keeps it after a stop. Read it
across boots, because `journalctl -k` reads only the current boot:

```bash
journalctl _TRANSPORT=kernel --since "30 days ago" | grep -i 'out of memory: killed'
```

No line means no kill in the boots `journalctl --list-boots` shows, since a replacement
discards the older ones. The reads above show only the present, and the nightly stop empties swap, so a
morning reading says nothing about the evening before.

The design's paragraph "The VM is a `t4g.medium`", in its
[Deployment section](../docs/design.md#deployment-laptop-now-dedicated-later), holds the
readings behind that size, and the proposal for when to move to a `t4g.large` follows it.

After a rollout or a replacement, once the VM has been through a nightly stop and start,
run these three reads. The first lists the file, the second prints 1, and the third prints
the file's one line.

```bash
swapon --show
sysctl -n vm.swappiness
grep swapfile /etc/fstab
```

The `eod-sweep` check pages when no ping came by about 19:00. One cause is the unit still
active, paging. `systemctl is-active com.marketlake.eod-sweep.service` prints `activating`
for the whole run of a oneshot job, and the `si` and `so` columns read above 0. Then the
sweep is slow rather than dead, so let it finish. `inactive` or `failed` means it ended. Do
not start a second sweep on a VM short of memory while it reads `activating`.

#### When the swap step fails

The bootstrap prints `the swap step failed:` and the reason, carries on, and ends on exit 4
once the units are installed. A deploy then ends `with a failed step in deploy.log`, or
`not restarted`, whose log holds the line. A first boot's output goes to
`/var/log/cloud-init-output.log`. Capture runs without swap, but the next sweep can run out
of memory as it did in [#1006](https://github.com/l3a0/marketlake/issues/1006). Fix this
before the next 18:30 sweep, outside a session, with a hand rerun, as
[Rerun the bootstrap](#rerun-the-bootstrap) says. On a session day's afternoon a deploy
cannot help, because the window refuses it until 18:45. Only the owner can
[override the window](#override-the-deploy-window).

A deploy that restarts the daemon after a swap failure leaves the record absent, and a hand
rerun does not clear that, so each deploy restarts the daemon until one passes every step
and writes the record. A deploy with no restart owed keeps the record it found.

When the line says `swapon failed on /swapfile`, read `swapon`'s own error, just above that
line in `deploy.log` or on the screen. After a first boot, find it with this command.

```bash
grep -n '^swapon:' /var/log/cloud-init-output.log
```

Remove the file only when the error names the swap header or signature, because the
bootstrap never rebuilds a file at that name. The next run then makes a new one.

```bash
sudo rm /swapfile
```

When the line says `/swapfile is not a regular file`, something else stands at the path.
Read what it is with `ls -ld /swapfile` before removing it.

When the line says `daemon-reload failed after writing /etc/fstab`, the swap line is on disk
and carries `nofail`, and swap is on. The last install reloads systemd, so swap needs nothing
more. Any other line about the fstab leaves the file as it was, and swap stays on until the
VM next stops, so a later start has no swap until a rerun adds the line.

### Turn the swap off

Run this outside a session, with memory free. `swapoff` moves every page back into memory,
and under a shortage that can trigger the kernel's kill. So first check that `free -m` shows
more `available` memory than `used` swap, and that no job is running.

Run `swapoff` alone, and stop if it errors, unless swap was never on.

```bash
sudo swapoff /swapfile
```

Then paste the other lines, in this order.

```bash
sudo sed -i '\#^/swapfile #d' /etc/fstab
sudo rm /etc/sysctl.d/60-marketlake-swap.conf
sudo sysctl vm.swappiness=60
sudo rm /swapfile
sudo systemctl daemon-reload
```

The next deploy restores all of it, until a commit drops the step. A rollback leaves swap
on, which is harmless.

### Deploy a commit

A merge to `main` reaches the VM only through a deploy, and a deploy at the wrong moment
loses captured minutes for good. `deploy/vm-deploy.sh` moves the checkout forward to one
commit on `main`, runs the bootstrap, and restarts the daemon only when that is owed and
safe ([#676](https://github.com/l3a0/marketlake/issues/676)).

Start the VM by hand first if it is stopped, as
[Start a stopped instance](#start-a-stopped-instance) says. The stop then leaves it up for
the deploy, because [The nightly stop](#the-nightly-stop)'s check 6 refuses while the
deploy's unit runs or holds the deploy lock.

A green deploy that turns out wrong is undone by a revert pull request and a forward
deploy, because the script refuses a commit behind the checkout's `HEAD`. The window
refuses that deploy from 06:30 to 18:45 ET on a weekday, and an override from 08:00 until
the close+15 compaction, 16:30 ET on a regular day. So a wrong deploy found during a
session stays on the VM until then. The script refuses a daemon that is not running, and
the hand procedure below takes over from 18:45 ET. A revert does not bring back lost
minutes.

Pass the full 40-digit sha of a commit on `main`. A pull request's page shows only 7
digits, so read the full sha of `main`'s tip from the VM.

```bash
git -C ~/marketlake ls-remote origin refs/heads/main | cut -f1
```

```bash
sudo ~/marketlake/deploy/vm-deploy.sh --sha <sha>
```

A checkout older than the script has no `deploy/vm-deploy.sh` yet. For that first
deploy, pull inside the hours below, then deploy the commit the pull reached.

```bash
git -C ~/marketlake pull --ff-only
```

```bash
sudo ~/marketlake/deploy/vm-deploy.sh --sha "$(git -C ~/marketlake rev-parse HEAD)"
```

The terminal stays blank until the run ends, because the script prints its one line
only then. A run that restarts the daemon takes the bootstrap plus the 120 seconds it
watches the daemon after the restart. On the VM that has come to 134 to 137 seconds in
all, and a run that restarts nothing takes about 10. Its caps bound the longest run, a
rollback included, at 80 minutes. Follow the progress from a second shell.

```bash
sudo tail -f /var/lib/marketlake/deploy.log
```

Ctrl-C stops only the hand run's wait, which prints `outcome unknown: read deploy.log`.
The deploy keeps running as `marketlake-deploy.service`, so read its outcome in the log.

A deploy may start from 18:45 to 06:30 Eastern on a weekday night, all of Saturday,
Sunday until 18:00, and from Sunday 23:30 to Monday 06:30. Outside those hours the script
refuses with exit 3 and names the next moment one may start. The hours keep the merge and
the restart away from capture, compaction, the sweep and the Sunday job, with enough room
that a deploy which rolls back still ends before the jobs start.
`--override-window` after the sha skips that refusal and nothing else, as
[Override the deploy window](#override-the-deploy-window) says.

It prints exactly one line, and its exit code is 0 to 3. The progress goes to
`/var/lib/marketlake/deploy.log`, which only root reads.

```bash
sudo tail -n 50 /var/lib/marketlake/deploy.log
```

`/var/lib/marketlake/deployed` holds the sha the running daemon started from. It is absent
when that is unknown, and an absent record makes the next deploy restart the daemon.

**Table:** What each last line of a deploy means

| Last line | Exit | What to do next |
| --- | --- | --- |
| `deployed: <sha>` or `deployed: <sha> (already current)` | 0 | Nothing. |
| `deployed: <sha>, with a failed step in deploy.log` | 1 | Read the log. The swap step or a config step of the bootstrap failed, or the record could not be written. Fix the cause, as [Rerun the bootstrap](#rerun-the-bootstrap) says for each step, then deploy the same sha again. |
| `deployed: <sha>, but the dashboard did not restart` | 1 | Read `journalctl -u com.marketlake.dashboard`, fix the cause, then run `sudo ~/.local/state/marketlake/systemd/restart.sh dashboard`. Capture is unaffected. |
| `deployed: <sha>, with a failed step in deploy.log, but the dashboard did not restart` | 1 | The two rows above both apply. Fix the dashboard as its row says, then the failed step as its row says. |
| `rolled back to <sha>: <reason>` | 1 | The daemon runs the named sha again. Fix the reason in a pull request. A reason that ends `exited 124` or `exited 137` is a bootstrap that reached its 15-minute cap, usually while SSM, PyPI or astral.sh was unreachable. Nothing needs a pull request then: send the deploy of the same sha again once the outage has passed. A line that adds `, which has not run before` names a sha the record had not named, so watch the next session's pages. A line that ends `, with a failed step in deploy.log` means the rollback's bootstrap failed the swap step or a config step, or its record could not be written, so read the log and fix that as the first row says. A rollback to a commit before [#953](https://github.com/l3a0/marketlake/issues/953) renders `config.yaml` without `lake_window_sessions_bars`, so its code trims the kept bars again. After rolling forward to a commit that carries the key, run [Bring back the bars trimmed before the VM kept them all](#bring-back-the-bars-trimmed-before-the-vm-kept-them-all) again. A rollback between two commits that both carry the key trims nothing. |
| `rollback to <sha> failed: <reason>` | 1 | The daemon may be down. Check `systemctl status com.marketlake.daemon`, then recover by the hand procedure below. When both the reason and the rollback's bootstrap end `exited 124` or `exited 137`, both bootstraps reached their 15-minute cap. The daemon was never restarted and the tree is back at the named sha, so send the deploy again once SSM, PyPI or astral.sh answers, and before the next session, because the next boot starts the daemon on what the killed bootstraps left. |
| `not restarted: the tree is at <sha>, and the last recorded deploy is <sha or none>` | 1 | The restart is still owed. The log says whether a busy job outlasted the 15-minute wait, the next refused hours were too close, or the bootstrap failed. A failed bootstrap on a checkout that moved leaves it moved only when the wait kept the rollback from running. Once that has cleared, deploy the same sha again. |
| `not deployed: the merge of <sha> failed, and the tree was restored` | 1 | The merge wrote part of the commit and failed, and the script reset the checkout to where it was. Nothing restarted. Read the log for git's error, such as a full disk, fix it, and deploy again. |
| `not deployed: <reason>` | 1, 2 or 3 | Exit 3 means not now: run again at the moment the line names, or once the named job has finished. Exit 2 is a refusal, such as a sha not on `main`, a dirty checkout or a daemon that is not running, and the line names what to fix. Exit 1 is a failure, and the log says which step. |
| Any line above, ending `, with the deploy window overridden` | as that line | The run was given `--override-window`. Read the line without the suffix. A `not restarted` line from an override needs another override run to restart, as [Override the deploy window](#override-the-deploy-window) says, because an ordinary deploy waits for the window. |
| `outcome unknown: read deploy.log` | 1 | The run was killed, left no result, or found the checkout in a state it could not restore. First run `systemctl is-active marketlake-deploy`, and wait while it prints `active`, because Ctrl-C on a hand run leaves the deploy running. Then compare `git -C ~/marketlake rev-parse HEAD` with `sudo cat /var/lib/marketlake/deployed`. When they differ, deploy `HEAD` again. When `git -C ~/marketlake status --porcelain` lists changes, a merge failed partway and so did its restore, so first run `git -C ~/marketlake reset --hard` and `git -C ~/marketlake clean -fd` inside the hours above. |

**The hand procedure, for a daemon that is not running.** The script refuses with exit 2
unless the daemon is `active`, because the install would start a daemon stopped on
purpose, such as during a resync or a restore. Inside the hours above, pull, rerun the
bootstrap, remove the record, and restart. After a pull, a hand restart starts a commit
the record does not name, and only the script writes the record. Removing it makes the
next deploy restart the daemon rather than trust a stale sha.

```bash
git -C ~/marketlake pull --ff-only
```

```bash
sudo ~/marketlake/deploy/vm-bootstrap.sh
```

```bash
sudo rm -f /var/lib/marketlake/deployed
```

```bash
sudo ~/.local/state/marketlake/systemd/restart.sh all
```

**Before stopping the daemon on purpose**, such as for the resync of
[#832](https://github.com/l3a0/marketlake/issues/832) or the switch back of
[#638](https://github.com/l3a0/marketlake/issues/638), start the VM if it is stopped and
remove the switch that lets it stop, as [The nightly stop](#the-nightly-stop) says, and
create it again once the work has ended. A resync runs by hand, so the stop cannot see it.
Then check that no deploy is running, and wait while this prints `active`.

```bash
systemctl is-active marketlake-deploy
```

A deploy that is running reruns the bootstrap, whose install ends with `enable --now`,
and that starts a stopped daemon again.

### Restore the lake

A restore is not part of the first boot. The shadow day captures beside the laptop and
needs no history. [#638](https://github.com/l3a0/marketlake/issues/638)'s cutover filled the
VM's lake by emptying the shadow lake with `deploy/vm-empty-shadow-lake.sh` and then
restoring from the bucket. Start the VM first if it is stopped, and remove the switch that
lets it stop, as [The nightly stop](#the-nightly-stop) says, because a restore is not a
unit the stop can see. Create the switch again once the restore and the bootstrap rerun
after it have ended. Five facts hold for any restore onto the VM.

1. The instance role reads the bucket from the first boot, so `bucket restore` runs on
   the VM through its instance profile, with no stored key.
2. A new lake volume always comes with a replacement of the instance, through
   [`replace_instance`](#replace-the-instance-and-the-approval-window). The shim is in
   the instance's `ignore_changes`, so a kept instance never learns a new volume's id,
   and its bootstrap would wait for the old device.
3. `config/vm.yaml` sets `lake_window_sessions`, and the bootstrap renders it into
   `config.yaml`, so the VM's restore rebuilds its trimmed lake
   ([#785](https://github.com/l3a0/marketlake/issues/785)). It leaves out each partition
   the bucket's `trimmed.jsonl` says the VM removed on purpose, and the rest fits the
   volume. A failed render writes nothing. On a new instance that leaves no `config.yaml`,
   and the restore exits 2 on the missing file rather than falling back to a whole-lake
   restore. On a kept instance the restore reads the file the last good render wrote, which
   sets the key too. A bucket `trimmed.jsonl` newer than its manifest entry, which an
   upload stopped part-way leaves, is read from the version the entry names
   ([#838](https://github.com/l3a0/marketlake/issues/838)). The "When the lake is gone" steps in [README.md](../README.md) say how
   to repair a refusal over it, when no version matches or the bucket refused the lookup.
   A one-off whole-lake restore passes `--config` naming a copy of
   `config.yaml` with the `lake_window_sessions` line deleted, not blanked, since a blank
   value refuses, and passes `--target` naming the bucket. The VM reaches the bucket
   through its instance profile, so the copy can hold placeholder values for the four
   secrets and no secret is copied. A whole lake restored into the VM's own `lake_root`
   lasts only until the trim runs again, because the VM's own `config.yaml` still sets the
   key. Each partition it brings back beside a trim line takes the trim's recovery path and
   is trimmed again. On a host whose bars window is `all`, such as the VM, a bar brought
   back that way gets a restore line instead and stays. The per-surface keys, such as `lake_window_sessions_bars`, play no part
   in which restore runs, so the copy may keep them
   ([#953](https://github.com/l3a0/marketlake/issues/953)).
4. The restore refuses, with exit 2 and before any download, when the volume would be left
   with less free space than the journal reserve, 13 times the busiest sealed day in the
   bucket. Grow the lake volume first, as item 3 under
   [Rerun the bootstrap](#rerun-the-bootstrap) says: raise `lake_volume_gib`, apply, and
   rerun the bootstrap so `resize2fs` grows the filesystem. Then run the restore again. A
   whole-lake restore needs more room, not less.
5. The restore reads only the lake's own prefix, so a day no nightly upload reached comes
   back empty, and a day an upload stopped partway through can come back partial. Its quotes
   may survive under `lake-live/` for about 97 days, and nothing pages when that time runs
   out. Before the bootstrap rerun starts the daemon, read
   [Stop the live rule, or read a live segment back](#stop-the-live-rule-or-read-a-live-segment-back).

The order depends on the `role` in `config/vm.yaml`.

**Under `role: primary`, the bootstrap leaves the lake empty.** A new root volume holds
no roster, and on an empty lake the roster apply refuses, so the bootstrap ends with
exit 4. The daemon then exits 2 without a roster, the capture dead-man pages during a
session, and no other job writes to the lake.

1. Let the bootstrap finish, with the roster refused.
2. Restore as the owner. The rendered `config.yaml` names the bucket, so no `--target`
   is needed.

   ```bash
   ~/marketlake/.venv/bin/python -m lake.bucket restore /srv/marketlake
   ```

3. Rerun the bootstrap, whose roster apply now passes.

**Under `role: shadow`, the lake does not stay empty.** The roster apply skips the lake
check and writes the roster. The daemon then takes the lake lock, which creates
`manifest.jsonl`, writes `journal/metadata.json` every idle minute, and writes outbox
lines between 08:25 and 18:45 ET. `bucket restore` refuses a lake holding any of that.

1. Once `systemctl is-active marketlake-deploy` prints `inactive`, stop every
   `com.marketlake.*` unit, timers included. A deploy that is running would start them
   again. The stop's own `marketlake-*` units keep running, and cannot power the VM off
   while the switch is removed, as this section's opening paragraph says.

   ```bash
   sudo systemctl stop 'com.marketlake.*'
   ```

2. Empty the lake with the tracked script, never with a typed `rm`.

   ```bash
   sudo ~/marketlake/deploy/vm-empty-shadow-lake.sh
   ```

3. Restore as the owner, with the command above.
4. Rerun the bootstrap. Its install starts the stopped units.

`deploy/vm-empty-shadow-lake.sh` is the only deliberate delete of a whole lake. The
close+15 compaction's trim deletes too, one chains, quotes or bars partition at a time and
only after the bucket's copy is verified, recording each in `trimmed.jsonl`
([#787](https://github.com/l3a0/marketlake/issues/787)). A quotes partition goes only under a
landed daily bar ([#794](https://github.com/l3a0/marketlake/issues/794)), and a bars partition
only once its day's chains partition is gone
([#795](https://github.com/l3a0/marketlake/issues/795)), on a host whose bars window is a
number. The VM's keeps every session, so it trims no bars
([#953](https://github.com/l3a0/marketlake/issues/953)). The
resync's `--apply` deletes on purpose as well, only the covered journal segments and `bars/`
partitions that the resuming host alone recorded
([#832](https://github.com/l3a0/marketlake/issues/832)). After the
cutover the same VM runs `role: primary`, where emptying the lake would delete every
minute since the last nightly upload. So it refuses, and deletes nothing, unless all
four of these hold:

1. The lake volume is the filesystem mounted at `/srv/marketlake`, proven by its UUID.
2. The owner's `config.yaml` sets `role` to exactly `shadow`. An absent file or key
   refuses, since no `role` means primary.
3. Every loaded `com.marketlake.*` unit is `inactive` or `failed`. A waiting timer counts
   as active.
4. Nothing is mounted below `/srv/marketlake`. The delete stays out of a mount it meets
   on the way down, but it would empty a mount point sitting directly in the lake root,
   so it refuses one anywhere below it. Unmount it first.

It takes the install lock without waiting, and refuses when another run holds it. It
keeps the lock across the checks and the delete, so a concurrent bootstrap cannot start
units halfway through. It then deletes everything in the lake root except `lost+found`,
without crossing into another filesystem.

Under either role, avoid Sunday 19:55 to 23:30 ET, while the Sunday job may still be running
([#683](https://github.com/l3a0/marketlake/issues/683)). A replacement also drops
`chain_plan.json`, which lives on the root volume in the config directory. Capture uses
the default plan until the next close+15 re-tune writes one, and a replacement during a
session makes that night's re-tune skip the day.

### Bring back the bars trimmed before the VM kept them all

`config/vm.yaml` sets `lake_window_sessions_bars: all`, so from the deploy that renders it
the VM keeps every bars session
([#953](https://github.com/l3a0/marketlake/issues/953)). Raising a window brings nothing
back, though. SPY and QQQ bars older than 22 sessions were trimmed from the VM after
[#795](https://github.com/l3a0/marketlake/issues/795) shipped on 2026-10-14, and each still
has a trim line, which the trim, the upload's absence check, the scrub and a rebuild all
read as removed on purpose. This one-time restore puts them back, and
[#958](https://github.com/l3a0/marketlake/issues/958) tracks the owner's run.

Run it only after the deploy carrying [#953](https://github.com/l3a0/marketlake/issues/953) has rendered the bars key into the VM's
`config.yaml`. Run before that, the old code trims the restore again, because a restore line
keeps a partition only until a checkpoint from a later session. Run the five steps over the
owner's own SSH session.

1. Check the rendered key. It prints `lake_window_sessions_bars: all`.

   ```bash
   grep '^lake_window_sessions_bars:' ~/.config/marketlake/config.yaml
   ```

   When it prints nothing or another value, the render refused and kept the old
   `config.yaml`, so do not restore. Read the render's line in the deploy log, as the
   `with a failed step` row of [Deploy a commit](#deploy-a-commit) says.

   ```bash
   sudo tail -n 50 /var/lib/marketlake/deploy.log
   ```

2. Check that nothing holds the lake-root lock. It prints `inactive` or `failed` for each
   unit. The evening upload runs inside the eod-sweep unit and holds the lock until as late
   as about 20:17 ET, and `lake.lock` waits on it without a word. The close+15 compaction
   runs inside the daemon's own unit, `com.marketlake.daemon.service`, which this check does
   not read. So run the restore only after that evening's 18:30 sweep and its upload have
   ended, which the eod-sweep unit's `inactive` or `failed` confirms. When any unit reads
   `active` or `activating`, wait and run the check again. `deploy/busy-check.sh` is sourced by the deploy and the
   stop, and is never run by hand.

   ```bash
   systemctl is-active com.marketlake.eod-sweep.service com.marketlake.sunday.service marketlake-deploy.service
   ```

3. Count the bars trim lines, which step 5 compares against.

   ```bash
   grep -c '"kind": "trim", "partition": "bars/' /srv/marketlake/trimmed.jsonl
   ```

   Then run the restore, with today's date as the `--to` day. Start the VM first if the
   nightly stop has powered it off, as
   [Start a stopped instance](#start-a-stopped-instance) says. An interactive login holds
   the VM up, by check 3 of [The nightly stop](#the-nightly-stop), so the switch that lets
   it stop need not be removed as [Restore the lake](#restore-the-lake) asks for a
   whole-lake restore. A dropped connection ends the run, and running it again is safe,
   since the range restore leaves present files alone. It refuses a start inside the next
   session's pre-open bound and on Sunday from 19:55 to 23:30 ET.

   ```bash
   ~/marketlake/.venv/bin/python -m lake.bucket restore-range --surface bars --from 1990-01-01 --to <run day>
   ```

   If the restore refuses because a file on disk does not match its manifest entry, follow
   that message's own fix, then run the command again.

   The range starts at a fixed early date, before every bars day the manifest records, so
   no date has to be looked up. [#950](https://github.com/l3a0/marketlake/issues/950) can
   land GLD and USO history from 2006 to 2012, and a close+15 trim after its upload removes
   that from the VM until this restore runs. The range restore selects by manifest dates and
   asks the calendar only about now, so a `--from` before the calendar's first session is
   accepted. It hashes what is already present, so the wide range costs only that.

4. Run the same command again. It restores 0 partitions.
5. After the next close+15, the trim's latest summary ends `bars=all`, and step 3's count,
   run again, prints the same number. Step 3's restore lines name `bars/`
   too, so only a count of trim lines tells the two apart. The journal check shows the
   latest summary and any `trim     bars refused:` line.

   ```bash
   TZ=America/New_York journalctl -u com.marketlake.daemon | grep 'trim     ' | tail -n 5
   ```

   When the latest summary does not end `bars=all`, read the `trim     bars refused:` line
   and the nightly report's `lake window refused:` or `lake window edge not found:` line,
   fix `config/vm.yaml` through a pull request, and leave
   [#958](https://github.com/l3a0/marketlake/issues/958) open.

Rendering the bars key before the first close+15 after [#950](https://github.com/l3a0/marketlake/issues/950)'s import is uploaded avoids
trimming and then restoring an estimated 3,000 imported partitions, so when the order allows,
the deploy carrying [#953](https://github.com/l3a0/marketlake/issues/953) goes first.

### Start a stopped instance

A stopped instance captures nothing, and AWS takes back its public address. The VM stops
itself every night, as [The nightly stop](#the-nightly-stop) says, so outside the hours it
runs it is usually stopped. Before approving any apply, start a stopped instance and wait
for it to run. A VM started by hand gets an hour before the stop may power it off again.
For work that may take longer, remove the switch, as
[The nightly stop](#the-nightly-stop) says, and create it again after. A plan of a stopped
instance reads it with no public address, and only the `ignore_changes` entry for that
address keeps the plan from replacing the instance and its root volume. Starting it
first means no plan depends on that one entry.

```bash
aws ec2 start-instances --instance-ids "<instance-id>" --profile marketlake-admin --region us-east-1
```

```bash
aws ec2 wait instance-running --instance-ids "<instance-id>" --profile marketlake-admin --region us-east-1
```

An apply can also leave the instance stopped. The lake volume's attachment stops the
instance before it detaches the volume, because detaching a mounted volume from a running
instance can leave the filesystem dirty, and it never starts the instance again. A plan
that replaces the instance is unaffected, because the new instance starts on its own. A
plan that replaces only `aws_volume_attachment.lake`, such as one that changes its
`device_name`, leaves the VM stopped. After such an apply, start the instance with the
two commands above. The volume's `/etc/fstab` line mounts it at boot, and the units
start once it is mounted, provided the bootstrap's last install has run. A first boot cut
off before that install left no unit enabled, so nothing starts. Then
[rerun the bootstrap](#rerun-the-bootstrap).

### The start schedule

Once [#868](https://github.com/l3a0/marketlake/issues/868)'s stop is switched on, the VM stops
itself after the day's work, only a schedule starts it again, and a VM still stopped at
09:30 captures nothing. Two schedules in `infra/live/schedule.tf` start it
([#867](https://github.com/l3a0/marketlake/issues/867)). They run in EventBridge Scheduler, AWS's
service that calls an AWS API at set times.

1. `marketlake-start-weekday` fires at 07:30 Monday to Friday, holidays included, because
   every weekday check still expects its ping on a holiday.
2. `marketlake-start-sunday` fires at 19:30 on Sunday, half an hour before the Sunday job.

Both run in `America/New_York`, so they follow daylight saving time. Each calls
`ec2:StartInstances` on the VM's instance id as the role `marketlake-scheduler`, which
`infra/bootstrap/roles.tf` declares and which may start only an instance tagged
`marketlake:host = capture`. Starting a running instance changes nothing, so a start that
finds the VM up does no harm, and every start does so until the stop is switched on.
Scheduler retries a failed call for up to 24 hours and 185 attempts, but only when it
treats the error as retryable, such as throttling. A wrong trust, an input EC2 refuses or
`Client.UnauthorizedOperation` is not retried, so that day's start is simply missed.
[#865](https://github.com/l3a0/marketlake/issues/865) carries the reasoning for each setting.

Nothing pages on a failed start itself. Once
[#868](https://github.com/l3a0/marketlake/issues/868)'s stop is live, a weekday start that
leaves the VM stopped pages `vm-up` at about 07:50, and a Sunday one pages `sunday` at
23:30, whose missed 20:00 job then replays at Monday's 07:30 boot.
[When `vm-up` pages](#when-vm-up-pages) says what to do.

The schedules start the VM only at those two times. Before an apply or a deploy at any
other time, start it by hand, as [Start a stopped instance](#start-a-stopped-instance)
says.

#### Read the starts in CloudTrail

CloudTrail's event history records each `StartInstances`, allowing about 5 minutes for
delivery. The command prints each event's time, the caller's ARN with its account prefix
stripped, and the event's error code, or `-` when it has none. A start by a schedule
names `assumed-role/marketlake-scheduler/` and then the session Scheduler opened. It never
prints the instance id or the account id.

```bash
aws cloudtrail lookup-events --region us-east-1 --profile marketlake-admin --lookup-attributes AttributeKey=EventName,AttributeValue=StartInstances --start-time "<start-time>" --output json | jq -r '.Events[].CloudTrailEvent | fromjson | [.eventTime, ((.userIdentity.arn // "-") | sub("^arn:aws:[a-z]+::[0-9]+:"; "")), (.errorCode // "-")] | @tsv'
```

A start that carries an error code, or a morning with no start at all, is the case to
fix. Start the VM by hand first, as [Start a stopped instance](#start-a-stopped-instance)
says, since the open does not wait. `Client.UnauthorizedOperation` means the role's tag
condition no longer matches the VM's tag, and a missing event means the schedule did not
fire or could not assume its role.

A start with no error code and a VM still stopped afterwards means EC2 accepted the call
and the instance fell back to stopped while booting. Scheduler counts that as a success
and does not retry it. Read the reason EC2 gives.

```bash
aws ec2 describe-instances --region us-east-1 --profile marketlake-admin --filters Name=tag:marketlake:host,Values=capture --query 'Reservations[].Instances[].[State.Name, StateReason.Code, StateReason.Message]' --output text
```

`Client.InvalidKMSKey.InvalidState` or another KMS reason means a volume is encrypted
with a key the scheduler role may not use. The role carries no KMS grant, because the
VM's volumes are expected to use the account's default EBS key, AWS's own `aws/ebs`,
which needs none.

#### Turn a schedule off

Set the schedule's `state` to `"DISABLED"` in `infra/live/schedule.tf` in a pull request
that also edits the live test's `start_schedules_start_the_vm_before_capture` run, which
checks that each schedule is `"ENABLED"`. The test edit is what tells the reviewer the
disable is on purpose. Then approve its `infra` apply as [Replace the instance, and the approval
window](#replace-the-instance-and-the-approval-window) says. A disabled schedule stays in
place and fires nothing until a later pull request sets its `state` back to `"ENABLED"`.
Turn the stop off first, or the VM stops after its next day's work and nothing starts it
again. [The nightly stop](#the-nightly-stop) says how.

### Find the VM's address

The VM has no Elastic IP, AWS's fixed address for an account, so its public address
changes at every stop and start and at every replacement. Look it up by the instance's
`marketlake:host` tag. The command prints the instance id, its state and its address,
which reads `None` while the instance is stopped. The hand-built `marketlake-measure`
carries no such tag, so it never appears here.

```bash
aws ec2 describe-instances --filters Name=tag:marketlake:host,Values=capture Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].[InstanceId,State.Name,PublicIpAddress]' --output text --profile marketlake-admin --region us-east-1
```

Since the VM stops each night, as [The nightly stop](#the-nightly-stop) says, the address
changes every morning. The roles that may call `ec2:DescribeInstances`, the deploy role
and the plan and apply roles through `ReadOnlyAccess`, can be assumed only from CI, and the
laptop's `marketlake-command` user holds no EC2 action. So each lookup and each hand start
takes an admin session. A narrow grant to a principal that is not an admin is deferred to
[#866](https://github.com/l3a0/marketlake/issues/866).

A new address goes in the `HostName` of the laptop's `~/.ssh/config` entry, which the
root README's
[Reach the dashboard on a hosted VM](../README.md#reach-the-dashboard-on-a-hosted-vm)
shows. That entry names no key, so add `IdentityFile ~/.ssh/marketlake_vm` to it. It also
sets `HostKeyAlias`, so ssh files the host key under the entry's name rather than the
address. A new address then asks nothing, and an address AWS hands out again does not warn
that its key changed. A replacement brings a new host key. When ssh refuses the entry
because a different key was seen before, clear the old key with
`ssh-keygen -R marketlake-vm`, the alias the entry names.

### The nightly stop

The VM costs about $31.9 a month running around the clock, while capture and its jobs need
it for about 62 to 68 of the week's 168 hours. So it powers itself off once the day's work
is done ([#865](https://github.com/l3a0/marketlake/issues/865)). The stop is
[#868](https://github.com/l3a0/marketlake/issues/868)'s. The start is
[#867](https://github.com/l3a0/marketlake/issues/867)'s, a schedule in AWS that starts the
VM at 07:30 ET each weekday, holidays included, and at 19:30 ET each Sunday, built in
[PR #870](https://github.com/l3a0/marketlake/pull/870). Until that schedule is applied,
nothing starts a stopped VM, which is why turning the stop on waits for it. The price is
a new way to lose the open: capture now depends on a start succeeding every weekday
morning, which the `vm-up` check below watches.

`marketlake-stop.timer` runs `deploy/vm-stop.sh` as root every 10 minutes. The script
powers the VM off only when all six of its checks pass, in this order.

1. **switch.** `/etc/marketlake/stop-when-idle` exists.
2. **uptime.** The VM has been up at least an hour, so a VM started by hand for a deploy
   or an apply gets that hour, and only that hour. Remove the switch for longer work.
3. **terminal.** `who` lists no login, and no login session is `closing`. sshd records a
   login where `who` reads it only when the login has a terminal, so an interactive SSH
   login holds the VM up and the dashboard's tunnel, `ssh -N -L`, does not. logind cannot
   tell those two apart, because systemd 255 records no terminal for an SSH session. A
   command left running after logout keeps its session `closing`. A command run over SSM,
   or as `ssh <vm> <command>`, opens no terminal either, so remove the switch first for
   work run that way.
4. **busy.** No `com.marketlake.*` job is running and no compaction runs in the daemon's
   cgroup. The deploy runs the same check, from `deploy/busy-check.sh`. It covers the
   close+15 compaction and its trim, the 18:30 sweep and the evening upload after it.
5. **window.** `python -m lake.deploy_window` allows a start now, which keeps the stop out
   of 08:00 to 18:45 ET on a weekday and 19:30 to 23:30 ET on Sunday, and out of the 90
   minutes before each.
6. **deploy.** `marketlake-deploy.service` is not running. The script then takes the deploy
   lock and the install lock without waiting, checks the deploy again, and holds both
   locks through the poweroff.

When every check passes, it pings `vm-stop` and runs `systemctl poweroff`, whatever the
ping returned. That command can return before the poweroff starts, while logind waits up
to 30 seconds for a program such as the unattended upgrade to finish. So the script keeps
both locks and waits up to 240 seconds for the poweroff, and if none comes it ends on an
error line saying so. A weekday usually stops between 18:50 and 19:00, at the first run
after the evening upload, and an upload that uses its whole budget moves that to about
20:20. A Sunday stops after 23:30.

Each run prints one line saying why it kept the VM up, or what it did. A line that starts
`vm-stop: staying up, check <n> (<name>):` is a routine refusal. A line that starts
`vm-stop: error` means a check could not tell, and the unit reads failed. Read the runs in
Eastern time.

```bash
TZ=America/New_York journalctl -u marketlake-stop
```

After a morning start, the run that powered the VM off sits in the previous boot's journal.

```bash
TZ=America/New_York journalctl -u marketlake-stop -b -1
```

**Turn the stop on** only once the start schedule is applied, or nothing starts the VM
again. The schedule is [#867](https://github.com/l3a0/marketlake/issues/867)'s. Wait until
[Read the starts in CloudTrail](#read-the-starts-in-cloudtrail) has shown the schedule's
`StartInstances`. Then create the switch, and log out, since an open terminal holds the
VM up.

```bash
sudo touch /etc/marketlake/stop-when-idle
```

Before logging out, run `who`. It should list only this login, since any other login
listed holds the VM up too.

**Keep the VM up** for longer work by removing the switch, and create it again after. Only
the first boot's shim writes `/etc/marketlake/`, and cloud-init runs it once, so a removed
switch stays removed across deploys and reboots. A rebuilt VM has no switch until the owner
creates one, so it stays up and `vm-stop` pages that night.

```bash
sudo rm -f /etc/marketlake/stop-when-idle
```

**Roll back** by removing the switch, then pausing `vm-stop` in healthchecks.
`sudo systemctl disable --now marketlake-stop.timer` does not last, because the next
deploy's install enables every timer again.

#### The two checks

Two healthchecks checks watch the stop and the start. Both are fed through
`python -m lake.control_plane ping`, which accepts these two slugs and no other.

**Table:** The two checks, with their schedules and routing

| Check | Fed by | Schedule, `America/New_York` | Grace | Routing |
| --- | --- | --- | --- | --- |
| `vm-up` | `marketlake-up.timer`, at 07:40 each weekday | OnCalendar `Mon..Fri 07:35` | 15 minutes | Every integration |
| `vm-stop` | `deploy/vm-stop.sh`, just before the poweroff | OnCalendar `Mon..Fri 18:45` and `Sun 23:30`, two lines on one check | 4 hours | Email only, recommended |

healthchecks measures each deadline from the last ping, so the 07:40 ping counts for that
morning's 07:35 slot, and the night's stop counts for that evening's slot. A check that was
never pinged stays `new` and never pages. So press Ping Now on each check only once the
thing that feeds it is live: `vm-up` after the deploy that installs its timer, and
`vm-stop` on the day the switch is created. Pressed earlier, a check goes down at its first
deadline, sends one alert, a push or an email by its routing, and then stays down without another,
because healthchecks.io alerts only when a check changes state. If its feeder then goes live and fails from the start, the check is already down
and sends nothing.

Every failure that only `vm-stop` catches costs about $0.04 an hour, since a hung job is
already paged by `eod-sweep`, `evening-upload` or `sunday`. So the recommendation, the
owner's to set, is to route `vm-stop` to email only, so a cost alarm does not train the
owner to ignore pages. A check created in the healthchecks UI gets every integration, so
switch ntfy off on `vm-stop` by hand. A ping healthchecks refuses, such as a 404 for a
check that was never created or is misnamed, pages through ntfy for either check, because
then the alarm itself is broken.

A shadow VM writes both pings to its outbox rather than sending them, like every other
ping. Pause both checks for the length of a shadow run, such as
[#638](https://github.com/l3a0/marketlake/issues/638)'s switch-back rehearsal, and create
the switch only once the VM is primary again.

#### When `vm-up` pages

`vm-up` pages at about 07:50 when the 07:40 ping did not arrive. `pre-open` and `capture`
then page at about 08:35, and the first captured minute is at 09:30, which leaves about
100 minutes to start the VM by hand.

1. Find the instance and its state with [Find the VM's address](#find-the-vms-address).
2. When it is `stopped`, run [Start a stopped instance](#start-a-stopped-instance). When
   the start fails on capacity, see the next section. When it is `pending`, it is already
   starting, so wait for it to read `running` and go on.
3. When it is `running` and SSH answers, run `findmnt /srv/marketlake` and `uptime -s`.
   1. When `findmnt` prints the mount and `uptime -s` shows a boot after 07:40, the start
      was late and only the page is wrong. The VM is up with its lake, and the 07:40 timer
      replays nothing on purpose, so press Ping Now on `vm-up` to clear the page.
   2. When `findmnt` prints nothing, the volume did not mount. Follow
      [When the lake volume holds an unreadable ext4](#when-the-lake-volume-holds-an-unreadable-ext4).
   3. When it prints the mount and the boot is before 07:40, the cause is the unit.
      `journalctl -u marketlake-up` shows a ping that ran and failed.
4. When it is `running` and SSH does not answer, read the console.

   ```bash
   aws ec2 get-console-output --instance-id "<instance-id>" --latest --output text --profile marketlake-admin --region us-east-1
   ```

   Each daily boot now loads any kernel the unattended upgrade installed, which used to
   wait for a deliberate reboot, so a boot that hangs is new exposure.

A start after 08:30 also pages `pre-open`, because that timer replays no missed run on
purpose.

#### When a start fails on capacity

AWS refuses a start with `InsufficientInstanceCapacity` when the zone has no `t4g.medium` to
give. The zone is fixed, because the lake volume lives in `us-east-1c`, so the fast
fallback is another arm64 type in the same zone. Change the type by hand while the
instance is stopped, then start it.

```bash
aws ec2 modify-instance-attribute --instance-id "<instance-id>" --instance-type Value=t4g.large --profile marketlake-admin --region us-east-1
```

The image is arm64, so the type must be too, such as `t4g.large`, `t4g.small` or
`m7g.medium`. The `t4g.small` has run every job here, with swap doing the evening. The
price is drift from `instance_type` in `infra/live/`, which the next apply reverts with a
stop and a start. Approve that apply outside the hours in
[Replace the instance, and the approval window](#replace-the-instance-and-the-approval-window).

#### When `vm-stop` pages

`vm-stop` pages by about 22:45 on a weekday with no stop, and by about 03:30 Monday after a
Sunday with none. Read the evening's runs with the `journalctl -u marketlake-stop` command
above. Each refusal names its check, so act on the last one before the page.

- **switch.** The switch was removed and not created again. Create it, unless it was left
  removed on purpose.
- **terminal.** A login stayed open. Log out. `who` lists the logins. A `closing`
  session is a command left running after logout, and `loginctl list-sessions` lists the
  sessions.
- **busy.** A job ran long. Read its own journal, such as
  `journalctl -u com.marketlake.eod-sweep`. Its own check pages if it failed. A job that
  pages runs long too, as [See how much swap the VM uses](#see-how-much-swap-the-vm-uses)
  says.
- **window.** Every run read the refused hours. That is expected before 18:45 on a weekday
  and before 23:30 on Sunday. After them, check the VM's clock with `timedatectl`.
- **deploy.** A deploy ran or held a lock. `systemctl is-active marketlake-deploy` prints
  `active` while one runs.
- **An error line.** The named check could not tell, such as a `who`, `loginctl` or
  `systemctl` that failed. Fix the cause it names. An error on check `poweroff` means
  `systemctl poweroff` failed, or returned and no poweroff came within 240 seconds.

### The duplicate-name check

The code creates a key pair and a security group, both named `marketlake-vm`. A key
pair's name is unique in a region, and a security group's in a VPC, so one made in the
console under the same name fails the apply at that resource. The owner made the
measurement VM's key pair and security group in the console, with names recorded nowhere,
so check before the first apply. Each command should print nothing.

```bash
aws ec2 describe-key-pairs --filters Name=key-name,Values=marketlake-vm --query 'KeyPairs[].KeyName' --output text --profile marketlake-admin --region us-east-1
```

```bash
aws ec2 describe-security-groups --filters Name=group-name,Values=marketlake-vm --query 'SecurityGroups[].GroupId' --output text --profile marketlake-admin --region us-east-1
```

When either prints a name or an id, delete the console-made one before the apply. A
key pair can go at once, even while an instance launched with it runs. EC2 copied the
public key into that instance's `authorized_keys` at launch, so deleting the key pair
record leaves SSH to it working. A security group must wait until no instance is attached
to it, because EC2 refuses to delete one that is in use. On 2026-10-07 the key pair check
printed `marketlake-vm`, an ed25519 key made on 2026-10-05 for the measurement VM, with
the same fingerprint as `~/.ssh/marketlake_vm.pub`. The security group check printed
nothing.

### Replace the instance, and the approval window

**Never approve an `infra` apply between 09:25 and 16:15 ET on a session day.** There is
no exemption for a plan that touches neither the instance nor the lake volume, because
[#664](https://github.com/l3a0/marketlake/issues/664)'s pass 9 found three edits that
stop capture without touching either.

1. A security group edit that leaves no egress rule, which cuts the daemon off from the
   Schwab API.
2. Adopting the default VPC's route table.
3. An AMI made from the instance, which reboots it by default.

Changes to the instance itself stop capture too. A changed `instance_type` stops and
starts the instance, and a replacement of the instance or of the volume's attachment
stops it.

On a weekday evening an apply that stops the instance or cuts its egress also kills the
upload after the vendor sweep, which runs in the eod-sweep unit from about 18:32 ET
([#833](https://github.com/l3a0/marketlake/issues/833)). That loses nothing, since the
bucket's manifest goes up last and the next upload re-sends what is pending, but it
pages "Evening upload". An apply that turns the instance role's write half off fails
the upload's PUTs and pages the same way. Approve once
`systemctl is-active com.marketlake.eod-sweep.service` on the VM prints `inactive`.

A new instance comes only from a manual run with the `replace_instance` input set. It
adds `-replace=aws_instance.vm` to the apply's plan and names no other address, so the
lake volume and its data stay. The laptop apply could replace the instance too, but it
skips the approval, so the dispatch is the one reviewed route.

```bash
gh workflow run infra.yml --repo l3a0/marketlake --ref main -f replace_instance=true
```

Three rules go with it.

1. **Dispatch while no merge that starts an Infra run is pending, and merge none while
   the run waits.** A merge starts such a run when it changes `infra.yml`, or anything
   under `infra/` other than Markdown. One that lands while the dispatch waits for
   approval drops it in one of two ways. The dispatch can go stale and skip, with a line
   saying a newer commit's run applies the change, which is false for a replacement. Or
   the merge's run queues in the `infra-apply` group and cancels the waiting dispatch.
   Either way, the merge's run applies without `-replace`.
2. **Approve it outside the window above.**
3. **Confirm the replacement in the run's summary.** The approval comes before the job
   plans, so the summary, "Plan this run applies to infra/live", appears only as the run
   applies. Read it once the run ends. It is expected to list `aws_instance.vm` as
   `replace`, with `aws_volume_attachment.lake` replaced beside it. No run has shown this
   summary yet, because no dispatch has run against a VM that exists. When
   it lists no replacement,
   the instance was not replaced, so dispatch again.

The new instance boots through the same shim. Its bootstrap finds the existing ext4
filesystem, prints that the volume mounts without formatting, and mounts the same lake.
Its address is new, as [Find the VM's address](#find-the-vms-address) says.

The first replacement is a live check, run on the first apply's own evening right after
the first boot is read, while the volume holds only that boot's files. List
`/srv/marketlake/journal/` before the dispatch. Afterwards, the new instance's
`/var/log/cloud-init-output.log` should say the volume mounts without formatting, and
the same files should still be there.

### Add the VM's two lines to `live.tfvars`

Only a laptop plan or apply of `infra/live/`, as in
[Apply `infra/live/` from the laptop](#apply-infralive-from-the-laptop), needs these
lines. CI reads the same two values from `OWNER_SSH_CIDR` and `SSH_PUBLIC_KEY`, so they
are no step before the first apply. Without them a laptop plan asks for both. The owner
added both lines on 2026-10-07, so this applies only to a new laptop or a changed
address. Each command appends one line to the file step 4 wrote, and reads its value from
the network or the key file, so the address never appears on screen.

```bash
printf 'owner_ssh_cidr = "%s/32"\n' "$(curl -fsS https://checkip.amazonaws.com)" >> ~/.config/marketlake/infra/live.tfvars
```

```bash
printf 'ssh_public_key = "%s"\n' "$(cat ~/.ssh/marketlake_vm.pub)" >> ~/.config/marketlake/infra/live.tfvars
```

Run each once. A second run adds a second line for the same name, which OpenTofu
refuses. After the home address changes, edit the `owner_ssh_cidr` line in place.

### When chains keep losing expirations

`Capture at risk: chains losing expirations` means at least one chain kept landing data
while Schwab refused some of its windows, in 6 of the last 30 minutes by default
([#553](https://github.com/l3a0/marketlake/issues/553)). Capture continues, and each refused
window leaves gap rows in that minute's segment. The usual cause is the rate limit, so the
page names one lever: `capture_max_concurrency`, how many vendor requests a cycle has in
flight at once, 20 by default. The cycle reads it from `config.yaml` every minute, so a
lower value takes effect on the next cycle. Nearly every window Schwab refused with a 429
was sent once more after the volley before it counted here
([#533](https://github.com/l3a0/marketlake/issues/533)), so the page usually means the second
request was refused too. Three kinds of window count without one: a re-send the cycle's bound
stopped, a window whose 429 answered its retry after a timeout or 5xx, and every window at a
cap of 1. A cap of 1 stops the re-sends, the quote batch's included
([#1067](https://github.com/l3a0/marketlake/issues/1067)), together with the parallel fetch.
Summed from the timing files of 2026-12-01 to 2026-12-04, fetching one request at a time would take 21.2s a
minute at the median and about 28s at the 95th percentile, and 5 of 1,624 minutes would pass the
cycle's 55s bound. No drill has run a cap of 1 on the VM. No value of the cap has been
measured against the 20 it replaces.
`python -m lake.partial_replay` judges one from the timing files of the sessions it ran.

A refused `config.yaml` stops capture. `load_config` runs every cycle and raises on a
value it refuses, on a key under `guards:` it does not know and on a file that is not valid YAML, so the
daemon exits on the next minute and restarts every 10 seconds into the same refusal. Each
minute until the fix lands is lost. So make the change on a copy, check the copy loads the way the
daemon will load it, and only then rename it into place.

1. As `ubuntu` on the VM, make a copy.

   ```bash
   cp -p ~/.config/marketlake/config.yaml ~/.config/marketlake/config.yaml.new
   ```

2. Check whether the copy already has a `guards:` section, where every guard constant sits.

   ```bash
   grep -n '^guards:' ~/.config/marketlake/config.yaml.new
   ```

   When it prints nothing, add the section with the lower value, here 10. The leading
   newline guards against a last line with none.

   ```bash
   printf '\nguards:\n  capture_max_concurrency: 10\n' >> ~/.config/marketlake/config.yaml.new
   ```

   When it prints a line, add `  capture_max_concurrency: 10` under that line with an
   editor instead, indented by two spaces and no tab, because a second `guards:` key would
   replace the first section.

3. Load the copy as the daemon will.

   ```bash
   ~/marketlake/.venv/bin/python -c 'import os; from lake.config import load_config; print(load_config(os.path.expanduser("~/.config/marketlake/config.yaml.new")).guards.capture_max_concurrency)'
   ```

   It must print `10`. A traceback means the copy would stop capture, and `20` means the
   key is not under `guards:`, so the edit would do nothing. A misspelled `guards:` heading
   also loads, and prints `20`. Either way fix the copy, or
   delete it and start again. The live file has not changed.

4. Rename the copy into place. The next cycle reads it.

   ```bash
   mv ~/.config/marketlake/config.yaml.new ~/.config/marketlake/config.yaml
   ```

5. Two minutes later, check that the daemon is still capturing. A refused config prints a
   line starting `daemon:`, so this must print nothing.

   ```bash
   TZ=America/New_York journalctl -u com.marketlake.daemon --since '-2 min' -o cat | grep '^daemon:'
   ```

   When it prints a line, undo the change as step 6 says. Then watch whether the lower value
   helps. On the Today strip, the minutes after the change should stop listing `http_429`
   among their reasons. When they list `request_abandoned` instead, the cycle is now too
   slow for its requests, so raise the value again.

6. Every deploy renders `config.yaml` again from `config/vm.yaml`, so the edit lasts until
   the next one. To keep the lower value, add the same `guards:` section to
   `config/vm.yaml` in a pull request. To undo it sooner, repeat these steps with the key
   removed, and step 3 then prints `20`, the default. Either way, note the time, the value
   and what it did on [#1068](https://github.com/l3a0/marketlake/issues/1068), which judges
   the re-send and the levers after it.

The thresholds themselves are `partial_loss_page_minutes` and `partial_loss_window_minutes`
under `guards:`. Change them with the same steps, writing those keys in step 2. In step 3
use this command instead, because `load_config` leaves the thresholds unchecked and only
the daemon's threshold read refuses one.

```bash
~/marketlake/.venv/bin/python -c 'import os; from lake.config import load_config; from lake.partial_loss import checked_thresholds; g = load_config(os.path.expanduser("~/.config/marketlake/config.yaml.new")).guards; print(checked_thresholds(g.partial_loss_page_minutes, g.partial_loss_window_minutes))'
```

It must print the new pair, such as `(4, 60)`. A sentence instead names the value the
daemon would refuse. A refused value never stops capture. The page then decides at 6 of 30, and the daemon's journal holds one
line starting `partial_loss:` that names the refused value. That line appears only once a
chain loses a window, since the detector reads its thresholds only then. A misspelled guard
constant or broken YAML still stops capture, which step 3 catches before the file goes live.

### Captured data not in the bucket

A failed upload pages when the `compaction` and `evening-upload` checks go down, and nothing
in this repository repeats that page. healthchecks.io pushes to the phone once when a check
goes down and once when it comes back up, never while it stays down, and its reminders go by
email, which the account has off. So the 18:30 vendor sweep reads how far the bucket's
`manifest.jsonl` reaches and pages every weekday until the bucket catches up, and
[the design](../docs/design.md#deployment-laptop-now-dedicated-later) carries the reasoning under "A bucket that stays
behind keeps paging".

**Table:** The two pages from the bucket check, and what each means

| Title | Meaning |
| --- | --- |
| `Capture at risk: captured data not in the bucket` | The upload has not carried these files. The body gives the count and the oldest date |
| `Capture at risk: bucket copy not checked` | The check could not read the bucket's manifest copy, so nothing says whether the bucket is current. The body gives the reason |

A quotes day that stays off the bucket keeps its live segments for about 97 days after they
were uploaded. A chains day has no live copy, so the lake volume is its only copy from the
first night.

The page lands at about 18:30 and the VM usually stops by 19:00, so
[Start a stopped instance](#start-a-stopped-instance) comes first on a page read after that,
the same evening or at the weekend. A repair or a hand recompaction finished before 18:30 can send one page that the
evening upload then clears.

**The lake volume holds the only copy of the late files a restore can read, so never replace or
empty it to clear this page.** [Restore the lake](#restore-the-lake) is for a volume that is truly lost, and a day
no upload reached comes back empty from it.

1. Find why the upload stopped. Read the close+15 run and the run after the vendor sweep, five
   days back, because a Friday failure is read on a Monday.

   ```bash
   TZ=America/New_York journalctl -u com.marketlake.daemon --since "-5 days" | grep -E -A25 'compact|Traceback'
   ```

   ```bash
   TZ=America/New_York journalctl -u com.marketlake.eod-sweep --since "-5 days"
   ```

2. Repair the cause. A compaction refusal names its own repair, and a bucket refusal names
   the file or the setting that stopped it. [#557](https://github.com/l3a0/marketlake/issues/557) owns a damaged segment that has
   no way back yet, so that page repeats until it does. Where a cause has no repair and the
   oldest date is about 60 days old, stop the live rule, as
   [Stop the live rule, or read a live segment back](#stop-the-live-rule-or-read-a-live-segment-back)
   says, because a stop takes a pull request and an apply, and it brings back nothing already
   gone.
3. Let the next close+15 run or the next evening run upload. Each one sends every file past
   the watermark, so no command needs to name a day.
4. Confirm it cleared, as `ubuntu` on the VM. Exit 0 and a line that starts
   `sweep: bucket copy current` mean no captured file is owed. Exit 1 with no page and a line
   that starts `sweep: bucket copy owes` means only files not yet late are owed, which is
   normal from the session's first cycle until the next upload. This reads the bucket, walks
   nothing and pings nothing, and a file still late sends the page again.

   ```bash
   ~/marketlake/.venv/bin/python -m lake.sweep --bucket-check
   ```

**Table:** Each reason on `Capture at risk: bucket copy not checked`, and what to do

| Reason | Meaning | Action |
| --- | --- | --- |
| `bucket unreachable (...)` | S3 did not answer through three attempts | Run step 4. If it prints `bucket copy current` or `bucket copy owes`, nothing is wrong |
| `bucket refused (...)` | S3 turned the credentials away | Repair the instance profile or its policy. This stops the upload too |
| `bucket failed (...)` | S3 answered with another error | Read the code it names |
| `the bucket holds no usable manifest copy` | The upload has no watermark and sends nothing | The upload's refusal in step 1 names the command. Waiting never clears this |
| The copy parted at byte 0 | The lake's manifest is gone or empty | Run `findmnt /srv/marketlake` first, since a volume that did not mount reads this way |
| The copy parted at a later byte | Another host wrote, someone repaired a manifest by hand, or a byte changed on the lake's disk | Compare the lake's manifest with the bucket's copy before any command. Where the difference is damage on the lake, follow the row below. Waiting never clears this |
| `TornLedger`, `LedgerNotUtf8`, `ManifestError`, or no whole entry | The lake's own `manifest.jsonl` is damaged | Do not run `first-upload`, whatever a refusal names, because where it runs it re-baselines the bucket onto the damaged bytes. No repair is written yet, and [#447](https://github.com/l3a0/marketlake/issues/447) owns it |
| Any other exception's name | The check itself failed | Its stack trace is in the `com.marketlake.eod-sweep` journal |

The check never holds the evening upload back, so a damaged manifest may already have reached the
bucket by the time the page is read. A replaced copy stays readable as a noncurrent version for
about 30 days.

The page says the bucket holds what the manifest records. A capture whose manifest append a
crash lost is known only by its file, so this check says nothing about it.

#### Drill the page and the two checks

The `live` lifecycle rule relies on both `compaction` and `evening-upload` reaching the
phone. So run these three parts once, after the deploy that carries `--bucket-check`, and
post each push's arrival time on [#996](https://github.com/l3a0/marketlake/issues/996) and on
[PR #997](https://github.com/l3a0/marketlake/pull/997). [#996](https://github.com/l3a0/marketlake/issues/996)
records which parts have run. None of them touches the lake or writes to the bucket.

Each check goes down at a deadline that already includes its grace.

1. `compaction` goes down at about 17:00. Its schedule is 13:30 on weekdays and its grace is
   3 hours 30 minutes.
2. `evening-upload` goes down at about 20:30. Its schedule is 18:30 on weekdays and its grace
   is 2 hours.

Each check's page in healthchecks shows its schedule and grace, so read both before
starting. A push that has not arrived a few minutes after that deadline means that alarm
failed, which is the finding the drill exists for. The `live` rule has been in force since
2026-11-07, so a failed alarm does not hold anything back. Post it on
[#996](https://github.com/l3a0/marketlake/issues/996) for the owner, who decides whether to
stop the rule as
[Stop the live rule, or read a live segment back](#stop-the-live-rule-or-read-a-live-segment-back)
says. healthchecks.io pushes once when a check goes down and once when it comes back up, so
each down check sends one `is DOWN` push and nothing more until its `is UP`.

**Part 1, the page.** Run this as `ubuntu` on the VM at any hour it is up. It copies the
manifest to a scratch directory, adds one file the bucket has never held, and points a copy of
the config at the scratch directory, so the real bucket read and the real ntfy send run
against a lake nothing else reads. `mktemp -d` makes the directory private, which the config
copy's secrets need.

```bash
D="$(mktemp -d)" && wc -l /srv/marketlake/manifest.jsonl && cp /srv/marketlake/manifest.jsonl "$D/" && echo '{"partition": "chains/ticker=DRILL/date=2026-01-02.parquet", "source": "drill", "sha256": "0000000000000000000000000000000000000000000000000000000000000000", "rows": 0, "fetched_at": null}' >> "$D/manifest.jsonl" && sed "s|^lake_root:.*|lake_root: $D|" ~/.config/marketlake/config.yaml > "$D/config.yaml"
```

```bash
~/marketlake/.venv/bin/python -m lake.sweep --config "$D/config.yaml" --bucket-check; rm -rf "$D"
```

It exits 1 and prints `sweep: bucket copy behind: 1 captured file, oldest 2026-01-02`. The
phone shows `Capture at risk: captured data not in the bucket` at priority 5. Post the line count
the first command printed too, because the read's memory grows with it and no alarm watches it.

**Part 2, `compaction`.** On a regular session day, not a half day, point `backup_target`
somewhere the upload cannot use, after the 16:20 fill and before the 16:30 run. The seal still runs, and the upload then
stops before any PUT, so the ping never goes. No capture cycle runs in that window. The
daemon read its live upload's target at startup, so the edit does not reach it.

```bash
cp -p ~/.config/marketlake/config.yaml ~/.config/marketlake/config.yaml.drill && sed -i 's|^backup_target: s3://\([^/]*\)/.*|backup_target: s3://\1/lake-drill|' ~/.config/marketlake/config.yaml && grep '^backup_target' ~/.config/marketlake/config.yaml
```

Confirm the line it prints ends in `/lake-drill`, because a `sed` that matches nothing still
exits 0. Stay logged in until the restore, because a daemon that started with this edit in
place would send the next session's segments under the wrong prefix. Put it back once the
run has ended, which takes a few minutes, and before 18:30, because the sweep and the evening
upload read the same key.

```bash
mv ~/.config/marketlake/config.yaml.drill ~/.config/marketlake/config.yaml && grep '^backup_target' ~/.config/marketlake/config.yaml
```

The check goes down at about 17:00. Record the push. The evening upload then carries the
day, so nothing stays behind. The check comes back up on the next compaction run that
uploads. The daemon runs a day's compaction a minute after close+15, and a daemon started
later than that runs it on its second minute. So any daemon start that evening, such as a
VM started by hand or a deploy that restarts the daemon, clears the check within a few
minutes. A deploy of the commit already running restarts nothing. Otherwise the next
weekday's run clears it: close+15 on a session day, or 16:30 on a holiday.

**Part 3, `evening-upload`.** On another session day, run the same two commands around the
18:30 sweep: the edit at about 18:25, and the restore once the upload has stopped. Stay
logged in until the restore's `grep` prints the real prefix, because the VM can power off from
18:45 once no terminal is logged in, and this edit would then reach the next morning's daemon.

1. The sweep's bucket check runs before its walks, so `Capture at risk: bucket copy not
   checked` reaches the phone within about a minute of 18:30. Its body gives the reason
   `the bucket holds no usable manifest copy`. This drills that page too.
2. Wait for the upload's own line before the restore. The upload reads the config only after
   the sweep's walks, so a restore made by the clock can let it succeed and leave the check
   untested. Watch for the sweep's `sweep: handing off to` line, then the upload's
   `compact: the bucket holds no manifest.jsonl, so the nightly upload has no watermark`.

   ```bash
   journalctl -u com.marketlake.eod-sweep -f
   ```

   That second line names `first-upload`. Do not run it, because against `lake-drill` it
   would write the lake to the bucket.
3. Any of three signs means the sweep itself failed, and such a run proves nothing about
   `evening-upload`. Restore at once and run Part 3 again on another session day.
   1. A `sweep: no hand-off to compaction:` line.
   2. A systemd line that the unit failed, such as `Failed with result 'oom-kill'`, which is
      how the sweep that ran out of memory on 2026-11-06 ended. A sweep killed that way
      prints neither of the lines in step 2.
   3. No `compact:` line by about 19:00, when the `eod-sweep` check goes down and pushes.
4. The check goes down at about 20:30. Record both pushes.
5. Only the sweep's hand-off pings `evening-upload`. The daemon's own compaction pings
   `compaction`, so a VM started by hand does not clear this check. It comes back up on the
   next weekday's evening upload, a few minutes after 18:30, and until then a failed upload
   sends no push. Check that it reads up on the next weekday evening.

The next close+15 run carries the evening's bars,
so a restore that night would be a day behind on bars and actions, and on nothing captured.
Hold any deploy while the edit stands, because a deploy renders `config.yaml` again. A
session can approve a deploy, so add the stop entry that `CLAUDE.md`'s "Deployment
approvals" names for as long as the hold lasts.

## Deploy from CI

Since the cutover the VM is the primary capture host, so code merged to `main` has to
reach it, and a deploy at the wrong moment loses captured minutes for good.
`.github/workflows/deploy.yml` asks the VM to deploy each push to `main`, once the run is
approved in
[the `deploy` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=deploy)
([#676](https://github.com/l3a0/marketlake/issues/676)). Nobody logs in and no key is
stored. The design's "Infrastructure, defined" carries the reasoning.

The run takes four steps.

1. It refuses an empty `AWS_DEPLOY_ROLE_ARN`.
2. It skips, with a green summary, when `main` has moved past the run's commit. The newer
   commit's own run deploys it.
3. It assumes `marketlake-deploy` through OIDC.
4. It runs `deploy/send-deploy.sh`. The script finds the one instance tagged
   `marketlake:host = capture` in the states
   [Find the VM's address](#find-the-vms-address) lists. When that instance is running,
   the script sends it the SSM document `marketlake-deploy` with the commit and a
   ten-minute delivery window, and with `overrideWindow` on a run that overrides the
   window, waits for the command to end, and prints one summary.

The VM stops itself once each day's work is done, as [The nightly stop](#the-nightly-stop)
says, so a deploy approved in the evening or at the weekend can find it stopped. The run
then sends nothing and ends on a line that says so. Find the instance's id with
[Find the VM's address](#find-the-vms-address), start it with
[Start a stopped instance](#start-a-stopped-instance), and re-run the job once it runs.
The started VM gets an hour before the stop considers it, and a deploy that starts inside
that hour holds it up until the deploy ends. For longer work, remove the switch as that
section says.

The VM, not the moment of approval, decides whether a deploy is safe. An approval during
the hours it refuses fails the run with exit 3 and names the time a deploy may start. A
re-run after that time asks for approval again, and then deploys. A deploy that cannot
wait for that time overrides the window, as
[Override the deploy window](#override-the-deploy-window) says.

The repository is public, so the run's log and its summary show only the summary line,
`StatusDetails` and `ResponseCode`. The VM keeps the full output in
`/var/lib/marketlake/deploy.log`. This table says what each summary means.

**Table:** What each summary from CI means

| Summary | Exit | What it means |
| --- | --- | --- |
| A line from the table of last lines that `vm-deploy.sh` prints, under [Deploy a commit](#deploy-a-commit) | 0 to 3 | The VM ran the deploy and printed that line. |
| `vm-deploy.sh is missing on the VM, so run the manual first deploy` | 1 | The VM's checkout predates `vm-deploy.sh`. Run step 1 of [The owner's first deploy](#the-owners-first-deploy). |
| `not delivered, so re-run` | 1 | The command never reached the VM, for example while the SSM agent was down. Re-run the job. |
| `not started` | 1 | The command was cancelled before it started. |
| `outcome unknown: ...` | 1 | Compare `HEAD` with `/var/lib/marketlake/deployed` on the VM, and read `deploy.log`. When they differ, re-run the deploy for `HEAD`. |
| `not sent: the VM is stopped. ...` | 1 | The VM stopped itself for the night. Start it as the line says, then re-run the job once it runs. |
| `not sent: the VM is still starting. ...` | 1 | Wait for it to run, then re-run the job. |
| `not sent: ...` | 1 | Nothing reached SSM. The line names the cause: a `GITHUB_SHA` that is not a 40-digit commit, an empty `DEPLOY_DOCUMENT`, `DEPLOY_TAG_KEY` or `DEPLOY_TAG_VALUE`, the error code of a failed `DescribeInstances` or `SendCommand`, the count of instances with the tag when it is not exactly one, a `DescribeInstances` reply that is not an instance id and its state, or a `DEPLOY_OVERRIDE_WINDOW` that is neither `true` nor `false`. |

### Override the deploy window

The window can refuse a deploy for hours. On 2026-11-01 the deploy of
[PR #977](https://github.com/l3a0/marketlake/pull/977) was approved at about 17:20 ET on a
Sunday and refused until 23:30, under the 210-minute margin then in force. A run started
by hand can skip that refusal
([#987](https://github.com/l3a0/marketlake/issues/987)), except during market hours. It
skips nothing else, and it still waits for the owner's approval.

On a session day the VM refuses an overridden deploy from 90 minutes before the open until
the close+15 compaction, which is 08:00 to 16:30 Eastern on a regular day and 08:00 to
13:30 on an early close. A deploy it lets start then ends before the session opens, and
its restart never lands inside the session. So a weekday override can start from 06:30 to
08:00 and from 16:30 to 18:45, and a refusal names the hold it hit.

1. **End any deploy run that waits on approval first.** Every deploy run joins the
   `deploy-vm` concurrency group, and a run waiting on approval holds it. A run started
   while one waits stays pending behind it, and a push to `main` in the meantime cancels
   that pending run. Approve the waiting run, which the window refuses at once with exit
   3, or cancel it.
2. **Start the run with the input.** Before 19:30 ET on a Sunday the VM is stopped, since
   `marketlake-start-sunday` starts it only then, so first start it and wait for it to
   run, as [Start a stopped instance](#start-a-stopped-instance) says. In the Actions tab,
   run the Deploy workflow on `main` with "Skip the VM's deploy window refusal" ticked, or
   run this.

   ```bash
   gh workflow run deploy.yml --repo l3a0/marketlake --ref main -f override_window=true
   ```

3. **Approve it** in [the `deploy` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=deploy),
   as any deploy. A re-run of it keeps the input, so "start the VM, then re-run the job"
   keeps the override too.

The VM still refuses with exit 3 while a job runs, such as the sweep or its upload, and its
restart still waits up to 15 minutes for the busy checks. The restart still refuses to
start within 180 seconds of the next refused span opening. Started inside a span, that is
the span after, so the restart runs once the busy checks clear. Started in the hours before
a span, a restart that cannot start in time ends `not restarted`, and the same run started
again once the span has opened restarts it.

Every last line `vm-deploy.sh` prints then ends `, with the deploy window overridden`, and
the run's log and summary add "This run was started with override_window". The run's name
in the Actions list reads "Deploy main, overriding the deploy window", so the approval
shows which run overrides. A hand run on the VM takes the same flag.

```bash
sudo ~/marketlake/deploy/vm-deploy.sh --sha <sha> --override-window
```

The override needs two things in place first. The `marketlake-deploy` document must carry
its `overrideWindow` parameter, which an infra apply adds, or `SendCommand` fails with
`InvalidParameters`. And the VM must have deployed a commit that carries the flag once,
because the deploy runs the checkout's script before it moves it, and an older script
refuses the flag with its usage line and exit 2. Check the first with the admin profile.

```bash
aws ssm describe-document --name marketlake-deploy --query 'Document.Parameters[].Name' --profile marketlake-admin --region us-east-1
```

It lists `overrideWindow` once the apply has run. Check the second on the VM, where this
prints a count above zero once the checkout carries the flag.

```bash
grep -c -- --override-window ~/marketlake/deploy/vm-deploy.sh
```

Drill it once before an evening that needs it. During the allowed hours, start an override
run for the commit the VM already runs. It skips nothing and restarts nothing, and ends
`deployed: <sha> (already current), with the deploy window overridden`.

After an override that ends `not restarted`, because its bootstrap ran past the next span's
opening, restart with another override run once that span has opened and, on a session
day, once the session hold has ended. An ordinary deploy waits for the window to allow
it, and the daemon runs the old code until then.

To withdraw the override, revert the pull request that added it. A document left with
`overrideWindow` does nothing while its default is `false`.

Its price is the reason the window exists, and `docs/design.md` measures it.

- A deploy over the Sunday canary at 20:00 can make the `sunday` check miss and page.
- Started shortly before a span, such as at 07:55 on a weekday, a failed bootstrap stays
  in place through the span, because its rollback waits like a restart.
- A weekday morning override whose restart cannot start before 07:57 ends `not restarted`.
  The daemon then runs the old code through the session while new processes import the
  moved tree, because the session hold refuses another override until 16:30. Start a
  morning override early enough for the bootstrap to finish first.

### The `deploy` environment and its secret

[The `deploy` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=deploy)
requires the owner's approval, as
[the `infra` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=infra)
does, until the job has run cleanly enough times to drop it.
[#851](https://github.com/l3a0/marketlake/issues/851) holds that decision. Only the owner
creates it or edits it, and the "Deployment approvals" section of
[`CLAUDE.md`](../CLAUDE.md#deployment-approvals-owner-directive-2026-10-06) says who
approves its runs. GitHub
creates a missing environment, with no protection rules, the first time a job names it.
So the owner creates `deploy`, or protects the one a run created, with the same settings
[step 8](#8-create-the-infra-environment) gives `infra`. The `PUT` below does either.

```bash
gh api -X PUT repos/l3a0/marketlake/environments/deploy --input - <<'EOF'
{"prevent_self_review": false,
 "can_admins_bypass": false,
 "reviewers": [{"type": "User", "id": <github-user-id>}],
 "deployment_branch_policy": {"protected_branches": false, "custom_branch_policies": true}}
EOF
```

```bash
gh api -X POST repos/l3a0/marketlake/environments/deploy/deployment-branch-policies -f name=main -f type=branch
```

Read it back as step 8 does, with `deploy` in place of `infra`. The protection must list
`required_reviewers` and `branch_policy`, the branch policies must print `["main"]`, and
`can_admins_bypass` must print `false`.

The deploy role's ARN is a secret on the `deploy` environment, never on the repository.
So a run in an environment nobody protected finds it empty and stops before it assumes
anything. Set it once the bootstrap apply has created the role.

```bash
aws iam get-role --role-name marketlake-deploy --query Role.Arn --output text --profile marketlake-admin | gh secret set AWS_DEPLOY_ROLE_ARN --env deploy --repo l3a0/marketlake
```

```bash
gh secret list --env deploy --repo l3a0/marketlake
```

### The owner's first deploy

A deploy may start, and so may a pull by hand, from 18:45 to 06:30 ET on a weekday
night, all of Saturday, Sunday until 18:00, and from Sunday 23:30 to Monday 06:30. The
first deploy takes seven steps, in order.

1. Pull on the VM inside those hours and run the manual first deploy that
   [Deploy a commit](#deploy-a-commit) describes, so `vm-deploy.sh` exists there.
2. Create the `deploy` environment with the owner as required reviewer, `main` as its
   only deployment branch, and admin bypass off, as
   [The `deploy` environment and its secret](#the-deploy-environment-and-its-secret)
   says. Leave self-review allowed, since the owner merges.
3. Apply `infra/bootstrap/` from `main`, per
   [Changing the bootstrap](#changing-the-bootstrap). Then set `AWS_DEPLOY_ROLE_ARN` as
   a secret on `deploy`.
4. Approve the waiting run in
   [the `infra` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=infra)
   that the merge of [PR #854](https://github.com/l3a0/marketlake/pull/854) queued, which
   creates the document, outside 09:25 to 16:15 ET.
5. Approve the run that the merge queued in
   [the `deploy` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=deploy),
   inside the hours above, and read its
   summary.
6. Check what only the VM can show.
   1. Confirm that this command prints `KillMode=process`.

      ```bash
      systemctl show -p KillMode snap.amazon-ssm-agent.amazon-ssm-agent.service
      ```

   2. Confirm that this command prints the format the busy check parses.

      ```bash
      systemctl list-units --type=service --all --no-legend --plain 'com.marketlake.*'
      ```

   3. Start a hand run, and from a second shell send SIGKILL to the wrapper's process
      group, as SSM's timeout would. Then confirm that `marketlake-deploy.service` runs
      to the end, that `/var/lib/marketlake/deployed` names the sha, that
      `journalctl -u marketlake-deploy` holds no deploy output, and that `deploy.log`
      shows the run.
7. Check what IAM allows, from an admin session. Read the role's ARN, the VM's instance id
   and the account into shell variables, so no command prints them.

   ```bash
   role="$(aws iam get-role --role-name marketlake-deploy --query Role.Arn --output text --profile marketlake-admin)"
   ```

   ```bash
   instance="$(aws ec2 describe-instances --filters Name=tag:marketlake:host,Values=capture Name=instance-state-name,Values=running --query 'Reservations[].Instances[].InstanceId' --output text --profile marketlake-admin --region us-east-1)"
   ```

   ```bash
   account="$(aws sts get-caller-identity --query Account --output text --profile marketlake-admin)"
   ```

   `ssm:SendCommand` with `AWS-RunShellScript` must print `implicitDeny`.

   ```bash
   aws iam simulate-principal-policy --policy-source-arn "$role" --action-names ssm:SendCommand --resource-arns "arn:aws:ssm:us-east-1::document/AWS-RunShellScript" --query 'EvaluationResults[].EvalDecision' --output text --profile marketlake-admin
   ```

   With `marketlake-deploy`, a send to the VM must be allowed only with the tag in the
   context. The first command must print `allowed` and the second `implicitDeny`.

   ```bash
   aws iam simulate-principal-policy --policy-source-arn "$role" --action-names ssm:SendCommand --resource-arns "arn:aws:ec2:us-east-1:$account:instance/$instance" --context-entries "ContextKeyName=ssm:resourceTag/marketlake:host,ContextKeyValues=capture,ContextKeyType=string" --query 'EvaluationResults[].EvalDecision' --output text --profile marketlake-admin
   ```

   ```bash
   aws iam simulate-principal-policy --policy-source-arn "$role" --action-names ssm:SendCommand --resource-arns "arn:aws:ec2:us-east-1:$account:instance/$instance" --query 'EvaluationResults[].EvalDecision' --output text --profile marketlake-admin
   ```

   The same send on the document must print `allowed`.

   ```bash
   aws iam simulate-principal-policy --policy-source-arn "$role" --action-names ssm:SendCommand --resource-arns "arn:aws:ssm:us-east-1:$account:document/marketlake-deploy" --query 'EvaluationResults[].EvalDecision' --output text --profile marketlake-admin
   ```

   The trust's `ref` condition is proven only by the live run in step 5, as it is for
   the apply role.

## The cost and usage export

The hosted lake runs on AWS, and until this export nothing showed what it costs
([#911](https://github.com/l3a0/marketlake/issues/911)).
[#912](https://github.com/l3a0/marketlake/issues/912) adds AWS Data Exports' cost and
usage report, in its CUR 2.0 form, delivered as Parquet to a bucket of its own. The
export is named `marketlake-cost` and writes under the prefix `cur`, so its data lands at
`cur/marketlake-cost/data/BILLING_PERIOD=YYYY-MM/`. It refreshes up to three times a day
and rewrites the month's files in place. The VM's instance role may list and read under
`cur/`, and the instance carries the tag `marketlake:cost-export`, valued
`s3://<billing-bucket>/cur/marketlake-cost`, which
[#913](https://github.com/l3a0/marketlake/issues/913)'s nightly read uses.

The owner keeps every month of the raw export indefinitely, so the bucket keeps
versioning off and no rule expires its objects. The bucket and the export carry
`prevent_destroy`. Every argument of the export except its query forces a replacement,
so a change that would delete and recreate the export fails the plan instead.

### The owner's steps, in order

1. Create the `BILLING_BUCKET` repository secret with the billing bucket's name, as
   [step 9](#9-set-the-secrets-and-the-variables) shows. The plan job refuses an empty
   secret, so the pull request's plan fails until it exists.
2. Add a `billing_bucket` line to `bootstrap.tfvars` and to `live.tfvars`. A rebuild
   that writes both files with [step 4](#4-write-the-four-input-files) has the line
   already. On the laptop that wrote them before
   [#912](https://github.com/l3a0/marketlake/issues/912), each command below appends the
   line, so run each once. A second run adds a second line for the same name, which
   OpenTofu refuses.

   ```bash
   printf 'billing_bucket = "%s"\n' "<billing-bucket>" >> ~/.config/marketlake/infra/bootstrap.tfvars
   ```

   ```bash
   printf 'billing_bucket = "%s"\n' "<billing-bucket>" >> ~/.config/marketlake/infra/live.tfvars
   ```

3. Apply the bootstrap change from an admin session, as
   [Changing the bootstrap](#changing-the-bootstrap) says. Its plan changes the plan
   role's and the apply role's inline policies in place, and adds the plan role's second
   policy, `read-cost-export`. The apply role cannot create the bucket or the export
   until this lands.
4. The infra pull request's merge starts two runs, the infra apply and a deploy, each
   waiting on approval. Approve the run in
   [the `infra` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=infra)
   first, outside 09:25 to 16:15 ET. It creates the bucket, its policy, the export, the
   read grant and the tag. Approve the run in
   [the `deploy` environment](https://github.com/l3a0/marketlake/deployments/activity_log?environments_filter=deploy)
   after the apply finishes, inside the deploy hours that
   [The owner's first deploy](#the-owners-first-deploy) lists, so the deploy's render
   reads the new tag. A deploy that runs first renders no `cost_export` key, and the key
   then waits for the next deploy.
5. If the apply fails after the export exists in AWS, follow
   [Recover an export the apply left outside state](#recover-an-export-the-apply-left-outside-state)
   before running anything else.
6. Confirm that the next infra plan shows no change to the export. Start a manual run.

   ```bash
   gh workflow run infra.yml --repo l3a0/marketlake --ref main
   ```

   Its job summary must not list `aws_bcmdataexports_export.cost`. A plan that fails
   with "Resource instance cannot be destroyed" on the export means `GetExport` returned
   a table configuration other than the code's. Read what it returned, as in
   [Recover an export the apply left outside state](#recover-an-export-the-apply-left-outside-state),
   and change `table_configurations` in `infra/live/billing.tf` to match it in a pull
   request. Leave the run waiting, or let it fail, rather than approve a replacement.
7. Once [#913](https://github.com/l3a0/marketlake/issues/913) is deployed, confirm that
   the VM's `config.yaml` carries the key. On the VM, this prints one line.

   ```bash
   grep '^cost_export:' ~/.config/marketlake/config.yaml
   ```

   AWS documents no delay for a new tag to reach instance metadata, so a deploy soon
   after the apply can read no tag and leave the key out. The next deploy adds it.
8. Wait for the first delivery, which can take up to 24 hours after the export is
   created. From an admin session, this lists what the export has written.

   ```bash
   aws s3 ls "s3://<billing-bucket>/cur/marketlake-cost/" --recursive --profile marketlake-admin
   ```

### Recover an export the apply left outside state

The provider records the export in the state only after AWS reports it healthy. A
create whose wait fails, on a refused `GetExport`, a 30-minute timeout or an unhealthy
status, leaves the export in AWS and outside the state. The next apply then calls
`CreateExport` again with the same name, and AWS refuses it, because export names are
unique. So do not just re-run the workflow. Either adopt the export into the state or
delete it, both from an admin session.

Read the export's ARN first. It carries the account id, so never paste it into an issue
or a comment. It is `<export-arn>` below.

```bash
aws bcm-data-exports list-exports --query "Exports[?ExportName=='marketlake-cost'].ExportArn" --output text --profile marketlake-admin --region us-east-1
```

To see what AWS holds, including the table configurations `GetExport` returns, read
the export whole.

```bash
aws bcm-data-exports get-export --export-arn "<export-arn>" --profile marketlake-admin --region us-east-1
```

To adopt it, make a worktree at `main`'s head and initialize it, as
[Apply `infra/live/` from the laptop](#apply-infralive-from-the-laptop) does, then
import the export by its ARN.

```bash
AWS_PROFILE=marketlake-admin tofu -chdir="$HOME/marketlake-infra-main/infra/live" import -var-file="$HOME/.config/marketlake/infra/live.tfvars" aws_bcmdataexports_export.cost "<export-arn>"
```

To delete it instead, run this. The apply role holds no `DeleteExport`, since the export
carries `prevent_destroy`.

```bash
aws bcm-data-exports delete-export --export-arn "<export-arn>" --profile marketlake-admin --region us-east-1
```

Either way, start a new run with step 11's
`gh workflow run infra.yml --repo l3a0/marketlake --ref main`, and approve it as in
[step 11](#11-merge-approve-and-confirm-nothing-is-left-to-change).

One failure lands in state rather than outside it. `billing.tf` sets the five table
configuration keys the provider's own tests read back. AWS's table dictionary now
documents two more, `INCLUDE_CAPACITY_RESERVATION_DATA` and
`INCLUDE_IAM_PRINCIPAL_DATA`. If `GetExport` returns either, the apply ends with
"Provider produced inconsistent result after apply", the export is in state, and the next
plan wants to replace it, which `prevent_destroy` refuses. Read the export whole with the
`get-export` command above, add each key it returns to `table_configurations` with the
value AWS returned, and open a pull request. Nothing is lost, because the export never
left AWS.

## The runtime's read of the bucket

Each ithildin-runtime environment's data worker reads the lake from its own AWS account, so
the bucket's policy names that worker's role
([#1051](https://github.com/l3a0/marketlake/issues/1051)). The README's
[Read the bucket from another AWS account](../README.md#read-the-bucket-from-another-aws-account)
says what a reader may read, and `infra/live/bucket.tf` declares it. The role ARNs name the
runtime's accounts, so they live in the `RUNTIME_READERS` secret rather than in a tracked file.
The secret holds a JSON object from environment to role ARN, and only `shadow` and `paper`
are accepted. `{}` declares no policy.

### Why the laptop applies the policy

A bucket policy can grant any role in this account, not only another account's, and
inside one account its Allow is enough on its own. A policy CI could write could therefore
grant the plan role, which every unreviewed branch assumes, a delete or a versioning change.
So the apply role holds no `s3:PutBucketPolicy` or `s3:DeleteBucketPolicy` on the backup
bucket, and the owner applies the policy from the laptop, as with the bucket's versioning.
CI still plans it from the secret, so the secret, the laptop's `live.tfvars` line and the
applied policy hold one map. While they differ, a CI apply plans a change to
`aws_s3_bucket_policy.backup` and fails on `s3:PutBucketPolicy`, leaving the policy as it
was, though the plan's other changes still apply.

Three guards remain.

1. The owner's admin session stands between a session on the laptop and the policy, as it
   already does for the bucket's versioning.
2. The deny list in `.claude/settings.json`, new with this change, refuses a session the
   commands that write the bucket's policy, versioning, lifecycle, public access block,
   ACL, ownership or Object Lock, and those that delete or move objects or remove the
   bucket. It also refuses the IAM writes that would grant a role the same reach, deleting
   a volume, and `tofu apply`, `tofu destroy` and `tofu state push`. It reads command text,
   so a command built another way gets past it. So does the `aws-mcp` server's
   `run_script` tool, which calls AWS with the same login, and which the owner chose to
   keep allowed. It leaves the admin
   profile's reads and the VM's start to the skills that use them, `reauth-vm` and
   `open-vm-dashboard`.
3. An approved apply can still recreate the instance role with any trust and policy, which
   the design's infrastructure prices name, so the review and the approval guard that.

### The owner's steps, in order

The commands that name the backup bucket read its name from the laptop's `live.tfvars`, so
each runs as written and the name never reaches the screen.

Each apply below follows the rules for every infra apply: apply or approve outside 09:25 to
16:15 ET on a session day, as
[Replace the instance, and the approval window](#replace-the-instance-and-the-approval-window)
says, and start a stopped VM first, as [Start a stopped instance](#start-a-stopped-instance)
says. A changed secret also leaves the next CI apply for the owner rather than a session,
under `CLAUDE.md`'s "Deployment approvals".

1. Check that the bucket has no policy set by hand, because the first apply that declares
   one replaces the whole policy. The command should answer `NoSuchBucketPolicy`. If it
   prints a policy, stop and fold that policy into `infra/live/bucket.tf` first.

   ```bash
   aws s3api get-bucket-policy --bucket "$(sed -nE 's/^backup_bucket *= *"([^"]+)".*/\1/p' ~/.config/marketlake/infra/live.tfvars)" --profile marketlake-admin --region us-east-1
   ```

2. Set `RUNTIME_READERS` to `{}`, as step 9 of the first run shows, and give
   `live.tfvars` the same line. Until the secret exists every plan and apply fails at the
   empty-secret check, including the pull request's own plan. Without the line a laptop
   plan stops and asks for the value. Run the append once.

   ```bash
   printf 'runtime_readers = %s\n' '{}' >> ~/.config/marketlake/infra/live.tfvars
   ```

3. Merge, and approve the push's infra apply. It changes nothing while the map is empty.
4. Once an environment's account exists and its data worker role's ARN is known, edit the
   `runtime_readers` line in `~/.config/marketlake/infra/live.tfvars` to hold the map.
   Name every reader each time. With only shadow's account in place, the line reads
   `runtime_readers = {"shadow":"<shadow-role-arn>"}`, and with both it names both.
5. Put the same map in the secret first, so a CI apply that runs before the laptop's fails
   on a policy the secret already intends, and the remedy is to finish step 6. With only
   shadow, the command is this one.

   ```bash
   printf '%s' '{"shadow":"<shadow-role-arn>"}' | gh secret set RUNTIME_READERS --repo l3a0/marketlake
   ```

6. Plan and apply `infra/live/` from the laptop at `main`'s head, as
   [Apply `infra/live/` from the laptop](#apply-infralive-from-the-laptop) says. The plan
   should show `aws_s3_bucket_policy.backup` created or updated and nothing else. If it
   shows anything else, stop and find out why before applying.
7. Check that the applied policy grants what was intended. The plan summary prints no
   values, so this read, in the owner's terminal only, is what shows who may read and how.

   ```bash
   aws s3api get-bucket-policy --bucket "$(sed -nE 's/^backup_bucket *= *"([^"]+)".*/\1/p' ~/.config/marketlake/infra/live.tfvars)" --profile marketlake-admin --region us-east-1 --query Policy --output text | jq '.Statement[] | {Sid, Principal, Action, Condition}'
   ```

A role that does not exist yet is not an error, because the statements name the account and
match the role by its ARN. The runtime's drill of its three reads is what notices a grant
that went missing.

### When a run fails on the readers

While the secret holds a value OpenTofu refuses, every Infra run fails, a revert's and a
replacement's included, so set it again before anything else. None of these errors prints
a value.

- "runtime_readers takes only the keys shadow and paper." or "Each runtime_readers value
  must be an IAM role ARN" means a key or an ARN is wrong.
- An error on `<value for var.runtime_readers>` followed by "is not set" means the secret
  does not parse.
- "Invalid value for input variable" or "Unsuitable value for var.runtime_readers" with
  "map of string required" or "string required" means the secret parses but is not an
  object whose values are strings.
- An AccessDenied on `s3:PutBucketPolicy` or `s3:DeleteBucketPolicy` in a CI apply means
  the applied policy differs from the secret. Decide which map is intended first. If the
  secret changed in step 5 and the laptop apply has not run, finish step 6. If step 7's
  read shows a statement other than each reader's `DataWorkerRead` and `DataWorkerList`,
  someone edited the policy by hand, and a laptop apply from `main`'s head overwrites it.
- "Invalid principal in policy" at the laptop apply means an ARN names an account that does
  not exist. S3 keeps the policy it had. Take that environment out of the line and the
  secret.
- "runtime_readers names a role in this account" means an ARN names a role here, which
  reads the bucket through its own policy instead.

A secret cannot be read back. The applied map is in the bucket's policy, which step 7 prints.

### Remove a reader, or take the change back

1. To remove a reader, set the secret and the `live.tfvars` line to the map without it, or
   to `{}`, then apply from the laptop as in step 6. An empty map deletes the policy.
2. To cut a reader off during a session, when the approval window forbids an apply, set
   the secret and the `live.tfvars` line first, then delete the policy from an admin
   session. This removes every reader's grant, not only the one cut off, so a remaining
   reader halts until the laptop applies the line, after 16:15 ET. Tell the runtime's owner
   which environments will halt. Nothing in capture or the upload reads the bucket's
   policy, so this is safe while the VM runs.

   ```bash
   aws s3api delete-bucket-policy --bucket "$(sed -nE 's/^backup_bucket *= *"([^"]+)".*/\1/p' ~/.config/marketlake/infra/live.tfvars)" --profile marketlake-admin --region us-east-1
   ```

3. To revert this change, set the secret and the line to `{}` and apply from the laptop
   first, so no policy is left, then merge the revert. After the merge, delete the
   `runtime_readers` line from `live.tfvars` and the secret.

   ```bash
   gh secret delete RUNTIME_READERS --repo l3a0/marketlake
   ```

## The broker key drill's role

ithildin-runtime keeps each environment's broker key in that environment's own AWS
account, and its drill "Reading the broker key" shows that no principal but execution's
role can read it. The drill's step from another account needs a role there that is allowed
to try the read, so that a refusal can only come from the key's account. A role whose own
policy grants no `ssm:` read is refused by this account first, with the same
`AccessDeniedException`, and the drill would pass while testing nothing.
`marketlake-key-read-drill` is that role for this account
([#1060](https://github.com/l3a0/marketlake/issues/1060)). The drill's side is
[Drill reading the broker key](https://github.com/l3a0/ithildin-runtime/blob/main/docs/what-a-person-runs.md#drill-reading-the-broker-key)
in ithildin-runtime.

**Table:** What the drill role holds

| Part | What it says |
| --- | --- |
| Trust | the account that holds `<ithildin-owner-arn>`, as long as the caller is that user, by `aws:PrincipalArn` |
| Allow | `ssm:GetParameter`, `ssm:GetParameters` and `ssm:GetParameterHistory` on `/ithildin/*/broker/key` in any account and any region |
| Deny | every `kms:` and `sts:` action, so it decrypts nothing and assumes no other role |

The trust names `ithildin-owner` because AWS refuses an assume from a root sign-in, and
the owner's sign-in to this account under `marketlake-admin` is its root user.
`ithildin-owner` signs in through the browser with MFA and keeps no key on disk. No CI
role, no role in this account and no user in this account can assume it, and a plan that
names a user here, such as `marketlake-command`, stops on a precondition. The trust does
admit any process on the laptop that names the profile while the owner's `aws login`
session lasts, as `ithildin-owner`'s other profiles do. It checks only the user's ARN,
so it would also admit an access key made later for that user. The role lives in the
bootstrap, so no CI apply can write its policy.

The drill reads with `WithDecryption` false, so the Deny on `kms:` decides none of its
answers. A read that asked for decryption would be refused here, and would prove
nothing about the key's account.

### The owner's steps for the drill role, in order

1. Sign in as `ithildin-owner` and add its ARN to `bootstrap.tfvars`. The second command
   writes the line only when the ARN ends `:user/ithildin-owner` and the file holds no
   such line yet, and otherwise prints `not written` and changes nothing. Where an earlier
   run left a wrong `key_read_drill_principal` line, delete it by hand first.

   ```bash
   aws login --profile ithildin-owner
   ```

   ```bash
   arn=$(aws sts get-caller-identity --profile ithildin-owner --query Arn --output text) && [[ "$arn" == *:user/ithildin-owner ]] && ! grep -q '^key_read_drill_principal' ~/.config/marketlake/infra/bootstrap.tfvars && printf 'key_read_drill_principal   = "%s"\n' "$arn" >> ~/.config/marketlake/infra/bootstrap.tfvars && echo written || echo "not written"
   ```

2. Apply the bootstrap from the pull request's branch, as
   [Changing the bootstrap](#changing-the-bootstrap) says. Expect
   `Plan: 2 to add, 0 to change, 0 to destroy`, which are the role and its policy.
3. In ithildin-runtime's management account, give `ithildin-owner` an inline policy named
   `assume-marketlake-key-read-drill`, beside its `assume-paper-admin`. An assume across
   accounts needs a grant on both sides, so without it the trust matches the user and the
   assume is still refused.

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Action": "sts:AssumeRole",
       "Resource": "arn:aws:iam::<this account id>:role/marketlake-key-read-drill"
     }]
   }
   ```

4. Add a profile to `~/.aws/config` that assumes the role from `ithildin-owner`, in the
   form of the drill's profile for the test account.

   ```ini
   [profile marketlake-key-read-drill]
   role_arn = arn:aws:iam::<this account id>:role/marketlake-key-read-drill
   source_profile = ithildin-owner
   region = us-east-1
   ```

5. Check the assume. Expect an ARN that starts
   `arn:aws:sts::<this account id>:assumed-role/marketlake-key-read-drill/`.

   ```bash
   aws sts get-caller-identity --profile marketlake-key-read-drill --query Arn --output text
   ```

6. Check that this account lets the role's read through, by reading a broker key that
   does not exist in this account. Expect `ParameterNotFound`, which only a read the role
   may make can reach. `AccessDeniedException` means this account refuses the role's own
   read, and the drill's `held` lines from it would prove nothing.

   ```bash
   aws ssm get-parameter --profile marketlake-key-read-drill --region us-east-1 --name "arn:aws:ssm:us-east-1:<this account id>:parameter/ithildin/none/broker/key" --no-with-decryption
   ```

The drill's `outside` step then runs with `--profile marketlake-key-read-drill`, once for
each environment's key, and expects three lines that start `held` and `exit 0`.

### Remove the drill role

Delete both resources from `infra/bootstrap/roles.tf` and the variable from
`infra/bootstrap/variables.tf` in a pull request. The same pull request removes the tests
that name them, or CI fails.

1. In `infra/bootstrap/tests/bootstrap.tftest.hcl`, the run
   `drill_role_is_exactly_the_reviewed_role`, the five runs after it that expect a
   principal to fail, the `key_read_drill_principal` line in the top `variables` block,
   and the drill policy in `no_allow_grants_a_forbidden_action`.
2. In `tests/component/test_infra_config.py`, `key_read_drill` in
   `test_bootstrap_roles_carry_exactly_their_policies`, and
   `test_drill_principal_has_no_default`.

Apply the bootstrap as in step 2, and expect `Plan: 0 to add, 0 to change, 2 to destroy`,
the role and its policy, which is the one plan here that rightly destroys. Then delete
the `key_read_drill_principal` line, the profile, and the inline policy on
`ithildin-owner`. Deleting the policy on `ithildin-owner` alone stops every assume at
once.

## Bootstrap changes already known

[#867](https://github.com/l3a0/marketlake/issues/867) added the role `marketlake-scheduler`, the
apply role's two statements that let it write the start schedules and pass that role, and
a third that passes `marketlake-instance` only to EC2, in place of the unconditioned
`iam:PassRole` that `InstanceRoleWrite` carried. No other issue on the MVP 2 path changed
`infra/bootstrap/`.

[#912](https://github.com/l3a0/marketlake/issues/912), on the MVP 3 path, added the
variable `billing_bucket` and changed both CI roles.

1. The apply role gains five statements, appended after the last one: a Deny on the
   billing bucket's objects, `s3:CreateBucket` and `s3:PutBucketPolicy` on the billing
   bucket, `CreateExport` and `UpdateExport` on the cost and usage table, the primary
   billing view and the account's exports, `GetExport` and `ListTagsForResource` on the
   exports, and `cur:PutReportDefinition`, which any CUR 2.0 export needs.
2. The plan role gains the same Deny, appended to `deny-sensitive-reads`, and a second
   inline policy, `read-cost-export`, which allows `GetExport` and
   `ListTagsForResource` on the exports. `ReadOnlyAccess` holds no `bcm-data-exports:`
   action, so without it every plan after the export exists fails at refresh.

[The cost and usage export](#the-cost-and-usage-export) gives the order of its steps.

[#1060](https://github.com/l3a0/marketlake/issues/1060), on the MVP 4 path, added the
variable `key_read_drill_principal` and the role `marketlake-key-read-drill` with its
policy. It changed neither CI role.
[The broker key drill's role](#the-broker-key-drills-role) gives the order of its steps.

[#704](https://github.com/l3a0/marketlake/issues/704) is deferred. If it is taken up, it
changes `infra/bootstrap/`, where the apply role's trust in `roles.tf` grows to accept a
second environment, and its body gives the order for that change.
