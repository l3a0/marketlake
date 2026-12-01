# Plan-mode checks on the live configuration, against literals. Every run plans,
# because test cleanup cannot destroy a prevent_destroy resource and still reports
# success. prevent_destroy and ignore_changes are checked by
# tests/component/test_infra_config.py, which reads the .tf files.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "000000000000"
    }
  }

  # The pinned zone, so every run passes the lake volume's precondition. A change to
  # the zone in vm.tf fails every run until this moves with it.
  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-east-1c"]
    }
  }

  # A volume id of the real shape, which the shim writes to bootstrap.conf.
  mock_resource "aws_ebs_volume" {
    defaults = {
      id = "vol-0123456789abcdef0"
    }
  }

  # An instance id of the real shape, which each start schedule's input carries.
  mock_resource "aws_instance" {
    defaults = {
      id = "i-0123456789abcdef0"
    }
  }
}

# The address is from TEST-NET-3, a range reserved for documentation, and the key is not
# a key.
variables {
  backup_bucket   = "example-lake-backup"
  billing_bucket  = "example-billing"
  adopt_existing  = false
  owner_ssh_cidr  = "203.0.113.7/32"
  ssh_public_key  = "ssh-ed25519 AAAAexamplenotakey"
  runtime_readers = {}
}

run "instance_s3_write_half_is_on_by_default" {
  command = plan

  # #638's cutover pull request flipped the default, as the VM becomes the primary. The
  # way back turns it off again and inverts this assert.
  assert {
    condition     = length(aws_iam_role_policy.instance_s3) == 1
    error_message = "marketlake-instance has no S3 write access by default, so the primary VM's nightly upload would be refused."
  }

  # The read half is compared whole, so a write action moved into it fails here even
  # though the two halves together still hold the same six actions.
  assert {
    condition = jsondecode(aws_iam_role_policy.instance_s3_read.policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:ListBucketVersions", "s3:GetBucketVersioning"]
        Resource = "arn:aws:s3:::example-lake-backup"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "arn:aws:s3:::example-lake-backup/*"
      },
    ]
    error_message = "marketlake-instance's read half is not exactly ListBucket, ListBucketVersions and GetBucketVersioning on the bucket and GetObject and GetObjectVersion on its objects."
  }

  assert {
    condition     = aws_iam_role_policy.instance_s3_read.role == aws_iam_role.instance.name
    error_message = "The S3 read half is not on marketlake-instance."
  }

  assert {
    condition     = aws_iam_role_policy.instance_s3_read.name == "backup-bucket-read"
    error_message = "The S3 read half is not named backup-bucket-read."
  }
}

run "instance_s3_write_half_is_absent_when_disabled" {
  command = plan

  variables {
    instance_s3_enabled = false
  }

  # A shadow VM, before the cutover or after the way back, holds no write credential to
  # the primary's bucket.
  assert {
    condition     = length(aws_iam_role_policy.instance_s3) == 0
    error_message = "Turning instance_s3_enabled off leaves marketlake-instance its S3 write half, a write credential on a shadow host."
  }
}

run "instance_s3_write_half_is_put_alone_when_enabled" {
  command = plan

  variables {
    instance_s3_enabled = true
  }

  assert {
    condition     = length(aws_iam_role_policy.instance_s3) == 1
    error_message = "Turning instance_s3_enabled on does not give marketlake-instance its S3 write half."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.instance_s3[0].policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = "arn:aws:s3:::example-lake-backup/*"
      },
    ]
    error_message = "marketlake-instance's write half is not exactly PutObject on the bucket's objects."
  }

  assert {
    condition     = aws_iam_role_policy.instance_s3[0].name == "backup-bucket"
    error_message = "The S3 write half is not named backup-bucket."
  }
}

run "bucket_protections_are_on" {
  command = plan

  assert {
    condition     = aws_s3_bucket_versioning.backup.versioning_configuration[0].status == "Enabled"
    error_message = "The backup's versioning is not Enabled, so an overwritten partition loses its only good copy."
  }

  assert {
    condition = [
      for rule in aws_s3_bucket_server_side_encryption_configuration.backup.rule :
      [for d in rule.apply_server_side_encryption_by_default : d.sse_algorithm]
    ] == [["AES256"]]
    error_message = "The backup's default encryption is not exactly AES256."
  }

  assert {
    condition = [
      aws_s3_bucket_public_access_block.backup.block_public_acls,
      aws_s3_bucket_public_access_block.backup.block_public_policy,
      aws_s3_bucket_public_access_block.backup.ignore_public_acls,
      aws_s3_bucket_public_access_block.backup.restrict_public_buckets,
    ] == [true, true, true, true]
    error_message = "One of the backup's four public access blocks is off."
  }
}

run "instance_role_is_trusted_by_ec2_alone" {
  command = plan

  variables {
    instance_s3_enabled = true
  }

  assert {
    condition = jsondecode(aws_iam_role.instance.assume_role_policy) == {
      Version = "2012-10-17"
      Statement = [{
        Effect    = "Allow"
        Principal = { Service = "ec2.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }]
    }
    error_message = "marketlake-instance's trust is not exactly EC2 assuming the role."
  }

  # The apply role may write only the role named marketlake-instance, so a policy or a
  # profile pointed anywhere else fails the first apply.
  assert {
    condition     = aws_iam_role_policy.instance_s3[0].role == aws_iam_role.instance.name
    error_message = "The S3 write half is not on marketlake-instance."
  }

  assert {
    condition     = aws_iam_instance_profile.instance.role == aws_iam_role.instance.name
    error_message = "The instance profile does not carry marketlake-instance."
  }

  # The apply role may attach the policy only to marketlake-instance, so any other role
  # fails the first apply. A literal role name would also pass here, and the pytest
  # checks that the attachment names the role through its resource.
  assert {
    condition     = aws_iam_role_policy_attachment.instance_ssm.role == aws_iam_role.instance.name
    error_message = "The SSM policy is not attached to marketlake-instance."
  }

  # The apply role may attach exactly this ARN, so any other fails the first apply.
  assert {
    condition     = aws_iam_role_policy_attachment.instance_ssm.policy_arn == "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
    error_message = "The attachment is not AWS's AmazonSSMManagedInstanceCore."
  }
}

run "an_empty_bucket_name_fails_validation" {
  command = plan

  variables {
    backup_bucket  = ""
    billing_bucket = ""
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

# Each policy is compared with its own literal rather than with the other, because step 8
# of #638's cutover dropped s3:PutObject from the backup role alone. The instance role's
# two halves have their own runs above.
run "backup_role_only_reads_the_bucket" {
  command = plan

  variables {
    instance_s3_enabled = true
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.backup.policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:ListBucketVersions", "s3:GetBucketVersioning"]
        Resource = "arn:aws:s3:::example-lake-backup"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "arn:aws:s3:::example-lake-backup/*"
      },
    ]
    error_message = "The marketlake-backup role's policy is not exactly the five reads a restore and a resync need."
  }

  # The two roles differ in the put alone. The laptop's role holds none, and the instance
  # role's write half, which this run enables, holds it. Making the laptop primary again
  # changes this assert in the same pull request that puts s3:PutObject back on the
  # laptop's role.
  assert {
    condition = (
      !contains(flatten([for s in jsondecode(aws_iam_role_policy.backup.policy).Statement : s.Action]), "s3:PutObject")
      && contains(flatten([for s in jsondecode(aws_iam_role_policy.instance_s3[0].policy).Statement : s.Action]), "s3:PutObject")
    )
    error_message = "marketlake-backup holds s3:PutObject, or marketlake-instance's write half does not, so the laptop could write the primary VM's bucket or the VM could not."
  }

  # The apply role may write only the roles named marketlake-backup and
  # marketlake-token-writer.
  assert {
    condition     = aws_iam_role_policy.backup.role == aws_iam_role.backup.name && aws_iam_role.backup.name == "marketlake-backup"
    error_message = "The bucket policy is not on the role named marketlake-backup, the role the apply role may create."
  }

  assert {
    condition     = aws_iam_role_policy.backup.name == "backup-bucket"
    error_message = "The marketlake-backup role's policy is not named backup-bucket."
  }
}

# No variable is set, so instance_s3_enabled keeps its default. The config read is
# always on, whatever the write half's setting, and a count on this policy would make the
# unindexed references below fail.
run "instance_reads_exactly_the_config_parameters" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role_policy.instance_config_read.policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["ssm:GetParameter", "ssm:GetParameters"]
        Resource = "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"
      },
    ]
    error_message = "marketlake-instance's config read is not exactly GetParameter and GetParameters on /marketlake/config/*."
  }

  assert {
    condition     = aws_iam_role_policy.instance_config_read.role == aws_iam_role.instance.name
    error_message = "The config read policy is not on marketlake-instance."
  }

  assert {
    condition     = aws_iam_role_policy.instance_config_read.name == "config-parameters-read"
    error_message = "The config read policy is not named config-parameters-read."
  }
}

run "token_writer_puts_only_the_token" {
  command = plan

  assert {
    condition     = aws_iam_role.token_writer.name == "marketlake-token-writer"
    error_message = "The token writer is not named marketlake-token-writer, the role the apply role may create."
  }

  assert {
    condition     = aws_iam_role_policy.token_writer.role == aws_iam_role.token_writer.name
    error_message = "The token's put policy is not on marketlake-token-writer."
  }

  assert {
    condition     = aws_iam_role_policy.token_writer.name == "put-schwab-oauth-token"
    error_message = "The token writer's policy is not named put-schwab-oauth-token."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.token_writer.policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["ssm:PutParameter"]
        Resource = "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/schwab-oauth-token"
      },
    ]
    error_message = "marketlake-token-writer's policy is not exactly PutParameter on the token parameter."
  }
}

# A wrong trust is the one mistake CI cannot repair after the merge. The apply role is
# denied iam:UpdateAssumeRolePolicy and never granted iam:DeleteRole, and the plan's step
# summary shows attribute names, never the trust's content. So each trust, and the
# user's policy that gates it, is compared whole.
run "command_roles_trust_only_marketlake_command" {
  command = plan

  assert {
    condition     = aws_iam_user.command.name == "marketlake-command"
    error_message = "The laptop's user is not named marketlake-command, the user the apply role may create."
  }

  assert {
    condition     = aws_iam_user_policy.command.user == aws_iam_user.command.name
    error_message = "The assume policy is not on marketlake-command."
  }

  assert {
    condition     = aws_iam_user_policy.command.name == "assume-command-roles"
    error_message = "marketlake-command's policy is not named assume-command-roles."
  }

  assert {
    condition = jsondecode(aws_iam_user_policy.command.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Effect = "Allow"
          Action = ["sts:AssumeRole"]
          Resource = [
            "arn:aws:iam::000000000000:role/marketlake-backup",
            "arn:aws:iam::000000000000:role/marketlake-token-writer",
          ]
        },
      ]
    }
    error_message = "marketlake-command's policy is not exactly sts:AssumeRole on the two roles."
  }

  assert {
    condition = jsondecode(aws_iam_role.backup.assume_role_policy) == {
      Version = "2012-10-17"
      Statement = [{
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::000000000000:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::000000000000:user/marketlake-command" }
        }
      }]
    }
    error_message = "marketlake-backup's trust is not exactly the account root conditioned on marketlake-command's ARN."
  }

  assert {
    condition = jsondecode(aws_iam_role.token_writer.assume_role_policy) == {
      Version = "2012-10-17"
      Statement = [{
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::000000000000:root" }
        Action    = "sts:AssumeRole"
        Condition = {
          ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::000000000000:user/marketlake-command" }
        }
      }]
    }
    error_message = "marketlake-token-writer's trust is not exactly the account root conditioned on marketlake-command's ARN."
  }
}

run "lifecycle_rules_are_exactly_the_five" {
  command = plan

  # The whole list is compared, so a rule that expires current versions outside the live
  # prefix, archives an object or expires a partition's old copy fails here, and so does
  # a live rule that matches anything under lake/. The Sunday scrub sees neither an
  # archived object nor an expired old copy.
  # Three attributes are computed, and the mock provider fills them with random values,
  # so the comparison sets them to null on both sides. Both sides go through jsonencode,
  # because a typed list never equals a literal tuple.
  assert {
    condition = jsonencode([
      for r in aws_s3_bucket_lifecycle_configuration.backup.rule : merge(r, {
        prefix = null
        filter = [
          for f in r.filter : merge(f, { object_size_greater_than = null, object_size_less_than = null })
        ]
      })
      ]) == jsonencode(concat([
        for rule in [
          ["manifest", "lake/manifest.jsonl"],
          ["quarantine", "lake/quarantine.jsonl"],
          ["actions", "lake/actions/"],
          ["journal", "lake/journal/"],
          ] : {
          id                                = rule[0]
          status                            = "Enabled"
          prefix                            = null
          abort_incomplete_multipart_upload = []
          expiration                        = []
          transition                        = []
          noncurrent_version_transition     = []
          noncurrent_version_expiration     = [{ noncurrent_days = 30, newer_noncurrent_versions = null }]
          filter = [{
            prefix                   = rule[1]
            and                      = []
            tag                      = []
            object_size_greater_than = null
            object_size_less_than    = null
          }]
        }
        ], [{
          id                                = "live"
          status                            = "Enabled"
          prefix                            = null
          abort_incomplete_multipart_upload = []
          # The owner's "weekly should work" sets days. The owner's ruling of 2026-11-05 on
          # PR #997 sets noncurrent days to 90, so a segment can still be read back for months.
          expiration                    = [{ date = null, days = 7, expired_object_delete_marker = false }]
          transition                    = []
          noncurrent_version_transition = []
          noncurrent_version_expiration = [{ noncurrent_days = 90, newer_noncurrent_versions = null }]
          filter = [{
            prefix                   = "lake-live/"
            and                      = []
            tag                      = []
            object_size_greater_than = null
            object_size_less_than    = null
          }]
    }]))
    error_message = "The backup's lifecycle rules are not exactly the four noncurrent expiries and the live prefix's rule."
  }
}

# Every other run uses one bucket name, so a policy that typed it would pass them all.
run "bucket_arns_follow_the_bucket_variable" {
  command = plan

  variables {
    backup_bucket = "other-lake-backup"
  }

  assert {
    condition = [for s in jsondecode(aws_iam_role_policy.backup.policy).Statement : s.Resource] == [
      "arn:aws:s3:::other-lake-backup",
      "arn:aws:s3:::other-lake-backup/*",
    ]
    error_message = "marketlake-backup's policy does not name the bucket backup_bucket names."
  }
}

# An ARN or a name with a space would match an unanchored pattern, and "ab" is one
# character short of S3's minimum.
run "an_arn_fails_validation" {
  command = plan

  variables {
    backup_bucket  = "arn:aws:s3:::example-state"
    billing_bucket = "arn:aws:s3:::example-state"
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

run "a_two_character_bucket_name_fails_validation" {
  command = plan

  variables {
    backup_bucket  = "ab"
    billing_bucket = "ab"
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

run "a_name_with_a_space_fails_validation" {
  command = plan

  variables {
    backup_bucket  = "has space"
    billing_bucket = "has space"
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

# A capital or a slash passes a name S3 refuses and the VM's render cannot use as a tag,
# and 64 characters is one past S3's limit. The two runs above leave the regex's
# character class and its length bound to nothing.
run "a_bucket_name_with_a_capital_fails_validation" {
  command = plan

  variables {
    backup_bucket  = "exAmple-bucket"
    billing_bucket = "exAmple-bucket"
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

run "a_bucket_name_with_a_slash_fails_validation" {
  command = plan

  variables {
    backup_bucket  = "example/bucket"
    billing_bucket = "example/bucket"
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

run "a_sixty_four_character_bucket_name_fails_validation" {
  command = plan

  variables {
    backup_bucket  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    billing_bucket = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }

  expect_failures = [var.backup_bucket, var.billing_bucket]
}

# The mock account id is also what a hard-coded ARN would carry, so plan once under a
# second account. An ARN that does not follow the caller's account names nobody's
# parameter or role, and the VM's read, the token's write and both assumes would be
# refused.
run "parameter_arns_follow_the_callers_account" {
  command = plan

  override_data {
    target = data.aws_caller_identity.current
    values = {
      account_id = "111111111111"
    }
  }

  assert {
    condition = [
      jsondecode(aws_iam_role_policy.instance_config_read.policy).Statement[0].Resource,
      jsondecode(aws_iam_role_policy.token_writer.policy).Statement[0].Resource,
      ] == [
      "arn:aws:ssm:us-east-1:111111111111:parameter/marketlake/config/*",
      "arn:aws:ssm:us-east-1:111111111111:parameter/marketlake/config/schwab-oauth-token",
    ]
    error_message = "A parameter ARN does not name the caller's account."
  }

  # The user's policy and each trust name the account twice, so six ids in all, and
  # every one must be the caller's. Both sides go through jsonencode, because a typed
  # list never equals a literal tuple.
  assert {
    condition = jsonencode(regexall("[0-9]{12}", jsonencode([
      aws_iam_user_policy.command.policy,
      aws_iam_role.backup.assume_role_policy,
      aws_iam_role.token_writer.assume_role_policy,
    ]))) == jsonencode(["111111111111", "111111111111", "111111111111", "111111111111", "111111111111", "111111111111"])
    error_message = "marketlake-command's policy or a command role's trust names an account other than the caller's."
  }
}

# The mock offerings list the pinned zone, so the precondition passes, and the volume
# and the subnet lookup both sit in that zone.
run "lake_volume_sits_in_a_zone_that_offers_the_instance_type" {
  command = plan

  assert {
    condition = [
      aws_ebs_volume.lake.availability_zone,
      data.aws_subnet.default.availability_zone,
    ] == ["us-east-1c", "us-east-1c"]
    error_message = "The lake volume and the instance's subnet are not both in us-east-1c."
  }

  assert {
    condition = [
      aws_ebs_volume.lake.type,
      aws_ebs_volume.lake.encrypted,
      aws_ebs_volume.lake.size,
    ] == ["gp3", true, 30]
    error_message = "The lake volume is not an encrypted 30 GiB gp3 volume."
  }

  assert {
    condition = [
      aws_volume_attachment.lake.volume_id,
      aws_volume_attachment.lake.instance_id,
      aws_volume_attachment.lake.device_name,
      aws_volume_attachment.lake.stop_instance_before_detaching,
    ] == [aws_ebs_volume.lake.id, aws_instance.vm.id, "/dev/sdf", true]
    error_message = "The lake volume is not attached at /dev/sdf with the instance stopped before a detach."
  }
}

# A zone that does not offer instance_type stops the plan at the volume, before a first
# apply could create a volume that no instance in that zone can use.
run "a_zone_without_the_instance_type_fails_the_plan" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type_offerings.instance_type
    values = {
      locations = []
    }
  }

  expect_failures = [aws_ebs_volume.lake]
}

# The zone lookup and the instance must both read instance_type. Otherwise a resize could
# check one type and launch another.
run "zone_lookup_and_instance_follow_instance_type" {
  command = plan

  variables {
    instance_type = "m7g.medium"
  }

  assert {
    condition = jsonencode([
      aws_instance.vm.instance_type,
      data.aws_ec2_instance_type_offerings.instance_type.location_type,
      [for f in data.aws_ec2_instance_type_offerings.instance_type.filter : [f.name, f.values]],
    ]) == jsonencode(["m7g.medium", "availability-zone", [["instance-type", ["m7g.medium"]]]])
    error_message = "The zone lookup and the instance do not follow instance_type."
  }
}

run "security_group_allows_ssh_from_the_owner_and_all_egress" {
  command = plan

  # Differs from the file-level value, so a literal address in vm.tf fails here.
  variables {
    owner_ssh_cidr = "198.51.100.0/24"
  }

  assert {
    condition = [
      for r in aws_security_group.vm.ingress :
      [
        r.from_port, r.to_port, r.protocol, tolist(r.cidr_blocks),
        r.ipv6_cidr_blocks == null, r.prefix_list_ids == null, r.security_groups == null, r.self == null,
      ]
    ] == [[22, 22, "tcp", tolist(["198.51.100.0/24"]), true, true, true, true]]
    error_message = "The ingress is not exactly TCP 22 from owner_ssh_cidr."
  }

  # OpenTofu drops the default egress rule, so without this the daemon is cut off.
  assert {
    condition = [
      for r in aws_security_group.vm.egress :
      [r.from_port, r.to_port, r.protocol, tolist(r.cidr_blocks)]
    ] == [[0, 0, "-1", tolist(["0.0.0.0/0"])]]
    error_message = "The egress is not exactly every protocol to 0.0.0.0/0."
  }

  assert {
    condition     = [aws_security_group.vm.name, aws_security_group.vm.vpc_id] == ["marketlake-vm", data.aws_vpc.default.id]
    error_message = "The security group is not marketlake-vm in the default VPC."
  }
}

run "instance_is_built_as_the_issue_describes" {
  command = plan

  assert {
    condition = [
      aws_instance.vm.metadata_options[0].http_endpoint,
      aws_instance.vm.metadata_options[0].http_tokens,
      aws_instance.vm.metadata_options[0].http_put_response_hop_limit,
    ] == ["enabled", "required", 1]
    error_message = "The instance does not require IMDSv2 tokens with a hop limit of 1."
  }

  # The config render reads marketlake:backup-target from the metadata service, which
  # serves no tag unless this is enabled.
  assert {
    condition     = aws_instance.vm.metadata_options[0].instance_metadata_tags == "enabled"
    error_message = "The instance does not serve its tags through instance metadata, so the config render finds no backup target."
  }

  assert {
    condition     = aws_instance.vm.credit_specification[0].cpu_credits == "unlimited"
    error_message = "The instance's CPU credits are not named unlimited."
  }

  assert {
    condition     = aws_instance.vm.associate_public_ip_address == true
    error_message = "The instance does not ask for a public address, so with no NAT it reaches nothing."
  }

  # Once #868's stop is switched on, the VM powers itself off each night (#865), and a
  # poweroff under "terminate" would delete the instance and its root volume.
  assert {
    condition     = aws_instance.vm.instance_initiated_shutdown_behavior == "stop"
    error_message = "The instance's shutdown behavior is not stop, so a poweroff from inside could terminate it."
  }

  # The buckets are the file-level variables', written out here so the test does not
  # rebuild the tags the way vm.tf and billing.tf build them. #911's "The contract
  # between the halves" fixes marketlake:cost-export's key and value.
  assert {
    condition = aws_instance.vm.tags == tomap({
      Name                       = "marketlake"
      "marketlake:host"          = "capture"
      "marketlake:backup-target" = "s3://example-lake-backup/lake"
      "marketlake:cost-export"   = "s3://example-billing/cur/marketlake-cost"
    })
    error_message = "The instance's tags are not exactly Name, marketlake:host, marketlake:backup-target = s3://example-lake-backup/lake and marketlake:cost-export = s3://example-billing/cur/marketlake-cost."
  }

  assert {
    condition = [
      aws_instance.vm.instance_type,
      aws_instance.vm.iam_instance_profile,
      aws_instance.vm.key_name,
      aws_instance.vm.subnet_id,
      tolist(aws_instance.vm.vpc_security_group_ids),
      ] == [
      "t4g.medium",
      aws_iam_instance_profile.instance.name,
      "marketlake-vm",
      data.aws_subnet.default.id,
      tolist([aws_security_group.vm.id]),
    ]
    error_message = "The instance is not a t4g.medium with marketlake-instance, the marketlake-vm key, the zone's subnet and its group."
  }

  assert {
    condition = [
      aws_instance.vm.root_block_device[0].volume_type,
      aws_instance.vm.root_block_device[0].volume_size,
      aws_instance.vm.root_block_device[0].encrypted,
      aws_instance.vm.root_block_device[0].delete_on_termination,
    ] == ["gp3", 16, true, true]
    error_message = "The root volume is not an encrypted 16 GiB gp3 volume deleted with the instance."
  }

  assert {
    condition     = aws_key_pair.vm.public_key == "ssh-ed25519 AAAAexamplenotakey"
    error_message = "The key pair does not carry ssh_public_key."
  }
}

# The tag follows backup_bucket, so a bucket change reaches the VM with the apply.
run "backup_target_tag_follows_the_bucket" {
  command = plan

  variables {
    backup_bucket = "another-lake-backup"
  }

  assert {
    condition     = aws_instance.vm.tags["marketlake:backup-target"] == "s3://another-lake-backup/lake"
    error_message = "The marketlake:backup-target tag does not follow backup_bucket."
  }
}

# Anyone who can describe the instance can read user_data, so the shim carries the
# owner's name and the volume id, as bootstrap.conf's only two lines, and neither SSH
# input.
run "shim_carries_only_the_owner_and_the_volume_id" {
  command = plan

  assert {
    condition     = strcontains(aws_instance.vm.user_data, "<<'CONF'\nOWNER=ubuntu\nLAKE_VOLUME_ID=vol-0123456789abcdef0\nCONF\n")
    error_message = "The shim does not write exactly OWNER=ubuntu and the lake volume's id to bootstrap.conf."
  }

  assert {
    condition = !anytrue([
      for value in [split("/", var.owner_ssh_cidr)[0], var.ssh_public_key, "AAAAexamplenotakey"] :
      strcontains(aws_instance.vm.user_data, value)
    ])
    error_message = "The shim carries the owner's address or SSH key."
  }
}

# The deploy role may send this document and no other (#676), so the document's patterns
# and its one command are all that stand between a deploy job and root on the VM.
# tests/component/test_deploy_document.py runs the step itself under dash.
run "deploy_document_runs_only_vm_deploy" {
  command = plan

  assert {
    condition = [
      aws_ssm_document.deploy.name,
      aws_ssm_document.deploy.document_type,
      jsondecode(aws_ssm_document.deploy.content).schemaVersion,
    ] == ["marketlake-deploy", "Command", "2.2"]
    error_message = "The deploy document is not the schema 2.2 Command document marketlake-deploy."
  }

  # SSM checks both patterns at the API and on the agent before it substitutes a value
  # into the step, so a looser pattern lets a parameter carry a command.
  assert {
    condition = jsondecode(aws_ssm_document.deploy.content).parameters == {
      sha = {
        type           = "String"
        description    = "The commit to deploy, 40 hex digits."
        allowedPattern = "^[0-9a-f]{40}$"
      }
      notAfter = {
        type           = "String"
        description    = "The epoch second after which the host refuses to start."
        allowedPattern = "^[0-9]{10}$"
      }
      overrideWindow = {
        type          = "String"
        description   = "true skips the host's deploy window refusal, and nothing else."
        allowedValues = ["false", "true"]
        default       = "false"
      }
    }
    error_message = "The deploy document's parameters are not exactly sha and notAfter with their anchored patterns, and overrideWindow with false and true, defaulting to false."
  }

  assert {
    condition = [
      for step in jsondecode(aws_ssm_document.deploy.content).mainSteps :
      [step.action, step.name, step.inputs.timeoutSeconds, length(step.inputs.runCommand), join(",", sort(keys(step.inputs)))]
      ] == [
      ["aws:runShellScript", "deploy", 6000, 1, "runCommand,timeoutSeconds"],
    ]
    error_message = "The deploy document is not one aws:runShellScript step with a 6,000-second timeout and one command."
  }

  # The step's lines, without comments and blank lines, start by setting PATH and the
  # directory, because the agent starts a step in its own directory with its own PATH.
  assert {
    condition = slice([
      for line in split("\n", jsondecode(aws_ssm_document.deploy.content).mainSteps[0].inputs.runCommand[0]) :
      line if trimspace(line) != "" && !startswith(trimspace(line), "#")
      ], 0, 3) == [
      "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
      "export PATH",
      "cd / || exit 2",
    ]
    error_message = "The deploy step does not set its PATH and change to / before anything else."
  }

  # The two commands the step can run, with the three parameters and nothing else
  # substituted. The override's flag goes only on a request that asks for it.
  assert {
    condition = [
      for line in split("\n", jsondecode(aws_ssm_document.deploy.content).mainSteps[0].inputs.runCommand[0]) :
      line if strcontains(line, "{{")
      ] == [
      "if [ \"{{ overrideWindow }}\" = true ]; then",
      "  exec \"$home/marketlake/deploy/vm-deploy.sh\" --override-window --not-after {{ notAfter }} --sha {{ sha }}",
      "exec \"$home/marketlake/deploy/vm-deploy.sh\" --not-after {{ notAfter }} --sha {{ sha }}",
    ]
    error_message = "The deploy step does not run exactly deploy/vm-deploy.sh with --not-after and then --sha, adding --override-window only when asked."
  }

  assert {
    condition     = strcontains(jsondecode(aws_ssm_document.deploy.content).mainSteps[0].inputs.runCommand[0], "conf=/etc/marketlake/bootstrap.conf\n")
    error_message = "The deploy step does not read the owner from bootstrap.conf."
  }
}

# The two schedules that start the VM once #868's stop is switched on (#867). Scheduler
# does not check a target's input until the schedule fires, so the input is compared with
# an exact string under the mocked instance id, and again under a second id below. The
# role's name, the group and the tag condition are compared with infra/bootstrap by
# tests/component/test_infra_config.py, which also checks each start against the roster.
run "start_schedules_start_the_vm_before_capture" {
  command = plan

  assert {
    condition = [
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      [s.name, s.schedule_expression, s.schedule_expression_timezone]
      ] == [
      ["marketlake-start-weekday", "cron(30 7 ? * MON-FRI *)", "America/New_York"],
      ["marketlake-start-sunday", "cron(30 19 ? * SUN *)", "America/New_York"],
    ]
    error_message = "The start schedules are not 07:30 on weekdays and 19:30 on Sunday, in America/New_York."
  }

  assert {
    condition = alltrue([
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      [for w in s.flexible_time_window : w.mode] == ["OFF"]
    ])
    error_message = "A start schedule's flexible time window is not off, so its start can drift."
  }

  assert {
    condition = alltrue([
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      [for t in s.target : [t.arn, t.role_arn, t.input]] == [[
        "arn:aws:scheduler:::aws-sdk:ec2:startInstances",
        "arn:aws:iam::000000000000:role/marketlake-scheduler",
        "{\"InstanceIds\":[\"i-0123456789abcdef0\"]}",
      ]]
    ])
    error_message = "A start schedule does not call ec2:startInstances on the VM alone as marketlake-scheduler."
  }

  # AWS's own limits, written out, so a start that first succeeds late still saves the
  # rest of the session.
  assert {
    condition = alltrue([
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      [
        for t in s.target : [
          for r in t.retry_policy : [r.maximum_event_age_in_seconds, r.maximum_retry_attempts]
        ]
      ] == [[[86400, 185]]]
    ])
    error_message = "A start schedule's retry policy is not 86,400 seconds and 185 attempts."
  }

  # Scheduler's own key needs no KMS grant. A customer key the role cannot use would
  # leave every start failing.
  assert {
    condition = alltrue([
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      s.kms_key_arn == null
    ])
    error_message = "A start schedule sets kms_key_arn."
  }

  # Written out, so a pull request that disables a schedule must edit this test too, and
  # its reviewer sees that the disable is on purpose. Once #868's stop is switched on, a
  # disabled start leaves the VM stopped through the open.
  assert {
    condition = alltrue([
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      s.state == "ENABLED"
    ])
    error_message = "A start schedule is not ENABLED, so it starts nothing."
  }

  # A start date in the future fires nothing until it comes, and an end date fires
  # nothing after it passes. Either applies cleanly and leaves the VM stopped.
  assert {
    condition = alltrue([
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      s.start_date == null && s.end_date == null
    ])
    error_message = "A start schedule sets a start or end date, so on some days it fires nothing."
  }
}

# The input under a second instance id, so a schedule that writes the mocked id in
# literally fails here rather than starting no instance in the account.
run "start_schedules_carry_the_vms_own_id" {
  command = plan

  override_resource {
    target = aws_instance.vm
    values = {
      id = "i-0fedcba9876543210"
    }
  }

  assert {
    condition = [
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      s.target[0].input
      ] == [
      "{\"InstanceIds\":[\"i-0fedcba9876543210\"]}",
      "{\"InstanceIds\":[\"i-0fedcba9876543210\"]}",
    ]
    error_message = "A start schedule's input does not carry the VM's own instance id."
  }
}

# A role ARN naming a hard-coded account id names nobody's role.
run "scheduler_role_arn_follows_the_callers_account" {
  command = plan

  override_data {
    target = data.aws_caller_identity.current
    values = {
      account_id = "111111111111"
    }
  }

  assert {
    condition = [
      for s in [aws_scheduler_schedule.start_weekday, aws_scheduler_schedule.start_sunday] :
      s.target[0].role_arn
      ] == [
      "arn:aws:iam::111111111111:role/marketlake-scheduler",
      "arn:aws:iam::111111111111:role/marketlake-scheduler",
    ]
    error_message = "A start schedule's role ARN does not name the caller's account."
  }
}

# The validations refuse a malformed input with a message that names no value. The
# provider refuses some of these too, but its error prints the address.
run "a_bare_address_and_an_empty_key_fail_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "203.0.113.7"
    ssh_public_key = ""
  }

  expect_failures = [var.owner_ssh_cidr, var.ssh_public_key]
}

# The ingress rule's cidr_blocks takes IPv4 only.
run "an_ipv6_cidr_fails_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "2001:db8::/64"
  }

  expect_failures = [var.owner_ssh_cidr]
}

run "a_cidr_with_host_bits_fails_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "203.0.113.7/24"
  }

  expect_failures = [var.owner_ssh_cidr]
}

# A home address is a /32. A prefix shorter than /16 opens SSH to far more than one
# owner, and 0.0.0.0/0 opens it to everyone.
run "an_open_cidr_fails_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "0.0.0.0/0"
  }

  expect_failures = [var.owner_ssh_cidr]
}

run "a_slash_eight_fails_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "10.0.0.0/8"
  }

  expect_failures = [var.owner_ssh_cidr]
}

run "a_slash_fifteen_fails_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "10.0.0.0/15"
  }

  expect_failures = [var.owner_ssh_cidr]
}

run "a_slash_sixteen_passes_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "10.0.0.0/16"
  }

  assert {
    condition     = [for r in aws_security_group.vm.ingress : tolist(r.cidr_blocks)] == [tolist(["10.0.0.0/16"])]
    error_message = "A /16 does not reach the ingress rule."
  }
}

run "a_slash_twenty_four_passes_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "203.0.113.0/24"
  }

  assert {
    condition     = [for r in aws_security_group.vm.ingress : tolist(r.cidr_blocks)] == [tolist(["203.0.113.0/24"])]
    error_message = "A /24 does not reach the ingress rule."
  }
}

run "a_slash_thirty_two_passes_validation" {
  command = plan

  variables {
    owner_ssh_cidr = "203.0.113.7/32"
  }

  assert {
    condition     = [for r in aws_security_group.vm.ingress : tolist(r.cidr_blocks)] == [tolist(["203.0.113.7/32"])]
    error_message = "A /32 does not reach the ingress rule."
  }
}

# -- the cost and usage export (#912) ---------------------------------------------

# A mock provider never runs the provider's replace logic, so no run here can tell an
# update from a replacement. These runs compare the arguments with the literals #911
# fixes. The pull request that added them carries an offline real-provider plan as the
# evidence that only a query change applies in place, and the first plan after the
# apply shows whether GetExport reads the table configurations back unchanged.
run "cost_export_is_the_export_the_contract_names" {
  command = plan

  assert {
    condition = [
      aws_bcmdataexports_export.cost.export[0].name,
      aws_bcmdataexports_export.cost.export[0].refresh_cadence[0].frequency,
    ] == ["marketlake-cost", "SYNCHRONOUS"]
    error_message = "The export is not marketlake-cost refreshed SYNCHRONOUSLY."
  }

  assert {
    condition = [
      for d in aws_bcmdataexports_export.cost.export[0].destination_configurations[0].s3_destination :
      [d.s3_bucket, d.s3_prefix, d.s3_region, [
        for o in d.s3_output_configurations : [o.output_type, o.format, o.compression, o.overwrite]
      ]]
      ] == [
      ["example-billing", "cur", "us-east-1", [["CUSTOM", "PARQUET", "PARQUET", "OVERWRITE_REPORT"]]],
    ]
    error_message = "The export does not deliver Parquet to cur in the billing bucket, overwriting each period's report."
  }

  # Every key the provider's acceptance tests read back, and no other. A key GetExport
  # does not return, or a value it returns differently, would plan a replacement on
  # every run.
  assert {
    condition = aws_bcmdataexports_export.cost.export[0].data_query[0].table_configurations == tomap({
      COST_AND_USAGE_REPORT = tomap({
        TIME_GRANULARITY                      = "DAILY"
        INCLUDE_RESOURCES                     = "TRUE"
        INCLUDE_SPLIT_COST_ALLOCATION_DATA    = "FALSE"
        INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY = "FALSE"
        BILLING_VIEW_ARN                      = "arn:aws:billing::000000000000:billingview/primary"
      })
    })
    error_message = "The export's table configurations are not exactly the five keys, daily with resource ids, on the primary billing view."
  }

  # The first nine columns are the ones #913's figures read. The rest are kept for later
  # questions, and a change here applies in place.
  assert {
    condition = aws_bcmdataexports_export.cost.export[0].data_query[0].query_statement == join("", [
      "SELECT line_item_usage_start_date, line_item_product_code, line_item_usage_type, ",
      "line_item_resource_id, line_item_line_item_type, line_item_unblended_cost, ",
      "line_item_usage_amount, line_item_currency_code, line_item_usage_account_id, ",
      "identity_line_item_id, identity_time_interval, bill_billing_period_start_date, ",
      "line_item_usage_end_date, line_item_operation, line_item_line_item_description, ",
      "line_item_unblended_rate, pricing_unit, product_servicecode, product_region_code, ",
      "product, resource_tags FROM COST_AND_USAGE_REPORT",
    ])
    error_message = "The export's query is not exactly the 21 columns #913 and #911 list, from COST_AND_USAGE_REPORT."
  }

  assert {
    condition     = aws_bcmdataexports_export.cost.tags == null
    error_message = "The export carries tags, which the apply role has no bcm-data-exports:TagResource to write."
  }
}

# AWS's own policy for an export's bucket, compared whole, so a widened principal, an
# added read or a loosened condition fails here.
run "billing_bucket_lets_only_this_accounts_exports_write" {
  command = plan

  assert {
    condition     = aws_s3_bucket.billing.bucket == "example-billing"
    error_message = "The billing bucket is not named billing_bucket."
  }

  assert {
    condition     = aws_s3_bucket_policy.billing.bucket == aws_s3_bucket.billing.id
    error_message = "The export's policy is not on the billing bucket."
  }

  assert {
    condition = jsondecode(aws_s3_bucket_policy.billing.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid       = "EnableAWSDataExportsToWriteToS3"
          Effect    = "Allow"
          Principal = { Service = ["bcm-data-exports.amazonaws.com"] }
          Action    = ["s3:PutObject"]
          Resource  = "arn:aws:s3:::example-billing/*"
          Condition = {
            ArnLike      = { "aws:SourceArn" = "arn:aws:bcm-data-exports:us-east-1:000000000000:export/*" }
            StringEquals = { "aws:SourceAccount" = "000000000000" }
          }
        },
      ]
    }
    error_message = "The billing bucket's policy is not exactly AWS's: PutObject for bcm-data-exports, for this account's exports alone."
  }
}

# The sweep lists and reads under cur/ and nowhere else in the billing bucket.
run "instance_reads_only_the_cost_export" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role_policy.instance_cost_read.policy).Statement == [
      {
        Effect    = "Allow"
        Action    = ["s3:ListBucket"]
        Resource  = "arn:aws:s3:::example-billing"
        Condition = { StringLike = { "s3:prefix" = ["cur/*"] } }
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "arn:aws:s3:::example-billing/cur/*"
      },
    ]
    error_message = "marketlake-instance's cost read is not exactly ListBucket under cur/ and GetObject on cur/*."
  }

  assert {
    condition     = aws_iam_role_policy.instance_cost_read.role == aws_iam_role.instance.name
    error_message = "The cost read is not on marketlake-instance."
  }

  assert {
    condition     = aws_iam_role_policy.instance_cost_read.name == "cost-export-read"
    error_message = "The cost read is not named cost-export-read."
  }
}

# Every other run uses one billing bucket name, so a policy or a tag that typed it would
# pass them all.
run "billing_names_follow_the_billing_variable" {
  command = plan

  variables {
    billing_bucket = "other-billing"
  }

  assert {
    condition = [
      aws_s3_bucket.billing.bucket,
      aws_bcmdataexports_export.cost.export[0].destination_configurations[0].s3_destination[0].s3_bucket,
      jsondecode(aws_s3_bucket_policy.billing.policy).Statement[0].Resource,
      jsondecode(aws_iam_role_policy.instance_cost_read.policy).Statement[0].Resource,
      jsondecode(aws_iam_role_policy.instance_cost_read.policy).Statement[1].Resource,
      aws_instance.vm.tags["marketlake:cost-export"],
      ] == [
      "other-billing",
      "other-billing",
      "arn:aws:s3:::other-billing/*",
      "arn:aws:s3:::other-billing",
      "arn:aws:s3:::other-billing/cur/*",
      "s3://other-billing/cur/marketlake-cost",
    ]
    error_message = "The billing bucket, the export's destination, a policy or the cost-export tag does not follow billing_bucket."
  }
}

# The mock account id is also what a hard-coded ARN would carry, so plan once under a
# second account. An export or billing view in another account names nothing here.
run "billing_arns_follow_the_callers_account" {
  command = plan

  override_data {
    target = data.aws_caller_identity.current
    values = {
      account_id = "111111111111"
    }
  }

  assert {
    condition = [
      aws_bcmdataexports_export.cost.export[0].data_query[0].table_configurations["COST_AND_USAGE_REPORT"]["BILLING_VIEW_ARN"],
      jsondecode(aws_s3_bucket_policy.billing.policy).Statement[0].Condition,
      ] == [
      "arn:aws:billing::111111111111:billingview/primary",
      {
        ArnLike      = { "aws:SourceArn" = "arn:aws:bcm-data-exports:us-east-1:111111111111:export/*" }
        StringEquals = { "aws:SourceAccount" = "111111111111" }
      },
    ]
    error_message = "The billing view or the bucket policy's condition does not name the caller's account."
  }
}

# -- the runtime's read of the bucket (#1051) ------------------------------------------

# The accounts 111111111111 and 222222222222 stand in for the runtime's, and the
# mocked caller is 000000000000, so a statement naming this account would show.
run "no_runtime_reader_declares_no_bucket_policy" {
  command = plan

  assert {
    condition     = length(aws_s3_bucket_policy.backup) == 0
    error_message = "An empty runtime_readers declares a backup bucket policy, which S3 refuses with no statement."
  }
}

run "runtime_read_policy_is_exactly_the_three_reads" {
  command = plan

  variables {
    runtime_readers = {
      shadow = "arn:aws:iam::111111111111:role/ithildin-shadow-data"
      paper  = "arn:aws:iam::222222222222:role/workers/ithildin-paper-data"
    }
  }

  assert {
    condition     = aws_s3_bucket_policy.backup[0].bucket == aws_s3_bucket.backup.id
    error_message = "The runtime's read policy is not on the backup bucket."
  }

  # The ARNs name the runtime's accounts, which stay off GitHub.
  assert {
    condition     = issensitive(var.runtime_readers)
    error_message = "runtime_readers is not sensitive, so a plan could print a runtime account."
  }

  # A map iterates in key order, so paper's statements come first. Each role's account
  # is the principal, and the role's full ARN, path included, is the condition.
  assert {
    condition = nonsensitive(jsondecode(aws_s3_bucket_policy.backup[0].policy)) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid       = "PaperDataWorkerRead"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::222222222222:root" }
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource = [
            "arn:aws:s3:::example-lake-backup/lake/chains/*",
            "arn:aws:s3:::example-lake-backup/lake/quotes/*",
            "arn:aws:s3:::example-lake-backup/lake/bars/*",
            "arn:aws:s3:::example-lake-backup/lake/manifest.jsonl",
            "arn:aws:s3:::example-lake-backup/lake/quarantine.jsonl",
            "arn:aws:s3:::example-lake-backup/lake/actions/corporate_actions.jsonl",
            "arn:aws:s3:::example-lake-backup/lake/reference/*",
            "arn:aws:s3:::example-lake-backup/lake-live/journal/*",
          ]
          Condition = { ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::222222222222:role/workers/ithildin-paper-data" } }
        },
        {
          Sid       = "PaperDataWorkerList"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::222222222222:root" }
          Action    = ["s3:ListBucket"]
          Resource  = "arn:aws:s3:::example-lake-backup"
          Condition = {
            ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::222222222222:role/workers/ithildin-paper-data" }
            StringLike = { "s3:prefix" = [
              "lake/chains/*",
              "lake/quotes/*",
              "lake/bars/*",
              "lake/manifest.jsonl",
              "lake/quarantine.jsonl",
              "lake/actions/corporate_actions.jsonl",
              "lake/reference/*",
              "lake-live/journal/*",
            ] }
          }
        },
        {
          Sid       = "ShadowDataWorkerRead"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::111111111111:root" }
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource = [
            "arn:aws:s3:::example-lake-backup/lake/chains/*",
            "arn:aws:s3:::example-lake-backup/lake/quotes/*",
            "arn:aws:s3:::example-lake-backup/lake/bars/*",
            "arn:aws:s3:::example-lake-backup/lake/manifest.jsonl",
            "arn:aws:s3:::example-lake-backup/lake/quarantine.jsonl",
            "arn:aws:s3:::example-lake-backup/lake/actions/corporate_actions.jsonl",
            "arn:aws:s3:::example-lake-backup/lake/reference/*",
            "arn:aws:s3:::example-lake-backup/lake-live/journal/*",
          ]
          Condition = { ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::111111111111:role/ithildin-shadow-data" } }
        },
        {
          Sid       = "ShadowDataWorkerList"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::111111111111:root" }
          Action    = ["s3:ListBucket"]
          Resource  = "arn:aws:s3:::example-lake-backup"
          Condition = {
            ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::111111111111:role/ithildin-shadow-data" }
            StringLike = { "s3:prefix" = [
              "lake/chains/*",
              "lake/quotes/*",
              "lake/bars/*",
              "lake/manifest.jsonl",
              "lake/quarantine.jsonl",
              "lake/actions/corporate_actions.jsonl",
              "lake/reference/*",
              "lake-live/journal/*",
            ] }
          }
        },
      ]
    }
    error_message = "The runtime's read policy is not exactly a read and a list statement per environment over the lake's reader keys."
  }

  # The exact compare above already holds these. They say why in terms a reader of a
  # failure can act on: no write, delete or policy action, no Deny that would reach the
  # VM's upload or the backup role, and no statement naming this account.
  assert {
    condition = (
      toset(flatten([for s in nonsensitive(jsondecode(aws_s3_bucket_policy.backup[0].policy)).Statement : s.Action]))
      == toset(["s3:GetObject", "s3:GetObjectVersion", "s3:ListBucket"])
    )
    error_message = "The runtime's read policy grants an action other than s3:GetObject, s3:GetObjectVersion and s3:ListBucket."
  }

  assert {
    condition = alltrue([
      for s in nonsensitive(jsondecode(aws_s3_bucket_policy.backup[0].policy)).Statement :
      s.Effect == "Allow" && !strcontains(s.Principal.AWS, "000000000000")
    ])
    error_message = "The runtime's read policy holds a Deny, or names this account, either of which would change what the VM and the backup role may do."
  }
}

run "runtime_read_policy_follows_the_bucket_variable" {
  command = plan

  variables {
    backup_bucket   = "other-lake-backup"
    runtime_readers = { shadow = "arn:aws:iam::111111111111:role/ithildin-shadow-data" }
  }

  assert {
    condition = [for s in nonsensitive(jsondecode(aws_s3_bucket_policy.backup[0].policy)).Statement : s.Resource] == [
      [for key in ["lake/chains/*", "lake/quotes/*", "lake/bars/*", "lake/manifest.jsonl", "lake/quarantine.jsonl", "lake/actions/corporate_actions.jsonl", "lake/reference/*", "lake-live/journal/*"] : "arn:aws:s3:::other-lake-backup/${key}"],
      "arn:aws:s3:::other-lake-backup",
    ]
    error_message = "The runtime's read policy does not name the bucket backup_bucket names."
  }
}

# The mocked caller's own account, 000000000000, is refused, so the policy cannot become a
# second route for this account's roles.
run "a_role_in_this_account_fails_the_precondition" {
  command = plan

  variables {
    runtime_readers = { shadow = "arn:aws:iam::000000000000:role/marketlake-deploy" }
  }

  expect_failures = [aws_s3_bucket_policy.backup]
}

# Live waits on #985, and the runtime's test environment reads no lake.
run "a_live_reader_fails_validation" {
  command = plan

  variables {
    runtime_readers = { live = "arn:aws:iam::111111111111:role/ithildin-live-data" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_test_reader_fails_validation" {
  command = plan

  variables {
    runtime_readers = { test = "arn:aws:iam::111111111111:role/ithildin-test-data" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_user_arn_fails_validation" {
  command = plan

  variables {
    runtime_readers = { shadow = "arn:aws:iam::111111111111:user/someone" }
  }

  expect_failures = [var.runtime_readers]
}

run "an_account_root_fails_validation" {
  command = plan

  variables {
    runtime_readers = { shadow = "arn:aws:iam::111111111111:root" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_short_account_fails_validation" {
  command = plan

  variables {
    runtime_readers = { paper = "arn:aws:iam::11111111111:role/ithildin-paper-data" }
  }

  expect_failures = [var.runtime_readers]
}

# ArnEquals, like ArnLike, reads * and ? as wildcards, so either would grant every role
# in the account.
run "a_wildcard_role_fails_validation" {
  command = plan

  variables {
    runtime_readers = { shadow = "arn:aws:iam::111111111111:role/*" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_single_character_wildcard_role_fails_validation" {
  command = plan

  variables {
    runtime_readers = { shadow = "arn:aws:iam::111111111111:role/ithildin-shadow-dat?" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_thirteen_digit_account_fails_validation" {
  command = plan

  variables {
    runtime_readers = { paper = "arn:aws:iam::1111111111111:role/ithildin-paper-data" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_role_arn_with_a_leading_space_fails_validation" {
  command = plan

  variables {
    runtime_readers = { paper = " arn:aws:iam::111111111111:role/ithildin-paper-data" }
  }

  expect_failures = [var.runtime_readers]
}

run "a_role_arn_in_another_partition_fails_validation" {
  command = plan

  variables {
    runtime_readers = { paper = "arn:aws-cn:iam::111111111111:role/ithildin-paper-data" }
  }

  expect_failures = [var.runtime_readers]
}

# One good entry does not carry a bad one.
run "one_bad_entry_beside_a_good_one_fails_validation" {
  command = plan

  variables {
    runtime_readers = {
      shadow = "arn:aws:iam::111111111111:role/ithildin-shadow-data"
      paper  = "arn:aws:iam::222222222222:user/someone"
    }
  }

  expect_failures = [var.runtime_readers]
}

run "a_role_arn_with_a_trailing_space_fails_validation" {
  command = plan

  variables {
    runtime_readers = { paper = "arn:aws:iam::111111111111:role/ithildin-paper-data " }
  }

  expect_failures = [var.runtime_readers]
}
