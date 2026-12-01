# The backup bucket, adopted rather than recreated. Each piece carries prevent_destroy,
# and the infrastructure price in docs/design.md's Tradeoffs names which deletions IAM
# still allows. The runtime's read policy at the end is the exception: it is created
# rather than adopted, and carries none.

import {
  for_each = var.adopt_existing ? toset([var.backup_bucket]) : toset([])
  to       = aws_s3_bucket.backup
  id       = each.value
}

resource "aws_s3_bucket" "backup" {
  bucket = var.backup_bucket

  lifecycle {
    prevent_destroy = true
  }
}

import {
  for_each = var.adopt_existing ? toset([var.backup_bucket]) : toset([])
  to       = aws_s3_bucket_versioning.backup
  id       = each.value
}

# Versioning is what keeps an overwritten partition's old copy. The apply role cannot
# change it, so a change here is applied from an admin session.
resource "aws_s3_bucket_versioning" "backup" {
  bucket = aws_s3_bucket.backup.id

  versioning_configuration {
    status = "Enabled"
  }

  lifecycle {
    prevent_destroy = true
  }
}

import {
  for_each = var.adopt_existing ? toset([var.backup_bucket]) : toset([])
  to       = aws_s3_bucket_server_side_encryption_configuration.backup
  id       = each.value
}

resource "aws_s3_bucket_server_side_encryption_configuration" "backup" {
  bucket = aws_s3_bucket.backup.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }

  lifecycle {
    prevent_destroy = true
  }
}

import {
  for_each = var.adopt_existing ? toset([var.backup_bucket]) : toset([])
  to       = aws_s3_bucket_public_access_block.backup
  id       = each.value
}

resource "aws_s3_bucket_public_access_block" "backup" {
  bucket = aws_s3_bucket.backup.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true

  lifecycle {
    prevent_destroy = true
  }
}

import {
  for_each = var.adopt_existing ? toset([var.backup_bucket]) : toset([])
  to       = aws_s3_bucket_lifecycle_configuration.backup
  id       = each.value
}

# Noncurrent versions expire after 30 days under the four paths rewritten every night.
# Partitions keep every version, because with no Object Lock an overwritten
# partition's old version is its only good copy. The fifth rule alone expires current
# objects, the live segments, and docs/design.md's live upload section says why. A test
# compares this whole rule list, so a rule that expires or archives anything else
# changes the test in the same diff.
resource "aws_s3_bucket_lifecycle_configuration" "backup" {
  bucket = aws_s3_bucket.backup.id

  rule {
    id     = "manifest"
    status = "Enabled"

    filter {
      prefix = "lake/manifest.jsonl"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  rule {
    id     = "quarantine"
    status = "Enabled"

    filter {
      prefix = "lake/quarantine.jsonl"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  rule {
    id     = "actions"
    status = "Enabled"

    filter {
      prefix = "lake/actions/"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  rule {
    id     = "journal"
    status = "Enabled"

    filter {
      prefix = "lake/journal/"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  # The bucket is versioned, so the expiry only adds a delete marker and the noncurrent
  # expiry removes the bytes. A rule with days also clears the marker once it stands
  # alone, so no second rule is needed, and S3 refuses expired_object_delete_marker
  # beside days. S3 runs this, so no role needs s3:DeleteObject.
  rule {
    id     = "live"
    status = "Enabled"

    filter {
      prefix = "lake-live/"
    }

    expiration {
      days = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }

  lifecycle {
    prevent_destroy = true
  }
}

# The read each ithildin-runtime environment's data worker holds on the bucket (#1051).
# The runtime's 07-deployment.md, under "Who can read marketlake's bucket", asks for
# s3:GetObject, s3:GetObjectVersion and s3:ListBucket limited to the keys below, and
# README.md's "Read the bucket from another AWS account" publishes what is granted.
#
# Each statement names the environment's account as its principal and limits it to the
# data worker role with aws:PrincipalArn. Naming the role itself would make S3 refuse the
# whole policy while the role does not exist, and S3 stores a named role by its unique
# id, so a role recreated under the same name would lose the read. The prefix condition
# sits in a statement of its own, because a GetObject request carries no s3:prefix and
# the condition would refuse it.
#
# Every statement allows, and none names this account, so the instance role and the
# backup role keep exactly the reads and the put their own policies grant. An empty map
# declares no policy, and removing the last reader deletes it, so it carries no
# prevent_destroy.
#
# The apply role holds no s3:PutBucketPolicy or s3:DeleteBucketPolicy on this bucket.
# Inside one account a bucket policy's Allow is enough on its own, so a policy CI could
# write could grant any role here, the plan role every branch assumes included, a delete
# or a versioning change. So the owner applies this policy from the laptop, as with the
# bucket's versioning. A CI apply whose plan would change it fails on this resource and
# leaves the policy as it was. infra/README.md's "The runtime's read of the bucket" gives
# the steps.
locals {
  # Object keys, relative to the bucket. The sealed partitions, the manifest, every file
  # lake.paths.is_reader_file names, and the live segments, which the live upload writes
  # under lake-live/journal/ alone. Nothing under lake/journal/ or lake/reports/.
  runtime_read_keys = [
    "lake/chains/*",
    "lake/quotes/*",
    "lake/bars/*",
    "lake/manifest.jsonl",
    "lake/quarantine.jsonl",
    "lake/actions/corporate_actions.jsonl",
    "lake/reference/*",
    "lake-live/journal/*",
  ]
}

resource "aws_s3_bucket_policy" "backup" {
  # The length alone, so the plan reveals how many readers there are and nothing else.
  count = nonsensitive(length(var.runtime_readers)) > 0 ? 1 : 0

  bucket = aws_s3_bucket.backup.id

  # A role in this account would gain a read the identity policies never gave it, and
  # this account's roles take their reads from iam.tf alone. The message names no value.
  lifecycle {
    precondition {
      condition     = alltrue([for role in values(var.runtime_readers) : split(":", role)[4] != local.account_id])
      error_message = "runtime_readers names a role in this account, which reads the bucket through iam.tf instead."
    }
  }

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = flatten([
      for environment, role in var.runtime_readers : [
        {
          Sid       = "${title(environment)}DataWorkerRead"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::${split(":", role)[4]}:root" }
          Action    = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource  = [for key in local.runtime_read_keys : "arn:aws:s3:::${var.backup_bucket}/${key}"]
          Condition = { ArnEquals = { "aws:PrincipalArn" = role } }
        },
        {
          Sid       = "${title(environment)}DataWorkerList"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::${split(":", role)[4]}:root" }
          Action    = ["s3:ListBucket"]
          Resource  = "arn:aws:s3:::${var.backup_bucket}"
          Condition = {
            ArnEquals  = { "aws:PrincipalArn" = role }
            StringLike = { "s3:prefix" = local.runtime_read_keys }
          }
        },
      ]
    ])
  })
}
