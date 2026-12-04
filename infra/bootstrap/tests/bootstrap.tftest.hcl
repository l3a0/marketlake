# Plan-mode checks on the bootstrap roles, against literals. Every run plans, because
# test cleanup cannot destroy a prevent_destroy resource and still reports success.
# prevent_destroy itself, and each role's exact set of policies, are checked by
# tests/component/test_infra_config.py, which reads the .tf files.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "000000000000"
    }
  }
}

variables {
  state_bucket   = "example-state"
  backup_bucket  = "example-lake-backup"
  billing_bucket = "example-billing"
  adopt_existing = false

  key_read_drill_principal = "arn:aws:iam::222222222222:user/ithildin-owner"
}

run "trust_policies_match_the_oidc_subjects" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role.plan.assume_role_policy).Statement == [{
      Effect    = "Allow"
      Principal = { Federated = "arn:aws:iam::000000000000:oidc-provider/token.actions.githubusercontent.com" }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:l3a0@5200900/marketlake@1346754080:pull_request"
        }
      }
    }]
    error_message = "The plan role's trust is not exactly the pull_request subject with the sts audience."
  }

  assert {
    condition = jsondecode(aws_iam_role.apply.assume_role_policy).Statement == [{
      Effect    = "Allow"
      Principal = { Federated = "arn:aws:iam::000000000000:oidc-provider/token.actions.githubusercontent.com" }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:l3a0@5200900/marketlake@1346754080:environment:infra"
          "token.actions.githubusercontent.com:ref" = "refs/heads/main"
        }
      }
    }]
    error_message = "The apply role's trust is not exactly the infra environment subject on main with the sts audience."
  }

  assert {
    condition = jsondecode(aws_iam_role.deploy.assume_role_policy).Statement == [{
      Effect    = "Allow"
      Principal = { Federated = "arn:aws:iam::000000000000:oidc-provider/token.actions.githubusercontent.com" }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:l3a0@5200900/marketlake@1346754080:environment:deploy"
          "token.actions.githubusercontent.com:ref" = "refs/heads/main"
        }
      }
    }]
    error_message = "The deploy role's trust is not exactly the deploy environment subject on main with the sts audience."
  }

  # deploy.yml asks for an 18,000-second session, and AWS refuses a request longer than
  # the role allows.
  assert {
    condition     = aws_iam_role.deploy.max_session_duration == 18000
    error_message = "The deploy role's session limit is not 18,000 seconds, so the deploy job cannot assume it for its 120 minutes."
  }

  assert {
    condition     = aws_iam_role.deploy.name == "marketlake-deploy"
    error_message = "The deploy role is not named marketlake-deploy."
  }

  # Scheduler alone, and only for a schedule in this account's default group (#867). The
  # apply role cannot edit a trust once it exists, so it must be right at creation.
  assert {
    condition = jsondecode(aws_iam_role.scheduler.assume_role_policy).Statement == [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = {
          "aws:SourceAccount" = "000000000000"
          "aws:SourceArn"     = "arn:aws:scheduler:us-east-1:000000000000:schedule-group/default"
        }
      }
    }]
    error_message = "The scheduler role's trust is not exactly Scheduler, for this account's default schedule group."
  }

  assert {
    condition     = aws_iam_role.scheduler.name == "marketlake-scheduler"
    error_message = "The scheduler role is not named marketlake-scheduler."
  }
}

run "every_deny_is_present" {
  command = plan

  # Each pair is an action and the resource its Deny must cover. A Deny with a
  # Condition does not count, because a condition can switch it off.
  assert {
    condition = alltrue([
      for pair in [
        ["s3:GetObject*", "arn:aws:s3:::example-lake-backup/*"],
        ["ec2:GetConsoleOutput", "*"],
        ["ec2:GetConsoleScreenshot", "*"],
        ["ssm:ListCommands", "*"],
        ["ssm:ListCommandInvocations", "*"],
        ["ssm:GetCommandInvocation", "*"],
        ["ssm:GetParameter", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config"],
        ["ssm:GetParameter", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"],
        ["ssm:GetParameters", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config"],
        ["ssm:GetParameters", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"],
        ["ssm:GetParameterHistory", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config"],
        ["ssm:GetParameterHistory", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"],
        ["ssm:GetParametersByPath", "*"],
        ["s3:GetObject*", "arn:aws:s3:::example-billing/*"],
        ] : anytrue([
          for s in jsondecode(aws_iam_role_policy.plan.policy).Statement :
          s.Effect == "Deny" && try(s.Condition, null) == null
          && contains(flatten([s.Action]), pair[0]) && contains(flatten([s.Resource]), pair[1])
      ])
    ])
    error_message = "The plan role is missing a Deny on backup objects, console output, Run Command output, config parameters or billing objects."
  }

  assert {
    condition = alltrue([
      for pair in [
        ["s3:GetObject*", "arn:aws:s3:::example-lake-backup/*"],
        ["ec2:GetConsoleOutput", "*"],
        ["ec2:GetConsoleScreenshot", "*"],
        ["ssm:ListCommands", "*"],
        ["ssm:ListCommandInvocations", "*"],
        ["ssm:GetCommandInvocation", "*"],
        ["ssm:GetParameter", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config"],
        ["ssm:GetParameter", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"],
        ["ssm:GetParameters", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config"],
        ["ssm:GetParameters", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"],
        ["ssm:GetParameterHistory", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config"],
        ["ssm:GetParameterHistory", "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*"],
        ["ssm:GetParametersByPath", "*"],
        ["s3:DeleteBucket", "*"],
        ["iam:CreateAccessKey", "*"],
        ["iam:CreateLoginProfile", "*"],
        ["iam:CreateServiceSpecificCredential", "*"],
        ["iam:UpdateAssumeRolePolicy", "*"],
        ["ec2:DeleteVolume", "*"],
        ["ec2:ModifySnapshotAttribute", "*"],
        ["ec2:ModifyImageAttribute", "*"],
        ["s3:GetObject*", "arn:aws:s3:::example-billing/*"],
        ] : anytrue([
          for s in jsondecode(aws_iam_role_policy.apply.policy).Statement :
          s.Effect == "Deny" && try(s.Condition, null) == null
          && contains(flatten([s.Action]), pair[0]) && contains(flatten([s.Resource]), pair[1])
      ])
    ])
    error_message = "The apply role is missing one of its Denies."
  }
}

run "no_allow_grants_a_forbidden_action" {
  command = plan

  # The named actions are forbidden outright. Any other wildcard is forbidden too,
  # because `s3:Put*` grants s3:PutBucketVersioning without naming it. `ec2:*` is the
  # one wildcard granted, conditioned on the home region.
  assert {
    condition = !anytrue([
      for s in concat(
        jsondecode(aws_iam_role_policy.plan.policy).Statement,
        jsondecode(aws_iam_role_policy.plan_cost_export_read.policy).Statement,
        jsondecode(aws_iam_role_policy.apply.policy).Statement,
        jsondecode(aws_iam_role_policy.deploy.policy).Statement,
        jsondecode(aws_iam_role_policy.scheduler.policy).Statement,
        jsondecode(aws_iam_role_policy.key_read_drill.policy).Statement,
        ) : s.Effect == "Allow" && (
        can(s.NotAction)
        || length(setintersection(toset(flatten([s.Action])), toset([
          "s3:PutBucketVersioning", "iam:DeleteUser", "iam:DeleteUserPolicy", "iam:*", "s3:*", "*",
          "ssm:ModifyDocumentPermission", "ssm:CancelCommand", "ssm:*",
        ]))) > 0
        || anytrue([for a in flatten([s.Action]) : strcontains(a, "*") && a != "ec2:*"])
      )
    ])
    error_message = "A role allows an action the issue forbids, or a wildcard other than ec2:*."
  }

  # The deploy role reaches the VM through one document. A send grant on any other
  # document, AWS-RunShellScript among them, would let any step in the deploy job run
  # any command as root on the VM.
  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.deploy.policy).Statement : alltrue([
        for r in flatten([s.Resource]) :
        r == "arn:aws:ssm:us-east-1:000000000000:document/marketlake-deploy*"
        || (r == "arn:aws:ec2:us-east-1:000000000000:instance/*"
        && try(s.Condition, null) == { StringEquals = { "ssm:resourceTag/marketlake:host" = "capture" } })
      ])
      if contains(flatten([s.Action]), "ssm:SendCommand")
    ])
    error_message = "The deploy role may send a command to a document other than marketlake-deploy, or to an instance not tagged marketlake:host = capture."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.deploy.policy).Statement : s.Effect == "Allow"
    ])
    error_message = "The deploy role's inline policy holds a Deny, which the reviewed policy does not."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.apply.policy).Statement :
      try(s.Condition, null) == { StringEquals = { "aws:RequestedRegion" = "us-east-1" } }
      if s.Effect == "Allow" && contains(flatten([s.Action]), "ec2:*")
    ])
    error_message = "The apply role's ec2:* is not limited to us-east-1."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.plan.policy).Statement : s.Effect == "Deny"
    ])
    error_message = "The plan role's inline policy allows something. Its writes would reach an unreviewed branch."
  }

  # The plan role's one Allow outside ReadOnlyAccess reads an export's definition, and
  # nothing else (#912).
  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.plan_cost_export_read.policy).Statement :
      s.Effect == "Allow" && try(s.Condition, null) == null
      && length(setsubtract(toset(flatten([s.Action])), toset(["bcm-data-exports:GetExport", "bcm-data-exports:ListTagsForResource"]))) == 0
    ])
    error_message = "The plan role's cost export policy allows more than reading an export."
  }
}

# The presence checks above say why each statement exists. These say that nothing else
# does, so a widened Resource, a loosened Condition or one added action fails here.
run "policies_are_exactly_the_reviewed_statements" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role_policy.plan.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "DenyBackupObjectReads"
          Effect   = "Deny"
          Action   = ["s3:GetObject*"]
          Resource = ["arn:aws:s3:::example-lake-backup/*"]
        },
        {
          Sid    = "DenyConsoleAndCommandOutput"
          Effect = "Deny"
          Action = [
            "ec2:GetConsoleOutput",
            "ec2:GetConsoleScreenshot",
            "ssm:ListCommands",
            "ssm:ListCommandInvocations",
            "ssm:GetCommandInvocation",
          ]
          Resource = ["*"]
        },
        {
          Sid    = "DenyConfigParameterReads"
          Effect = "Deny"
          Action = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParameterHistory"]
          Resource = [
            "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config",
            "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*",
          ]
        },
        {
          Sid      = "DenyParameterPathReads"
          Effect   = "Deny"
          Action   = ["ssm:GetParametersByPath"]
          Resource = ["*"]
        },
        {
          Sid      = "DenyBillingObjectReads"
          Effect   = "Deny"
          Action   = ["s3:GetObject*"]
          Resource = ["arn:aws:s3:::example-billing/*"]
        },
      ]
    }
    error_message = "The plan role's inline policy is not exactly the reviewed five Denies."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.plan_cost_export_read.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "ReadTheCostExport"
          Effect   = "Allow"
          Action   = ["bcm-data-exports:GetExport", "bcm-data-exports:ListTagsForResource"]
          Resource = ["arn:aws:bcm-data-exports:us-east-1:000000000000:export/*"]
        },
      ]
    }
    error_message = "The plan role's cost export policy is not exactly GetExport and ListTagsForResource on this account's exports."
  }

  assert {
    condition     = aws_iam_role_policy.plan_cost_export_read.role == aws_iam_role.plan.name
    error_message = "The cost export read is not on marketlake-plan."
  }

  # A rename deletes the inline policy and puts a new one, and test_infra_config.py reads
  # the plan role's policies by their resources, not their names.
  assert {
    condition     = aws_iam_role_policy.plan_cost_export_read.name == "read-cost-export"
    error_message = "The plan role's cost export read is not named read-cost-export."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.apply.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "DenyBackupObjectReads"
          Effect   = "Deny"
          Action   = ["s3:GetObject*"]
          Resource = ["arn:aws:s3:::example-lake-backup/*"]
        },
        {
          Sid    = "DenyConsoleAndCommandOutput"
          Effect = "Deny"
          Action = [
            "ec2:GetConsoleOutput",
            "ec2:GetConsoleScreenshot",
            "ssm:ListCommands",
            "ssm:ListCommandInvocations",
            "ssm:GetCommandInvocation",
          ]
          Resource = ["*"]
        },
        {
          Sid    = "DenyConfigParameterReads"
          Effect = "Deny"
          Action = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParameterHistory"]
          Resource = [
            "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config",
            "arn:aws:ssm:us-east-1:000000000000:parameter/marketlake/config/*",
          ]
        },
        {
          Sid      = "DenyParameterPathReads"
          Effect   = "Deny"
          Action   = ["ssm:GetParametersByPath"]
          Resource = ["*"]
        },
        {
          Sid      = "DenyBucketDelete"
          Effect   = "Deny"
          Action   = ["s3:DeleteBucket"]
          Resource = ["*"]
        },
        {
          Sid    = "DenyCredentialsAndTrustEdits"
          Effect = "Deny"
          Action = [
            "iam:CreateAccessKey",
            "iam:CreateLoginProfile",
            "iam:CreateServiceSpecificCredential",
            "iam:UpdateAssumeRolePolicy",
          ]
          Resource = ["*"]
        },
        {
          Sid      = "DenyVolumeDelete"
          Effect   = "Deny"
          Action   = ["ec2:DeleteVolume"]
          Resource = ["*"]
        },
        {
          Sid      = "DenySnapshotAndImageSharing"
          Effect   = "Deny"
          Action   = ["ec2:ModifySnapshotAttribute", "ec2:ModifyImageAttribute"]
          Resource = ["*"]
        },
        {
          Sid    = "BackupBucketConfiguration"
          Effect = "Allow"
          Action = [
            "s3:PutLifecycleConfiguration",
            "s3:PutEncryptionConfiguration",
            "s3:PutBucketPublicAccessBlock",
          ]
          Resource = ["arn:aws:s3:::example-lake-backup"]
        },
        {
          Sid    = "LiveStateWrite"
          Effect = "Allow"
          Action = ["s3:PutObject", "s3:DeleteObject"]
          Resource = [
            "arn:aws:s3:::example-state/live/terraform.tfstate",
            "arn:aws:s3:::example-state/live/terraform.tfstate.tflock",
          ]
        },
        {
          Sid    = "InstanceRoleWrite"
          Effect = "Allow"
          Action = [
            "iam:CreateRole",
            "iam:DeleteRole",
            "iam:UpdateRole",
            "iam:UpdateRoleDescription",
            "iam:TagRole",
            "iam:UntagRole",
            "iam:PutRolePolicy",
            "iam:DeleteRolePolicy",
          ]
          Resource = ["arn:aws:iam::000000000000:role/marketlake-instance"]
        },
        {
          Sid      = "InstanceRoleSsmAttachment"
          Effect   = "Allow"
          Action   = ["iam:AttachRolePolicy", "iam:DetachRolePolicy"]
          Resource = ["arn:aws:iam::000000000000:role/marketlake-instance"]
          Condition = {
            ArnEquals = { "iam:PolicyARN" = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore" }
          }
        },
        {
          Sid    = "InstanceProfileWrite"
          Effect = "Allow"
          Action = [
            "iam:CreateInstanceProfile",
            "iam:DeleteInstanceProfile",
            "iam:AddRoleToInstanceProfile",
            "iam:RemoveRoleFromInstanceProfile",
            "iam:TagInstanceProfile",
            "iam:UntagInstanceProfile",
          ]
          Resource = ["arn:aws:iam::000000000000:instance-profile/marketlake-instance"]
        },
        {
          Sid      = "CommandUserWrite"
          Effect   = "Allow"
          Action   = ["iam:CreateUser", "iam:PutUserPolicy"]
          Resource = ["arn:aws:iam::000000000000:user/marketlake-command"]
        },
        {
          Sid    = "CommandRolesWrite"
          Effect = "Allow"
          Action = ["iam:CreateRole", "iam:PutRolePolicy"]
          Resource = [
            "arn:aws:iam::000000000000:role/marketlake-backup",
            "arn:aws:iam::000000000000:role/marketlake-token-writer",
          ]
        },
        {
          Sid      = "Ec2InHomeRegion"
          Effect   = "Allow"
          Action   = ["ec2:*"]
          Resource = ["*"]
          Condition = {
            StringEquals = { "aws:RequestedRegion" = "us-east-1" }
          }
        },
        {
          Sid    = "DeployDocumentWrite"
          Effect = "Allow"
          Action = [
            "ssm:CreateDocument",
            "ssm:UpdateDocument",
            "ssm:UpdateDocumentDefaultVersion",
            "ssm:DeleteDocument",
          ]
          Resource = ["arn:aws:ssm:us-east-1:000000000000:document/marketlake-deploy*"]
        },
        {
          Sid    = "StartSchedulesWrite"
          Effect = "Allow"
          Action = [
            "scheduler:CreateSchedule",
            "scheduler:UpdateSchedule",
            "scheduler:DeleteSchedule",
          ]
          Resource = ["arn:aws:scheduler:us-east-1:000000000000:schedule/default/marketlake-*"]
        },
        {
          Sid      = "PassTheSchedulerRole"
          Effect   = "Allow"
          Action   = ["iam:PassRole"]
          Resource = ["arn:aws:iam::000000000000:role/marketlake-scheduler"]
          Condition = {
            StringEquals = { "iam:PassedToService" = "scheduler.amazonaws.com" }
          }
        },
        {
          Sid      = "PassTheInstanceRole"
          Effect   = "Allow"
          Action   = ["iam:PassRole"]
          Resource = ["arn:aws:iam::000000000000:role/marketlake-instance"]
          Condition = {
            StringEquals = { "iam:PassedToService" = "ec2.amazonaws.com" }
          }
        },
        {
          Sid      = "DenyBillingObjectReads"
          Effect   = "Deny"
          Action   = ["s3:GetObject*"]
          Resource = ["arn:aws:s3:::example-billing/*"]
        },
        {
          Sid      = "BillingBucketWrite"
          Effect   = "Allow"
          Action   = ["s3:CreateBucket", "s3:PutBucketPolicy"]
          Resource = ["arn:aws:s3:::example-billing"]
        },
        {
          Sid    = "CostExportWrite"
          Effect = "Allow"
          Action = ["bcm-data-exports:CreateExport", "bcm-data-exports:UpdateExport"]
          Resource = [
            "arn:aws:bcm-data-exports:us-east-1:000000000000:table/COST_AND_USAGE_REPORT",
            "arn:aws:billing::000000000000:billingview/primary",
            "arn:aws:bcm-data-exports:us-east-1:000000000000:export/*",
          ]
        },
        {
          Sid      = "CostExportRead"
          Effect   = "Allow"
          Action   = ["bcm-data-exports:GetExport", "bcm-data-exports:ListTagsForResource"]
          Resource = ["arn:aws:bcm-data-exports:us-east-1:000000000000:export/*"]
        },
        {
          Sid      = "CostExportReportDefinition"
          Effect   = "Allow"
          Action   = ["cur:PutReportDefinition"]
          Resource = ["*"]
        },
      ]
    }
    error_message = "The apply role's inline policy is not exactly the reviewed Denies and Allows."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.deploy.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "FindTheVm"
          Effect   = "Allow"
          Action   = ["ec2:DescribeInstances"]
          Resource = ["*"]
        },
        {
          Sid      = "SendToTheCaptureHost"
          Effect   = "Allow"
          Action   = ["ssm:SendCommand"]
          Resource = ["arn:aws:ec2:us-east-1:000000000000:instance/*"]
          Condition = {
            StringEquals = { "ssm:resourceTag/marketlake:host" = "capture" }
          }
        },
        {
          Sid      = "SendTheDeployDocument"
          Effect   = "Allow"
          Action   = ["ssm:SendCommand"]
          Resource = ["arn:aws:ssm:us-east-1:000000000000:document/marketlake-deploy*"]
        },
        {
          Sid      = "ReadTheDeployResult"
          Effect   = "Allow"
          Action   = ["ssm:GetCommandInvocation"]
          Resource = ["*"]
        },
      ]
    }
    error_message = "The deploy role's inline policy is not exactly the reviewed four Allows."
  }

  assert {
    condition     = aws_iam_role_policy.deploy.role == aws_iam_role.deploy.name
    error_message = "The deploy policy is not on marketlake-deploy."
  }

  # The case for keeping this role in the bootstrap rests on it holding this one grant
  # (#865), and on it being the only role the apply role may pass to Scheduler, which
  # PassTheInstanceRole's condition in the apply policy above checks. Any other action
  # would be callable through Scheduler's universal target.
  assert {
    condition = jsondecode(aws_iam_role_policy.scheduler.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "StartTheCaptureHost"
          Effect   = "Allow"
          Action   = ["ec2:StartInstances"]
          Resource = ["arn:aws:ec2:us-east-1:000000000000:instance/*"]
          Condition = {
            StringEquals = { "aws:ResourceTag/marketlake:host" = "capture" }
          }
        },
      ]
    }
    error_message = "The scheduler role's inline policy is not exactly ec2:StartInstances on the instance tagged marketlake:host = capture."
  }

  assert {
    condition     = aws_iam_role_policy.scheduler.role == aws_iam_role.scheduler.name
    error_message = "The scheduler policy is not on marketlake-scheduler."
  }
}

# The drill role in roles.tf (#1060). Its trust names only the user in ithildin-runtime's
# management account, and its policy only tries the three reads of a broker key. The user's
# account is not the mock's, so a trust that named this account would fail here.
run "drill_role_is_exactly_the_reviewed_role" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role.key_read_drill.assume_role_policy).Statement == [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::222222222222:root" }
      Action    = "sts:AssumeRole"
      Condition = {
        ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::222222222222:user/ithildin-owner" }
      }
    }]
    error_message = "The drill role's trust is not exactly the one user that key_read_drill_principal names."
  }

  assert {
    condition     = aws_iam_role.key_read_drill.name == "marketlake-key-read-drill"
    error_message = "The drill role is not named marketlake-key-read-drill."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.key_read_drill.policy) == {
      Version = "2012-10-17"
      Statement = [
        {
          Sid    = "TryTheBrokerKeyReads"
          Effect = "Allow"
          Action = [
            "ssm:GetParameter",
            "ssm:GetParameterHistory",
            "ssm:GetParameters",
          ]
          Resource = ["arn:aws:ssm:*:*:parameter/ithildin/*/broker/key"]
        },
        {
          Sid      = "DenyDecryptAndAssume"
          Effect   = "Deny"
          Action   = ["kms:*", "sts:*"]
          Resource = ["*"]
        },
      ]
    }
    error_message = "The drill role's policy is not exactly the three broker key reads, with every kms: and sts: action denied."
  }

  assert {
    condition     = aws_iam_role_policy.key_read_drill.role == aws_iam_role.key_read_drill.name
    error_message = "The drill policy is not on marketlake-key-read-drill."
  }
}

# A role's ARN, an account's root and a bare account id would each put a different
# principal, or no principal, in the trust.
run "a_drill_principal_that_is_not_a_user_fails_validation" {
  command = plan

  variables {
    key_read_drill_principal = "arn:aws:iam::222222222222:role/OrganizationAccountAccessRole"
  }

  expect_failures = [var.key_read_drill_principal]
}

run "an_account_root_is_not_a_drill_principal" {
  command = plan

  variables {
    key_read_drill_principal = "arn:aws:iam::222222222222:root"
  }

  expect_failures = [var.key_read_drill_principal]
}

# A user in this account, such as marketlake-command, holds a long-lived key on the laptop
# that any session can use. The mock's account is 000000000000.
run "a_user_in_this_account_is_not_a_drill_principal" {
  command = plan

  variables {
    key_read_drill_principal = "arn:aws:iam::000000000000:user/marketlake-command"
  }

  expect_failures = [aws_iam_role.key_read_drill]
}

# ArnEquals treats * and ? as wildcards, so a principal holding one would trust every
# user whose ARN it matches.
run "a_wildcard_user_is_not_a_drill_principal" {
  command = plan

  variables {
    key_read_drill_principal = "arn:aws:iam::222222222222:user/ithildin-*"
  }

  expect_failures = [var.key_read_drill_principal]
}

run "an_account_id_is_not_a_drill_principal" {
  command = plan

  variables {
    key_read_drill_principal = "222222222222"
  }

  expect_failures = [var.key_read_drill_principal]
}

run "state_bucket_and_oidc_provider" {
  command = plan

  assert {
    condition     = aws_s3_bucket_versioning.state.versioning_configuration[0].status == "Enabled"
    error_message = "The state bucket's versioning is not Enabled, so an overwritten state has no older copy."
  }

  assert {
    condition     = aws_iam_openid_connect_provider.github.url == "https://token.actions.githubusercontent.com"
    error_message = "The OIDC provider is not GitHub's, so no role's trust matches a token."
  }
}

run "empty_bucket_names_fail_validation" {
  command = plan

  variables {
    state_bucket   = ""
    backup_bucket  = ""
    billing_bucket = ""
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

# An ARN or a name with a space would match an unanchored pattern, and "ab" is one
# character short of S3's minimum.
run "an_arn_is_not_a_bucket_name" {
  command = plan

  variables {
    state_bucket   = "arn:aws:s3:::example-state"
    backup_bucket  = "arn:aws:s3:::example-state"
    billing_bucket = "arn:aws:s3:::example-state"
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

run "a_two_character_bucket_name_fails_validation" {
  command = plan

  variables {
    state_bucket   = "ab"
    backup_bucket  = "ab"
    billing_bucket = "ab"
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

run "a_bucket_name_with_a_space_fails_validation" {
  command = plan

  variables {
    state_bucket   = "has space"
    backup_bucket  = "has space"
    billing_bucket = "has space"
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

# A capital or a slash passes a name S3 refuses and the VM's render cannot use as a tag,
# and 64 characters is one past S3's limit. The two runs above leave the regex's
# character class and its length bound to nothing.
run "a_bucket_name_with_a_capital_fails_validation" {
  command = plan

  variables {
    state_bucket   = "exAmple-bucket"
    backup_bucket  = "exAmple-bucket"
    billing_bucket = "exAmple-bucket"
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

run "a_bucket_name_with_a_slash_fails_validation" {
  command = plan

  variables {
    state_bucket   = "example/bucket"
    backup_bucket  = "example/bucket"
    billing_bucket = "example/bucket"
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

run "a_sixty_four_character_bucket_name_fails_validation" {
  command = plan

  variables {
    state_bucket   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    backup_bucket  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    billing_bucket = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }

  expect_failures = [var.state_bucket, var.backup_bucket, var.billing_bucket]
}

# A Deny naming a hard-coded account id is a Deny on nobody's parameters.
run "config_denies_follow_the_callers_account" {
  command = plan

  override_data {
    target = data.aws_caller_identity.current
    values = {
      account_id = "111111111111"
    }
  }

  assert {
    condition = alltrue([
      for p in [aws_iam_role_policy.plan.policy, aws_iam_role_policy.apply.policy] :
      [for s in jsondecode(p).Statement : s.Resource if try(s.Sid, "") == "DenyConfigParameterReads"] == [[
        "arn:aws:ssm:us-east-1:111111111111:parameter/marketlake/config",
        "arn:aws:ssm:us-east-1:111111111111:parameter/marketlake/config/*",
      ]]
    ])
    error_message = "A config-parameter Deny does not name the caller's account."
  }

  # A grant naming a hard-coded account id is a grant on nobody's VM or document.
  assert {
    condition = [for s in jsondecode(aws_iam_role_policy.deploy.policy).Statement : s.Resource] == [
      ["*"],
      ["arn:aws:ec2:us-east-1:111111111111:instance/*"],
      ["arn:aws:ssm:us-east-1:111111111111:document/marketlake-deploy*"],
      ["*"],
    ]
    error_message = "A deploy-role grant does not name the caller's account."
  }

  assert {
    condition = [
      for s in jsondecode(aws_iam_role_policy.apply.policy).Statement : s.Resource
      if try(s.Sid, "") == "DeployDocumentWrite"
    ] == [["arn:aws:ssm:us-east-1:111111111111:document/marketlake-deploy*"]]
    error_message = "The apply role's document grant does not name the caller's account."
  }

  assert {
    condition     = jsondecode(aws_iam_role.deploy.assume_role_policy).Statement[0].Principal.Federated == "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com"
    error_message = "The deploy role's trust does not name the caller's OIDC provider."
  }

  assert {
    condition = [
      for s in jsondecode(aws_iam_role_policy.apply.policy).Statement : s.Resource
      if contains(["StartSchedulesWrite", "PassTheSchedulerRole", "PassTheInstanceRole"], try(s.Sid, ""))
      ] == [
      ["arn:aws:scheduler:us-east-1:111111111111:schedule/default/marketlake-*"],
      ["arn:aws:iam::111111111111:role/marketlake-scheduler"],
      ["arn:aws:iam::111111111111:role/marketlake-instance"],
    ]
    error_message = "The apply role's schedule or PassRole grants do not name the caller's account."
  }

  assert {
    condition = [
      jsondecode(aws_iam_role.scheduler.assume_role_policy).Statement[0].Condition.StringEquals,
      jsondecode(aws_iam_role_policy.scheduler.policy).Statement[0].Resource,
      ] == [
      {
        "aws:SourceAccount" = "111111111111"
        "aws:SourceArn"     = "arn:aws:scheduler:us-east-1:111111111111:schedule-group/default"
      },
      ["arn:aws:ec2:us-east-1:111111111111:instance/*"],
    ]
    error_message = "The scheduler role's trust or grant does not name the caller's account."
  }

  # A grant naming a hard-coded account id names nobody's export, table or billing view,
  # and the apply that creates the export, or every plan after it, is refused.
  assert {
    condition = [
      for s in concat(
        jsondecode(aws_iam_role_policy.apply.policy).Statement,
        jsondecode(aws_iam_role_policy.plan_cost_export_read.policy).Statement,
      ) : s.Resource
      if contains(["CostExportWrite", "CostExportRead", "ReadTheCostExport"], try(s.Sid, ""))
      ] == [
      [
        "arn:aws:bcm-data-exports:us-east-1:111111111111:table/COST_AND_USAGE_REPORT",
        "arn:aws:billing::111111111111:billingview/primary",
        "arn:aws:bcm-data-exports:us-east-1:111111111111:export/*",
      ],
      ["arn:aws:bcm-data-exports:us-east-1:111111111111:export/*"],
      ["arn:aws:bcm-data-exports:us-east-1:111111111111:export/*"],
    ]
    error_message = "A cost export grant does not name the caller's account."
  }
}

# Every other run uses one billing bucket name, so a statement that typed it would pass
# them all.
run "billing_statements_follow_the_billing_variable" {
  command = plan

  variables {
    billing_bucket = "other-billing"
  }

  assert {
    condition = [
      for s in concat(
        jsondecode(aws_iam_role_policy.plan.policy).Statement,
        jsondecode(aws_iam_role_policy.apply.policy).Statement,
      ) : s.Resource
      if contains(["DenyBillingObjectReads", "BillingBucketWrite"], try(s.Sid, ""))
      ] == [
      ["arn:aws:s3:::other-billing/*"],
      ["arn:aws:s3:::other-billing/*"],
      ["arn:aws:s3:::other-billing"],
    ]
    error_message = "A billing bucket Deny or grant does not name the bucket billing_bucket names."
  }
}
