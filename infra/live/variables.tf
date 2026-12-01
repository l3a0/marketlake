variable "backup_bucket" {
  # Not sensitive, because OpenTofu refuses a sensitive import id. The validation turns
  # an empty value into a failed plan rather than a plan that rewrites the policies.
  description = "The lake's backup bucket. CI reads it from the BACKUP_BUCKET secret."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.backup_bucket))
    error_message = "backup_bucket must be an S3 bucket name."
  }
}

variable "billing_bucket" {
  # Required, with no default, like backup_bucket. A default would let a missing secret
  # plan no billing bucket, no export and no read grant. The validation refuses a name
  # that the VM's config render would refuse as a tag, so a bad secret fails the plan
  # rather than the first boot.
  description = "The bucket the cost and usage export delivers to. CI reads it from the BILLING_BUCKET secret."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.billing_bucket))
    error_message = "billing_bucket must be an S3 bucket name."
  }
}

variable "runtime_readers" {
  # Required, with no default, like billing_bucket. A default of {} would let a deleted
  # secret apply the removal of every grant with nobody reading the plan, because the
  # approval comes before the apply job plans. {} is set on purpose and declares no
  # policy. Sensitive, because each ARN names a runtime account. Neither validation
  # message names a value, and a malformed secret fails to parse with no value shown.
  # The keys are the runtime environments that read the lake. Its test environment reads
  # none, and a live grant waits on #985, so either needs a change here. The ARN pattern
  # refuses * and ?, which ArnEquals would read as wildcards.
  description = "Each ithildin-runtime environment's data worker role ARN, keyed shadow or paper, which bucket.tf's policy lets read the lake. CI reads it from the RUNTIME_READERS secret."
  type        = map(string)
  sensitive   = true
  nullable    = false

  validation {
    condition     = alltrue([for environment in keys(var.runtime_readers) : contains(["shadow", "paper"], environment)])
    error_message = "runtime_readers takes only the keys shadow and paper."
  }

  validation {
    condition     = alltrue([for role in values(var.runtime_readers) : can(regex("^arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]+$", role))])
    error_message = "Each runtime_readers value must be an IAM role ARN, arn:aws:iam::<account>:role/<name>."
  }
}

variable "adopt_existing" {
  description = "Import the existing bucket and its settings. The tests set it to false, because an import crashes tofu test."
  type        = bool
  default     = true
  nullable    = false
}

variable "instance_s3_enabled" {
  # #638's cutover pull request set this default to true, to apply just before the VM's
  # role flips to primary. CI passes no value for it, so only this default decides the
  # write half in CI. The way back sets it to false again before the VM returns to
  # `role: shadow`.
  description = "Give marketlake-instance s3:PutObject on the backup bucket, the write half of its S3 access. The read half is always on."
  type        = bool
  default     = true
  nullable    = false
}

variable "owner_ssh_cidr" {
  # Sensitive, so the owner's address stays out of plan output. It still sits in state
  # as plain text, and the plan role can read it through ec2:DescribeSecurityGroups.
  # The provider refuses an IPv6 CIDR, or one with host bits set, but its error prints
  # the address, and a plan's errors reach CI's public log. The first validation refuses
  # both before the provider sees them, with a message that names no value. The second refuses a prefix shorter
  # than /16, so 0.0.0.0/0 cannot open SSH to the whole internet. A home address is a
  # /32, and /16 leaves room for a provider's range.
  description = "The owner's address that may SSH to the VM, as an IPv4 CIDR such as a /32. CI reads it from the OWNER_SSH_CIDR repository secret."
  type        = string
  sensitive   = true
  nullable    = false

  validation {
    condition     = can(cidrnetmask(var.owner_ssh_cidr)) && try(cidrhost(var.owner_ssh_cidr, 0) == split("/", var.owner_ssh_cidr)[0], false)
    error_message = "owner_ssh_cidr must be an IPv4 CIDR with no host bits set, such as a /32."
  }

  validation {
    condition     = try(tonumber(split("/", var.owner_ssh_cidr)[1]) >= 16, false)
    error_message = "owner_ssh_cidr must have a prefix of /16 or longer, such as a /32."
  }
}

variable "ssh_public_key" {
  # EC2 imports RSA and ED25519 keys, whose OpenSSH form starts with ssh-.
  description = "The OpenSSH public key for the VM's key pair. CI reads it from the SSH_PUBLIC_KEY repository variable."
  type        = string
  nullable    = false

  validation {
    condition     = startswith(var.ssh_public_key, "ssh-")
    error_message = "ssh_public_key must be an OpenSSH public key starting with ssh-."
  }
}

variable "instance_type" {
  # Sized by memory. docs/design.md's paragraph "The VM is a t4g.medium" holds the
  # readings. A change stops and starts the instance.
  description = "The VM's instance type."
  type        = string
  default     = "t4g.medium"
  nullable    = false
}

variable "root_volume_gib" {
  # Not measured. The root holds the checkout, the venv, uv's cache and the journal.
  description = "The VM's root volume size, in GiB."
  type        = number
  default     = 16
  nullable    = false
}

variable "lake_volume_gib" {
  # docs/design.md's paragraph "The lake lives on its own EBS volume" says what this volume
  # has to fit. A larger size modifies the volume in place, and the bootstrap's resize2fs
  # grows the filesystem to match.
  description = "The lake volume's size, in GiB."
  type        = number
  default     = 30
  nullable    = false
}
