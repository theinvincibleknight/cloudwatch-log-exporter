# CloudWatch Log Group Exporter - AWS Glue Job

Exports CloudWatch Log Groups to S3 in a structured, date-partitioned format using an AWS Glue Python Shell job. Supports **multiple regions** in a single job run.

```
s3://<bucket>/AWSLogs/<loggroup_name>/<year>/<month>/<day>/
```

## Problem

When using CloudWatch's "Export to S3" (`CreateExportTask`), logs are stored with random task IDs as folder names and no date-based partitioning:

```
s3://my-bucket/my-log-group/0065b4d3-c72e-4dfc-a277-6fca38e18301/stream-name/000000.gz
```

This makes it extremely difficult to find logs for a specific date without knowing the export task ID.

## Solution

This Glue job exports logs with a clean, date-partitioned prefix structure:

```
s3://my-bucket/AWSLogs/my-log-group/2025/01/15/<export-task-id>/<stream>/000000.gz
```

Now you can browse logs by date directly in the S3 console or use prefix-based queries.

## How It Works

- Scheduled to run daily at midnight (or any fixed time)
- Always exports the **previous full day** (00:00:00 to 23:59:59 UTC)
- No state management needed — the time window is deterministic based on when the job runs
- Supports multiple AWS regions in a single job (e.g., `ap-south-1` + `us-east-1`)
- Processes log groups sequentially (CloudWatch allows only one active export task at a time per account)

## Prerequisites

- An AWS Glue Python Shell job (Python 3.9)
- One S3 bucket per region for log storage (CloudWatch requires the bucket to be in the same region as the log group)
- IAM role with required permissions

---

## Step-by-Step Setup

### Step 1: Create S3 Buckets (One Per Region)

Create a destination bucket in each region where you have log groups. For example:
- `my-log-archive-aps1` in `ap-south-1`
- `my-log-archive-use1` in `us-east-1`

### Step 2: Add Bucket Policy to Each S3 Bucket

Each bucket needs a policy allowing CloudWatch Logs in that region to write to it.

**Template (replace placeholders):**

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "Service": "logs.<region>.amazonaws.com"
            },
            "Action": "s3:GetBucketAcl",
            "Resource": "arn:aws:s3:::<your-bucket-name>",
            "Condition": {
                "StringEquals": {
                    "aws:SourceAccount": "<your-account-id>"
                },
                "ArnLike": {
                    "aws:SourceArn": "arn:aws:logs:<region>:<your-account-id>:log-group:*"
                }
            }
        },
        {
            "Effect": "Allow",
            "Principal": {
                "Service": "logs.<region>.amazonaws.com"
            },
            "Action": "s3:PutObject",
            "Resource": "arn:aws:s3:::<your-bucket-name>/*",
            "Condition": {
                "StringEquals": {
                    "s3:x-amz-acl": "bucket-owner-full-control",
                    "aws:SourceAccount": "<your-account-id>"
                },
                "ArnLike": {
                    "aws:SourceArn": "arn:aws:logs:<region>:<your-account-id>:log-group:*"
                }
            }
        }
    ]
}
```

**Example for `ap-south-1`:**

Replace `<region>` with `ap-south-1`, `<your-bucket-name>` with your bucket name, and `<your-account-id>` with your AWS account ID.

**Example for `us-east-1`:**

Same template — replace `<region>` with `us-east-1` and use the `us-east-1` bucket name.

### Step 3: Create IAM Role for Glue

Create a role with trust policy for `glue.amazonaws.com` and attach:

**Custom policy:**

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateExportTask",
                "logs:DescribeExportTasks"
            ],
            "Resource": "*"
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:PutObject",
                "s3:GetBucketAcl"
            ],
            "Resource": [
                "arn:aws:s3:::<your-bucket-region1>",
                "arn:aws:s3:::<your-bucket-region1>/*",
                "arn:aws:s3:::<your-bucket-region2>",
                "arn:aws:s3:::<your-bucket-region2>/*"
            ]
        }
    ]
}
```

**AWS managed policy:** Also attach `AWSGlueServiceRole`.

### Step 4: Upload the Script to S3

```bash
aws s3 cp glue_job_log_exporter.py s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py
```

### Step 5: Create the Glue Job

```bash
aws glue create-job \
    --name "cloudwatch-log-exporter" \
    --role "<your-glue-role-arn>" \
    --command '{
        "Name": "pythonshell",
        "ScriptLocation": "s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py",
        "PythonVersion": "3.9"
    }' \
    --max-capacity 1.0 \
    --default-arguments '{
        "--EXPORT_CONFIG": "ap-south-1|my-archive-aps1|app/prod,vpc-flow-logs;us-east-1|my-archive-use1|waf-logs"
    }' \
    --glue-version "3.0" \
    --timeout 2880
```

### Step 6: Schedule Daily at Midnight UTC

```bash
aws glue create-trigger \
    --name "daily-log-export-midnight" \
    --type SCHEDULED \
    --schedule "cron(0 0 * * ? *)" \
    --actions '[{"JobName": "cloudwatch-log-exporter"}]' \
    --start-on-creation
```

### Step 7: Test by Running Manually

Run the job from the AWS Glue console and check the output paths:

```
s3://<your-bucket>/AWSLogs/<log-group-name>/<year>/<month>/<day>/
```

---

## Updating an Existing Glue Job

If you already have a Glue job and need to update the script or parameters, use `update-job`.

**Important:** The `update-job` API requires `Role` and `Command` to be included in the payload even if you're not changing them. Otherwise you'll get errors like:
- `Command should not be null`
- `Role should not be null or empty`

```bash
aws glue update-job \
    --job-name "cloudwatch-log-exporter" \
    --job-update '{
        "Role": "<your-glue-role-arn>",
        "Command": {
            "Name": "pythonshell",
            "ScriptLocation": "s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py",
            "PythonVersion": "3.9"
        },
        "DefaultArguments": {
            "--EXPORT_CONFIG": "ap-south-1|my-archive-aps1|app/prod,vpc-flow-logs;us-east-1|my-archive-use1|waf-logs"
        }
    }'
```

After updating, re-upload the script if you changed the Python code:

```bash
aws s3 cp glue_job_log_exporter.py s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py
```

---

## EXPORT_CONFIG Format

The `--EXPORT_CONFIG` parameter uses a compact pipe-and-semicolon format:

```
<region>|<s3_bucket>|<log_group_1>,<log_group_2>;<region>|<s3_bucket>|<log_group_3>
```

**Separators:**
- `;` separates region entries
- `|` separates region, bucket, and log groups within an entry
- `,` separates multiple log groups within an entry

**Example:**

```
ap-south-1|my-archive-aps1|app/prod,vpc-flow-logs;us-east-1|my-archive-use1|waf-logs
```

This means:
- In `ap-south-1`: export `app/prod` and `vpc-flow-logs` → bucket `my-archive-aps1`
- In `us-east-1`: export `waf-logs` → bucket `my-archive-use1`

---

## Important: Region & Bucket Constraint

CloudWatch `CreateExportTask` requires the **destination S3 bucket to be in the same region** as the log group. You cannot export a `us-east-1` log group to an `ap-south-1` bucket.

That's why the config format ties each region to its own bucket. The Glue job itself can run in any region — it creates region-specific CloudWatch clients to call the API in the correct region.

---

## Output S3 Structure

```
s3://<your-archive-bucket>/
└── AWSLogs/
    ├── app/prod/
    │   └── 2025/
    │       └── 01/
    │           └── 15/
    │               └── <export-task-id>/<stream>/000000.gz
    ├── vpc-flow-logs/
    │   └── 2025/
    │       └── 01/
    │           └── 15/
    │               └── <export-task-id>/<stream>/000000.gz
    └── waf-logs/
        └── 2025/
            └── 01/
                └── 15/
                    └── <export-task-id>/<stream>/000000.gz
```

---

## Adding/Removing Log Groups

Update the `--EXPORT_CONFIG` parameter (remember to include `Role` and `Command`):

```bash
aws glue update-job \
    --job-name "cloudwatch-log-exporter" \
    --job-update '{
        "Role": "<your-glue-role-arn>",
        "Command": {
            "Name": "pythonshell",
            "ScriptLocation": "s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py",
            "PythonVersion": "3.9"
        },
        "DefaultArguments": {
            "--EXPORT_CONFIG": "ap-south-1|my-archive-aps1|app/prod,vpc-flow-logs,new-group;us-east-1|my-archive-use1|waf-logs"
        }
    }'
```

Or update it directly in the **AWS Glue Console → Jobs → Your Job → Job details → Advanced properties → Job parameters**.

---

## Why Glue Instead of Lambda?

| Concern | Lambda | Glue Python Shell |
|---------|--------|-------------------|
| Max runtime | 15 minutes | 48 hours |
| Export task waiting | Can't wait for many groups | Waits synchronously for each |
| Concurrency handling | Needs Step Functions or chaining | Single sequential job |
| Multi-region | Separate Lambda per region | Single job handles all regions |
| Cost | Free tier friendly for few groups | ~$0.44/hr (1 DPU) |

---

## Cost Estimate

- Glue Python Shell at 1 DPU: ~$0.44/hour
- Typical run (5-10 log groups across 2 regions): ~10-30 minutes = ~$0.07-$0.22 per run
- Monthly (daily schedule): ~$2.10-$6.60
- Use `--max-capacity 0.0625` (1/16 DPU) for smaller workloads at ~$0.03/hour

---

## Troubleshooting

| Error | Cause | Fix |
|-------|-------|-----|
| `LimitExceededException` | Another export task is already running | The script retries once after 60s. If persistent, check for other export processes |
| `InvalidParameterException` | Log group doesn't exist in that region | Verify the log group name and region in EXPORT_CONFIG |
| `AccessDeniedException` on S3 | Missing bucket policy or IAM permissions | Check both the bucket policy (for CloudWatch service) and IAM role (for Glue) |
| `Command should not be null` | Missing `Command` in update-job payload | Always include `Role` and `Command` in `--job-update` |
| Export completes but no files in S3 | No log events in that time window | Normal — CloudWatch won't write empty exports |

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
