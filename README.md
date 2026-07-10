# CloudWatch Log Group Exporter - AWS Glue Job

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Exports CloudWatch Log Groups to S3 in a structured, date-partitioned format using an AWS Glue Python Shell job.

```
s3://<bucket>/AWSLogs/<loggroup_name>/<year>/<month>/<day>/
```

## Problem

When using CloudWatch's "Export to S3" (`CreateExportTask`), logs are stored with random task IDs as folder names and no date-based partitioning, making it difficult to find logs for a specific date:

```
s3://my-bucket/my-log-group/0065b4d3-c72e-4dfc-a277-6fca38e18301/stream-name/000000.gz
```

## Solution

This Glue job exports logs with a clean, date-partitioned prefix structure:

```
s3://my-bucket/AWSLogs/my-log-group/2025/01/15/<export-task-id>/<stream>/000000.gz
```

## How It Works

- Scheduled to run daily at midnight
- Always exports the **previous full day** (00:00 to 23:59:59 UTC)
- No state management needed — the time window is deterministic based on when the job runs
- Processes log groups sequentially (CloudWatch allows only one active export task at a time per account)

## Setup

### 1. Upload the script to S3

```bash
aws s3 cp glue_job_log_exporter.py s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py
```

### 2. Create IAM Role for Glue

The Glue job role needs these permissions:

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
                "arn:aws:s3:::<your-archive-bucket>",
                "arn:aws:s3:::<your-archive-bucket>/*"
            ]
        }
    ]
}
```

Also attach the AWS managed policy: `AWSGlueServiceRole`

### 3. Create the Glue Job

```bash
aws glue create-job \
    --name "cloudwatch-log-exporter" \
    --role "YourGlueJobRoleName" \
    --command '{
        "Name": "pythonshell",
        "ScriptLocation": "s3://<your-glue-assets-bucket>/scripts/glue_job_log_exporter.py",
        "PythonVersion": "3.9"
    }' \
    --max-capacity 1.0 \
    --default-arguments '{
        "--S3_BUCKET": "<your-archive-bucket>",
        "--LOG_GROUPS": "my-app/prod,my-vpc-flow-logs"
    }' \
    --glue-version "3.0" \
    --timeout 2880
```

### 4. Schedule Daily at Midnight UTC

```bash
aws glue create-trigger \
    --name "daily-log-export-midnight" \
    --type SCHEDULED \
    --schedule "cron(0 0 * * ? *)" \
    --actions '[{"JobName": "cloudwatch-log-exporter"}]' \
    --start-on-creation
```

## Job Parameters

| Parameter | Required | Description |
|-----------|----------|-------------|
| `--S3_BUCKET` | Yes | Target S3 bucket name (without `s3://` prefix) |
| `--LOG_GROUPS` | Yes | Comma-separated list of CloudWatch Log Group names |

## Output S3 Structure

```
s3://<your-archive-bucket>/
└── AWSLogs/
    ├── my-app/prod/
    │   └── 2025/
    │       └── 01/
    │           ├── 15/
    │           │   └── <export-task-id>/<stream>/000000.gz
    │           └── 16/
    │               └── <export-task-id>/<stream>/000000.gz
    └── my-vpc-flow-logs/
        └── 2025/
            └── 01/
                ├── 15/
                │   └── <export-task-id>/<stream>/000000.gz
                └── 16/
                    └── <export-task-id>/<stream>/000000.gz
```

## S3 Bucket Policy

Your S3 bucket needs to allow CloudWatch Logs to write:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "Service": "logs.amazonaws.com"
            },
            "Action": "s3:GetBucketAcl",
            "Resource": "arn:aws:s3:::<your-archive-bucket>",
            "Condition": {
                "StringEquals": {
                    "aws:SourceAccount": "<your-account-id>"
                }
            }
        },
        {
            "Effect": "Allow",
            "Principal": {
                "Service": "logs.amazonaws.com"
            },
            "Action": "s3:PutObject",
            "Resource": "arn:aws:s3:::<your-archive-bucket>/*",
            "Condition": {
                "StringEquals": {
                    "s3:x-amz-acl": "bucket-owner-full-control",
                    "aws:SourceAccount": "<your-account-id>"
                }
            }
        }
    ]
}
```

## Adding/Removing Log Groups

Update the `--LOG_GROUPS` parameter:

```bash
aws glue update-job \
    --job-name "cloudwatch-log-exporter" \
    --job-update '{
        "DefaultArguments": {
            "--S3_BUCKET": "<your-archive-bucket>",
            "--LOG_GROUPS": "my-app/prod,my-vpc-flow-logs,another-log-group/prod"
        }
    }'
```

## Why Glue Instead of Lambda?

| Concern | Lambda | Glue Python Shell |
|---------|--------|-------------------|
| Max runtime | 15 minutes | 48 hours |
| Export task waiting | Can't wait for multiple groups | Waits synchronously for each |
| Concurrency handling | Needs Step Functions or chaining | Single sequential job |
| Cost | Free tier friendly for few groups | ~$0.44/hr (1 DPU) |

## Cost Estimate

- Glue Python Shell at 1 DPU: ~$0.44/hour
- Typical run (5 log groups): ~5-15 minutes = ~$0.04-$0.11 per run
- Monthly (daily schedule): ~$1.20-$3.30
- Use `--max-capacity 0.0625` (1/16 DPU) for smaller workloads at ~$0.03/hour

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
