#!/usr/bin/env bash
# Create the data-lake bucket inside LocalStack. Safe to re-run.
set -euo pipefail
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1
ENDPOINT="http://localhost:4566"
BUCKET="crypto-lake"
aws --endpoint-url "$ENDPOINT" s3 mb "s3://$BUCKET" 2>/dev/null || echo "bucket exists"
aws --endpoint-url "$ENDPOINT" s3 ls
echo "LocalStack ready: s3://$BUCKET"
