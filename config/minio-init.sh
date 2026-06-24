#!/bin/bash
# ============================================================
# MinIO Initialization Script
# Creates the data-lake bucket and sets policies
# ============================================================

set -e

echo "Waiting for MinIO to be ready..."
until mc alias set local http://minio:9000 ${MINIO_ROOT_USER} ${MINIO_ROOT_PASSWORD} 2>/dev/null; do
    echo "MinIO not ready, retrying in 2s..."
    sleep 2
done

echo "MinIO is ready. Creating buckets..."

# Create the data-lake bucket if it doesn't exist
if ! mc ls local/data-lake 2>/dev/null; then
    mc mb local/data-lake
    echo "Created bucket: data-lake"
else
    echo "Bucket data-lake already exists"
fi

# Create directory structure for organized Parquet storage
mc mb local/data-lake/clickstream --ignore-existing 2>/dev/null || true
mc mb local/data-lake/transactions --ignore-existing 2>/dev/null || true
mc mb local/data-lake/dlq --ignore-existing 2>/dev/null || true

# Set bucket policy to allow read access for analytics
mc anonymous set download local/data-lake

echo "MinIO initialization complete."
echo "Bucket: data-lake"
echo "Partitions: clickstream/, transactions/, dlq/"
