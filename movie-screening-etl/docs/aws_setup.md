# One-time AWS setup (≈15 min, then `python src/pipeline.py all` does the rest)

Replace `REPLACE_*` values. Region examples use `us-east-1`.

## 1. S3 bucket
```bash
aws s3 mb s3://REPLACE_your-unique-bucket-name --region us-east-1
```

## 2. IAM role for Glue
```bash
aws iam create-role --role-name MovieEtlGlueRole --assume-role-policy-document '{
 "Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam attach-role-policy --role-name MovieEtlGlueRole --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
aws iam put-role-policy --role-name MovieEtlGlueRole --policy-name s3-access --policy-document '{
 "Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket"],
 "Resource":["arn:aws:s3:::REPLACE_your-unique-bucket-name","arn:aws:s3:::REPLACE_your-unique-bucket-name/*"]}]}'
```

## 3. Redshift Serverless (cheapest way to demo; pay only while queries run)
```bash
aws redshift-serverless create-namespace --namespace-name movies-ns --db-name dev \
    --admin-username admin --admin-user-password 'REPLACE_StrongPassw0rd!'
aws redshift-serverless create-workgroup --workgroup-name movies-wg --namespace-name movies-ns --base-capacity 8
```
Store the admin credentials in Secrets Manager (`{"username":"admin","password":"..."}`) and put its ARN in `REDSHIFT_SECRET_ARN`.

## 4. IAM role that lets Redshift read the bucket (used by `COPY`)
Create a role trusted by `redshift.amazonaws.com` with read access to `s3://REPLACE_your-unique-bucket-name/curated/*`
(`s3:GetObject`, `s3:ListBucket`), then attach it to the namespace:
```bash
aws redshift-serverless update-namespace --namespace-name movies-ns \
    --iam-roles arn:aws:iam::REPLACE_ACCOUNT_ID:role/REPLACE_RedshiftS3ReadRole
```

## 5. Run
```bash
set -a; source .env; set +a
python src/pipeline.py all --start 2025-01-01 --end 2025-02-28
```

## 6. Clean up (avoid charges!)
```bash
aws redshift-serverless delete-workgroup --workgroup-name movies-wg
aws redshift-serverless delete-namespace --namespace-name movies-ns
aws s3 rm s3://REPLACE_your-unique-bucket-name --recursive && aws s3 rb s3://REPLACE_your-unique-bucket-name
aws glue delete-job --job-name movie-screening-etl
```
