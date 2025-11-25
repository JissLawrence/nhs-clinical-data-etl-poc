# Deployment Guide

## Quick Start Guide for Healthcare Organization Clinical Data ETL POC

This guide walks you through deploying the ETL pipeline to Azure.

## Prerequisites

Before you begin, ensure you have:

- [ ] Azure subscription with appropriate permissions
- [ ] Azure CLI installed and configured (`az login`)
- [ ] Terraform installed (v1.5+)
- [ ] Python 3.9+ installed
- [ ] Git installed
- [ ] Databricks CLI configured

## Step 1: Clone Repository

```bash
git clone https://github.com/yourusername/healthcare-clinical-data-etl-poc.git
cd healthcare-clinical-data-etl-poc
```

## Step 2: Set Up Python Environment

```bash
# Create virtual environment
python -m venv venv

# Activate (Linux/Mac)
source venv/bin/activate

# Activate (Windows)
venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

## Step 3: Configure Azure Credentials

```bash
# Login to Azure
az login

# Set subscription
az account set --subscription "Your-Subscription-Name"

# Create service principal for Terraform
az ad sp create-for-rbac \
  --name "sp-healthcare-clinical-data-terraform" \
  --role="Contributor" \
  --scopes="/subscriptions/{subscription-id}"

# Save the output - you'll need it for Terraform
```

## Step 4: Deploy Infrastructure with Terraform

```bash
cd infrastructure/terraform

# Initialize Terraform
terraform init

# Review the plan
terraform plan -var="environment=dev"

# Apply infrastructure
terraform apply -var="environment=dev"

# Note the outputs - you'll need these values
```

**Key Outputs:**
- Storage Account Name
- Databricks Workspace URL
- Data Factory Name
- Key Vault URI

## Step 5: Configure Databricks

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure Databricks connection
databricks configure --token

# Enter the workspace URL and generate a personal access token

# Upload Python scripts to Databricks workspace
databricks workspace import_dir src/ /Workspace/etl-pipeline/ --overwrite
```

## Step 6: Set Up Secrets in Key Vault

```bash
# Store storage account key
az keyvault secret set \
  --vault-name "kv-healthcare-clinical-data-dev" \
  --name "storage-account-key" \
  --value "your-storage-key"

# Store Databricks token
az keyvault secret set \
  --vault-name "kv-healthcare-clinical-data-dev" \
  --name "databricks-token" \
  --value "your-databricks-token"
```

## Step 7: Deploy ADF Pipeline

```bash
# Deploy the pipeline definition
az datafactory pipeline create \
  --resource-group "rg-healthcare-clinical-data-dev" \
  --factory-name "adf-healthcare-clinical-data-dev" \
  --name "pl_clinical_data_medallion" \
  --pipeline @config/pipelines/adf_medallion_pipeline.json
```

## Step 8: Test the Pipeline

```bash
# Run a test ingestion
python src/bronze/ingest_clinical_data.py

# Or trigger via ADF
az datafactory pipeline create-run \
  --resource-group "rg-healthcare-clinical-data-dev" \
  --factory-name "adf-healthcare-clinical-data-dev" \
  --name "pl_clinical_data_medallion"
```

## Step 9: Monitor Pipeline Execution

```bash
# Check pipeline run status
az datafactory pipeline-run show \
  --resource-group "rg-healthcare-clinical-data-dev" \
  --factory-name "adf-healthcare-clinical-data-dev" \
  --run-id "your-run-id"

# View logs in Azure Monitor
az monitor log-analytics query \
  --workspace "log-healthcare-clinical-data-dev" \
  --analytics-query "AzureDiagnostics | where TimeGenerated > ago(1h)"
```

## Step 10: Set Up CI/CD (Optional)

```bash
# Copy GitHub Actions workflow
cp deployment/ci-cd/github-actions.yml .github/workflows/

# Configure GitHub secrets:
# - AZURE_CREDENTIALS
# - DATABRICKS_TOKEN
# - DATABRICKS_HOST
# - SLACK_WEBHOOK (optional)

# Push to trigger pipeline
git add .
git commit -m "Initial deployment"
git push origin main
```

## Configuration Files

### Environment Variables

Create a `.env` file (don't commit this!):

```bash
AZURE_SUBSCRIPTION_ID=your-subscription-id
AZURE_TENANT_ID=your-tenant-id
AZURE_CLIENT_ID=your-client-id
AZURE_CLIENT_SECRET=your-client-secret

STORAGE_ACCOUNT_NAME=sthealthcareclinicaldata
DATABRICKS_HOST=https://adb-xxxxx.azuredatabricks.net
DATABRICKS_TOKEN=your-token

KEY_VAULT_NAME=kv-healthcare-clinical-data-dev
```

## Verification Steps

After deployment, verify:

1. **Infrastructure**
   ```bash
   az resource list --resource-group "rg-healthcare-clinical-data-dev" --output table
   ```

2. **Storage Containers**
   ```bash
   az storage container list --account-name "sthealthcareclinicaldata" --output table
   ```

3. **Data Factory Pipeline**
   ```bash
   az datafactory pipeline list \
     --resource-group "rg-healthcare-clinical-data-dev" \
     --factory-name "adf-healthcare-clinical-data-dev"
   ```

4. **Databricks Workspace**
   ```bash
   databricks workspace ls /Workspace/etl-pipeline
   ```

## Common Issues & Troubleshooting

### Issue: Terraform State Lock

**Solution:**
```bash
# Force unlock (use with caution)
terraform force-unlock [LOCK_ID]
```

### Issue: Databricks Import Fails

**Solution:**
```bash
# Check Databricks authentication
databricks workspace ls /

# Reconfigure if needed
databricks configure --token
```

### Issue: ADF Pipeline Creation Fails

**Solution:**
```bash
# Validate JSON syntax
cat config/pipelines/adf_medallion_pipeline.json | jq .

# Check permissions
az role assignment list --assignee [service-principal-id]
```

### Issue: Storage Access Denied

**Solution:**
```bash
# Grant Storage Blob Data Contributor role
az role assignment create \
  --role "Storage Blob Data Contributor" \
  --assignee [principal-id] \
  --scope [storage-account-resource-id]
```

## Cost Estimation

Approximate monthly costs for DEV environment:

| Service | Configuration | Est. Monthly Cost |
|---------|--------------|-------------------|
| Storage | 1 TB data | £20 |
| Databricks | 100 DBU/month | £300 |
| Data Factory | 50 pipeline runs | £15 |
| Synapse | DW100c, paused | £50 |
| Monitoring | Standard tier | £10 |
| **Total** | | **£395/month** |

## Production Deployment

For production deployment:

1. Use separate Terraform workspaces
2. Enable geo-redundant storage
3. Configure multi-region deployment
4. Set up automated backups
5. Enable advanced monitoring
6. Implement proper RBAC
7. Use private endpoints
8. Enable audit logging

```bash
# Deploy to production
terraform workspace new prod
terraform apply -var="environment=prod"
```

## Cleanup

To remove all resources:

```bash
cd infrastructure/terraform
terraform destroy -var="environment=dev"

# Confirm deletion
```

## Support & Contact

For issues or questions:
- Create a GitHub issue
- Check documentation in `/docs`
- Review runbooks in `/docs/runbooks`

---

**Next Steps:**
1. Review architecture documentation
2. Explore sample notebooks
3. Customize for your data sources
4. Set up monitoring dashboards
5. Configure data quality rules

Happy deploying! 🚀
