from aws_cdk import (
    Stack, 
    aws_s3 as s3, 
    aws_dynamodb as dynamodb
)
from constructs import Construct

class StorageStack(Stack):
    def __init__(self, scope: Construct, id: str, config: dict, kms_key,**kwargs):
        super().__init__(scope, id, **kwargs)

        prefix = config["bucket_prefix"]

        self.raw_bucket = s3.Bucket(
            self,
            "RawBucket",
            bucket_name=f"{prefix}-raw-{config['env']}",
            encryption=s3.BucketEncryption.KMS,
            encryption_key=kms_key,
            versioned=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            event_bridge_enabled=True  
        )


        self.processed_bucket = s3.Bucket(
            self,
            "ProcessedBucket",
            bucket_name=f"{prefix}-processed-{config['env']}",
            encryption=s3.BucketEncryption.KMS,
            encryption_key=kms_key,
            versioned=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL
        )

        self.curated_bucket = s3.Bucket(
            self,
            "CuratedBucket",
            bucket_name=f"{prefix}-curated-{config['env']}",
            encryption=s3.BucketEncryption.KMS,
            encryption_key=kms_key,
            versioned=True,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL
        )

        self.metadata_table = dynamodb.Table(
            self,
            "MetadataTable",
            table_name=f"{config['dynamodb_prefix']}-file-metadata",
            partition_key={"name": "file_id", "type": dynamodb.AttributeType.STRING},
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            encryption=dynamodb.TableEncryption.CUSTOMER_MANAGED,
            encryption_key=kms_key
        )

        self.lookup_table = dynamodb.Table(
            self,
            "LookupTable",
            table_name=f"{config['dynamodb_prefix']}-lookup",
            partition_key={"name": "customer_id", "type": dynamodb.AttributeType.STRING},
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            encryption=dynamodb.TableEncryption.CUSTOMER_MANAGED,
            encryption_key=kms_key
        )