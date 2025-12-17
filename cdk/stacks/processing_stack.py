from aws_cdk import (
    Stack,
    Duration,
    aws_sqs as sqs,
    aws_sns as sns,
    aws_sns_subscriptions as subs,
    aws_lambda as _lambda,
    aws_iam as iam,
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as tasks
)
from constructs import Construct
import os


class ProcessingStack(Stack):
    def __init__(self, scope: Construct, id: str, config: dict, kms_key, lookup_table, **kwargs):
        super().__init__(scope, id, **kwargs)
        lambda_root = os.path.join("..", "src")

        xray_layer = _lambda.LayerVersion(
            self,
            "XrayLayer",
            code=_lambda.Code.from_asset(os.path.join("..", "layers", "xray")),
            compatible_runtimes=[_lambda.Runtime.PYTHON_3_11]
        )

        # ---------------------------
        # 1. Dead Letter Queue
        # ---------------------------
        self.dlq = sqs.Queue(
            self,
            "ETLDLQ",
            queue_name=f"etl-dlq-{config['env']}",
            retention_period=Duration.days(14),
            encryption=sqs.QueueEncryption.KMS,
            encryption_master_key=kms_key
        )

        # ---------------------------
        # 2. Main Processing Queue
        # ---------------------------
        self.ingest_queue = sqs.Queue(
            self,
            "ETLIngestQueue",
            queue_name=f"etl-ingest-{config['env']}",
            visibility_timeout=Duration.seconds(300),  # 5 min for Lambda processing
            receive_message_wait_time=Duration.seconds(20),  # long polling
            retention_period=Duration.days(4),
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=3,  # push to DLQ after 3 failures
                queue=self.dlq
            ),
            encryption=sqs.QueueEncryption.KMS,
            encryption_master_key=kms_key
        )

        # ---------------------------
        # 3. SNS Topic for Failure Alerts
        # ---------------------------
        self.failure_topic = sns.Topic(
            self,
            "ETLFailureTopic",
            topic_name=f"etl-failure-{config['env']}",
            master_key=kms_key,
            display_name="ETL Pipeline Failure Notifications"
        )

        # OPTIONAL: email subscription (commented for now)
        # self.failure_topic.add_subscription(
        #     subs.EmailSubscription("your-email@example.com")
        # )

        # ---------------------------
        # 4. Lambda: Validate Raw CSV
        # ---------------------------

        lambda_path = os.path.join("..", "src", "lambdas", "ingestion")

        self.validate_raw_lambda = _lambda.Function(
            self,
            "ValidateRawCsvLambda",
            function_name=f"validate-raw-csv-{config['env']}",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="lambdas.ingestion.validate_raw_csv.handler",
            code=_lambda.Code.from_asset(lambda_root),
            timeout=Duration.seconds(30),
            memory_size=256,
            environment={
                "ENV": config["env"],          # optional but useful
                "BUCKET_PREFIX": config["bucket_prefix"]
            }
        )

        self.validate_raw_lambda.add_layers(xray_layer)

        kms_key.grant_encrypt_decrypt(self.validate_raw_lambda)

        # S3 Permission for raw bucket
        self.validate_raw_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject"],
                resources=[f"arn:aws:s3:::{config['bucket_prefix']}-raw-{config['env']}/*"]
            )
        )

        # ---------------------------
        # 5. Lambda: Cleanse
        # ---------------------------

        clean_lambda_path = os.path.join("..", "src", "lambdas", "transform")

        self.clean_data_lambda = _lambda.Function(
            self,
            "CleanDataLambda",
            function_name=f"clean-data-{config['env']}",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="lambdas.transform.clean_data.handler",
            code=_lambda.Code.from_asset(lambda_root),
            timeout=Duration.seconds(60),
            memory_size=256
        )

        self.clean_data_lambda.add_layers(xray_layer)

        kms_key.grant_encrypt_decrypt(self.clean_data_lambda)

        # Grant S3 read (raw bucket) + write (processed bucket)
        self.clean_data_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject", "s3:PutObject"],
                resources=[
                    f"arn:aws:s3:::{config['bucket_prefix']}-raw-{config['env']}/*",
                    f"arn:aws:s3:::{config['bucket_prefix']}-processed-{config['env']}/*"
                ]
            )
        )

        # ---------------------------
        # 6. Lambda: Enrich Metadata
        # --------------------------
        enrich_lambda_path = os.path.join("..", "src", "lambdas", "transform")

        self.enrich_metadata_lambda = _lambda.Function(
            self,
            "EnrichMetadataLambda",
            function_name=f"enrich-metadata-{config['env']}",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="lambdas.transform.enrich_metadata.handler",
            code=_lambda.Code.from_asset(lambda_root),
            timeout=Duration.seconds(120),
            memory_size=512
        )

        self.enrich_metadata_lambda.add_layers(xray_layer)

        kms_key.grant_encrypt_decrypt(self.enrich_metadata_lambda)

        # S3 read/write
        self.enrich_metadata_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject", "s3:PutObject"],
                resources=[
                    f"arn:aws:s3:::{config['bucket_prefix']}-processed-{config['env']}/*"
                ]
            )
        )

        # DynamoDB read access — proper way
        lookup_table.grant_read_data(self.enrich_metadata_lambda)

        # ---------------------------
        # 7. Lambda: Convert to XML
        # ---------------------------
        xml_lambda_path = os.path.join("..", "src")

        self.convert_to_xml_lambda = _lambda.Function(
            self,
            "ConvertToXmlLambda",
            function_name=f"convert-to-xml-{config['env']}",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="lambdas.transform.convert_to_xml.handler",
            code=_lambda.Code.from_asset(xml_lambda_path),
            timeout=Duration.seconds(60),
            memory_size=256
        )

        self.convert_to_xml_lambda.add_layers(xray_layer)
        kms_key.grant_encrypt_decrypt(self.convert_to_xml_lambda)

        # Read enriched CSV
        self.convert_to_xml_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject"],
                resources=[
                    f"arn:aws:s3:::{config['bucket_prefix']}-processed-{config['env']}/*"
                ]
            )
        )

        # Write XML to curated bucket
        self.convert_to_xml_lambda.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:PutObject"],
                resources=[
                    f"arn:aws:s3:::{config['bucket_prefix']}-curated-{config['env']}/*"
                ]
            )
        )

        # ---------------------------
        # 8. Step Functions Orchestration
        # ---------------------------

        validate_task = tasks.LambdaInvoke(
            self,
            "ValidateRawCSV",
            lambda_function=self.validate_raw_lambda,
            result_path="$.validate_result"
        )

        clean_task = tasks.LambdaInvoke(
            self,
            "CleanData",
            lambda_function=self.clean_data_lambda,
            result_path="$.clean_result"
        )

        enrich_task = tasks.LambdaInvoke(
            self,
            "EnrichMetadata",
            lambda_function=self.enrich_metadata_lambda,
            result_path="$.enrich_result"
        )

        xml_task = tasks.LambdaInvoke(
            self,
            "ConvertToXML",
            lambda_function=self.convert_to_xml_lambda,
            result_path="$.xml_result"
        )

        # Retry + Catch (Production-grade)
        for task in [validate_task, clean_task, enrich_task, xml_task]:
            task.add_retry(
                max_attempts=3,
                interval=Duration.seconds(5),
                backoff_rate=2
            )

        # Failure Handling (SNS Notification)
        fail_state = sfn.Fail(
            self,
            "ETLFailed",
            cause="ETL pipeline failed",
            error="States.ALL"
        )

        notify_failure = tasks.SnsPublish(
            self,
            "NotifyFailure",
            topic=self.failure_topic,
            message=sfn.TaskInput.from_json_path_at("$"),
            subject="ETL Pipeline Failure"
        )

        failure_chain = notify_failure.next(fail_state)

        for task in [validate_task, clean_task, enrich_task, xml_task]:
            task.add_catch(
                failure_chain,
                errors=["States.ALL"]
            )

        # Define workflow
        definition = (
            validate_task
            .next(clean_task)
            .next(enrich_task)
            .next(xml_task)
        )

        self.state_machine = sfn.StateMachine(
            self,
            "ETLStateMachine",
            state_machine_name=f"etl-pipeline-{config['env']}",
            definition_body=sfn.DefinitionBody.from_chainable(definition),
            timeout=Duration.minutes(10)
        )
