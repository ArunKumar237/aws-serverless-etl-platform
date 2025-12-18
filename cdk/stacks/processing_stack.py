from aws_cdk import (
    Stack,
    Duration,
    aws_sqs as sqs,
    aws_sns as sns,
    aws_sns_subscriptions as subs,
    aws_lambda as _lambda,
    aws_iam as iam,
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as tasks,
    aws_events as events,
    aws_events_targets as targets,
    aws_cloudwatch as cw
)
from constructs import Construct
import os


class ProcessingStack(Stack):
    def lambda_error_alarm(self, fn: _lambda.Function, name: str):
        return cw.Alarm(
            self,
            name,
            alarm_name=f"{fn.function_name}-errors",
            metric=fn.metric_errors(),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
        )

    def __init__(self, scope: Construct, id: str, config: dict, kms_key, lookup_table, file_metadata_table, **kwargs):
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

        self.file_metadata_table = file_metadata_table

        # ---------- Check Metadata ----------
        check_metadata = tasks.DynamoGetItem(
            self,
            "CheckFileMetadata",
            table=self.file_metadata_table,
            key={
                "file_id": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.format(
                        "{}:{}",
                        sfn.JsonPath.string_at("$.bucket"),
                        sfn.JsonPath.string_at("$.key")
                    )
                )
            },
            result_path="$.metadata"
        )

        already_processed = sfn.Choice(self, "AlreadyProcessed")

        already_processed.when(
            sfn.Condition.and_(
                sfn.Condition.is_present("$.metadata.Item"),
                sfn.Condition.string_equals("$.metadata.Item.status.S", "COMPLETED")
            ),
            sfn.Succeed(self, "SkipAlreadyProcessed")
        )

        # ---------- Create Metadata ----------
        create_metadata = tasks.DynamoPutItem(
            self,
            "CreateFileMetadata",
            table=self.file_metadata_table,
            condition_expression="attribute_not_exists(file_id)",
            item={
                "file_id": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.format(
                        "{}:{}",
                        sfn.JsonPath.string_at("$.bucket"),
                        sfn.JsonPath.string_at("$.key")
                    )
                ),
                "status": tasks.DynamoAttributeValue.from_string("IN_PROGRESS"),
                "execution_id": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.Execution.Id")
                ),
                "created_at": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.Execution.StartTime")
                ),
                "last_updated": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.Execution.StartTime")
                )
            },
            result_path="$.metadata"
        )

        skip_duplicate = sfn.Pass(
            self, 
            "SkipDuplicateMetadata",
            parameters={
                "message": "File metadata already exists, skipping creation."
            }
        )

        create_metadata.add_catch(
            skip_duplicate,
            errors=["DynamoDB.ConditionalCheckFailedException"]
        )

        # ---------- Lambdas ----------
        validate_task = tasks.LambdaInvoke(
            self,
            "ValidateRawCSV",
            lambda_function=self.validate_raw_lambda,
            payload=sfn.TaskInput.from_object({
                "bucket": sfn.JsonPath.string_at("$.bucket"),
                "key": sfn.JsonPath.string_at("$.key"),
                "correlation_id": sfn.JsonPath.string_at("$.correlation_id")
            }),
            result_path="$.validate_result"
        )

        clean_task = tasks.LambdaInvoke(
            self,
            "CleanData",
            lambda_function=self.clean_data_lambda,
            payload=sfn.TaskInput.from_object({
                "bucket": sfn.JsonPath.string_at("$.bucket"),
                "key": sfn.JsonPath.string_at("$.key"),
                "processed_bucket": f"{config['bucket_prefix']}-processed-{config['env']}",
                "correlation_id": sfn.JsonPath.string_at("$.correlation_id")
            }),
            result_path="$.clean_result"
        )

        enrich_task = tasks.LambdaInvoke(
            self,
            "EnrichMetadata",
            lambda_function=self.enrich_metadata_lambda,
            payload=sfn.TaskInput.from_object({
                "clean_result": sfn.JsonPath.object_at("$.clean_result.Payload"),
                "lookup_table": f"{config['dynamodb_prefix']}-lookup",
                "correlation_id": sfn.JsonPath.string_at("$.correlation_id")
            }),
            result_path="$.enrich_result"
        )

        xml_task = tasks.LambdaInvoke(
            self,
            "ConvertToXML",
            lambda_function=self.convert_to_xml_lambda,
            payload=sfn.TaskInput.from_object({
                "enrich_result": sfn.JsonPath.object_at("$.enrich_result.Payload"),
                "curated_bucket": f"{config['bucket_prefix']}-curated-{config['env']}",
                "correlation_id": sfn.JsonPath.string_at("$.correlation_id")
            }),
            result_path="$.xml_result"
        )

        # ---------- Enrichment Result Check ----------
        check_enrich_result = sfn.Choice(self, "CheckEnrichmentResult")

        # ---------- Update FAILED ----------
        mark_failed = tasks.DynamoUpdateItem(
            self,
            "MarkFailed",
            table=self.file_metadata_table,
            key={
                "file_id": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.format(
                        "{}:{}",
                        sfn.JsonPath.string_at("$.bucket"),
                        sfn.JsonPath.string_at("$.key")
                    )
                )
            },
            update_expression="""
                SET #s = :status,
                    reason = :reason,
                    missing_keys = :keys,
                    last_updated = :updated
            """,
            expression_attribute_names={
                "#s": "status"
            },
            expression_attribute_values={
                ":status": tasks.DynamoAttributeValue.from_string("FAILED"),
                ":reason": tasks.DynamoAttributeValue.from_string("Missing lookup data"),

                # ✅ THIS IS THE KEY FIX
                ":keys": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.json_to_string(
                        sfn.JsonPath.list_at("$.enrich_result.Payload.missing_keys")
                    )
                ),

                ":updated": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.State.EnteredTime")
                )
            }
        )

        # ---------- Update SUCCESS ----------
        mark_success = tasks.DynamoUpdateItem(
            self,
            "MarkSuccess",
            table=self.file_metadata_table,
            key={
                "file_id": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.format(
                        "{}:{}",
                        sfn.JsonPath.string_at("$.bucket"),
                        sfn.JsonPath.string_at("$.key")
                    )
                )
            },
            update_expression="""
                SET #s = :status,
                    last_updated = :updated
            """,
            expression_attribute_names={"#s": "status"},
            expression_attribute_values={
                ":status": tasks.DynamoAttributeValue.from_string("COMPLETED"),
                ":updated": tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.State.EnteredTime")
                )
            }
        )

        check_enrich_result.when(
            sfn.Condition.string_equals("$.enrich_result.Payload.status", "LOOKUP_MISSING"),
            mark_failed.next(sfn.Fail(self, "LookupMissing"))
        )

        check_enrich_result.otherwise(
            xml_task.next(mark_success)
        )

        # ---------- Workflow ----------
        definition = (
            check_metadata
            .next(
                already_processed.otherwise(
                    create_metadata
                    .next(validate_task)
                    .next(clean_task)
                    .next(enrich_task)
                    .next(check_enrich_result)
                )
            )
        )

        self.state_machine = sfn.StateMachine(
            self,
            "ETLStateMachine",
            state_machine_name=f"etl-pipeline-{config['env']}",
            definition_body=sfn.DefinitionBody.from_chainable(definition),
            timeout=Duration.minutes(10)
        )

        events.Rule(
            self,
            "RawCsvUploadRule",
            rule_name=f"etl-raw-upload-{config['env']}",
            event_pattern=events.EventPattern(
                source=["aws.s3"],
                detail_type=["Object Created"],
                detail={
                    "bucket": {
                        "name": [f"{config['bucket_prefix']}-raw-{config['env']}"]
                    },
                    "object": {
                        "key": [
                            {"prefix": "raw/"},
                            {"wildcard": "*.csv"}
                        ]
                    }
                }
            ),
            targets=[
                targets.SfnStateMachine(
                    self.state_machine,
                    input=events.RuleTargetInput.from_object({
                        "bucket": events.EventField.from_path("$.detail.bucket.name"),
                        "key": events.EventField.from_path("$.detail.object.key"),
                        "processed_bucket": f"{config['bucket_prefix']}-processed-{config['env']}",
                        "curated_bucket": f"{config['bucket_prefix']}-curated-{config['env']}",
                        "lookup_table": f"{config['dynamodb_prefix']}-lookup",
                        "correlation_id": events.EventField.from_path("$.id")
                    })
                )
            ]
        )

        self.state_machine.grant_start_execution(
            iam.ServicePrincipal("events.amazonaws.com")
        )

        self.file_metadata_table.grant_read_write_data(self.state_machine)


        # ---------------------------
        # 9. CloudWatch Alarms
        # ---------------------------

        self.lambda_error_alarm(self.validate_raw_lambda, "ValidateErrors")
        self.lambda_error_alarm(self.clean_data_lambda, "CleanErrors")
        self.lambda_error_alarm(self.enrich_metadata_lambda, "EnrichErrors")
        self.lambda_error_alarm(self.convert_to_xml_lambda, "XmlErrors")


        # if step function failed
        cw.Alarm(
            self,
            "ETLStateMachineFailedAlarm",
            alarm_name=f"etl-sm-failed-{config['env']}",
            metric=self.state_machine.metric_failed(),
            threshold=1,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
        )

        # lambda errors
        def lambda_error_alarm(self, fn, name):
            return cw.Alarm(
                self,
                name,
                alarm_name=f"{fn.function_name}-errors",
                metric=fn.metric_errors(),
                threshold=1,
                evaluation_periods=1,
                datapoints_to_alarm=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
            )

        # lambda throttles (for prod)
        cw.Alarm(
            self,
            "EnrichLambdaThrottle",
            alarm_name=f"enrich-throttle-{config['env']}",
            metric=self.enrich_metadata_lambda.metric_throttles(),
            threshold=1,
            evaluation_periods=1
        )

        # dynamodb throttles (lookup table)
        cw.Alarm(
            self,
            "LookupTableThrottle",
            alarm_name=f"lookup-ddb-throttle-{config['env']}",
            metric=lookup_table.metric_throttled_requests(),
            threshold=1,
            evaluation_periods=1
        )

