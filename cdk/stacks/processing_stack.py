from aws_cdk import (
    Stack,
    Duration,
    aws_sqs as sqs,
    aws_sns as sns,
    aws_sns_subscriptions as subs
)
from constructs import Construct


class ProcessingStack(Stack):
    def __init__(self, scope: Construct, id: str, config: dict, kms_key, **kwargs):
        super().__init__(scope, id, **kwargs)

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
