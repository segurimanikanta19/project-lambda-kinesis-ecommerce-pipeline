from aws_cdk import (
    Stack,
    RemovalPolicy,
    Duration,
    aws_s3 as s3,
    aws_iam as iam,
    aws_kinesisfirehose as firehose,
    aws_glue as glue,
    aws_events as events,
    aws_events_targets as targets,
)
from constructs import Construct


class AwsClickstreamAnalysisStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)
        # create s3 bucket comment below block if bucket is manually created
        raw_bucket = s3.Bucket(
            self,
            "RawClickstreamBucket",
            bucket_name="megazone-clickstream-raw-demo",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            removal_policy=RemovalPolicy.RETAIN,
            auto_delete_objects=False
        )
        # uncomment this block if s3 bucket is created manually
        # raw_bucket = s3.Bucket.from_bucket_name(
        #     self,
        #     "RawClickstreamBucket",
        #     "megazone-clickstream-raw-demo"
        # )
        # create s3 bucket comment below block if bucket is manually created
        processed_bucket = s3.Bucket(
            self,
            "ProcessedClickstreamBucket",
            bucket_name="megazone-clickstream-processed-demo",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            removal_policy=RemovalPolicy.RETAIN,
            auto_delete_objects=False
        )
        # uncomment this block if s3 bucket is created manually
        # processed_bucket = s3.Bucket.from_bucket_name(
        #     self,
        #     "ProcessedClickstreamBucket",
        #     "megazone-clickstream-processed-demo"
        # )

        firehose_role = iam.Role(
            self,
            "FirehoseDeliveryRole",
            assumed_by=iam.ServicePrincipal("firehose.amazonaws.com")
        )
        raw_bucket.grant_write(firehose_role)
        firehose.CfnDeliveryStream(
            self,
            "ClickstreamFirehose",
            delivery_stream_name="megazone-clickstream-firehose",
            delivery_stream_type="DirectPut",
            s3_destination_configuration=firehose.CfnDeliveryStream.S3DestinationConfigurationProperty(
                bucket_arn=raw_bucket.bucket_arn,
                role_arn=firehose_role.role_arn,
                prefix="year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/",
                error_output_prefix="errors/!{firehose:error-output-type}/",
                buffering_hints=firehose.CfnDeliveryStream.BufferingHintsProperty(
                    interval_in_seconds=60,
                    size_in_m_bs=1
                ),
                compression_format="GZIP"
            )
        )

        glue_role = iam.Role(
            self,
            "GlueJobRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com")
        )

        glue_role.add_managed_policy(
            iam.ManagedPolicy.from_aws_managed_policy_name(
                "service-role/AWSGlueServiceRole"
            )
        )

        raw_bucket.grant_read(glue_role)
        processed_bucket.grant_read_write(glue_role)

        glue_job = glue.CfnJob(
            self,
            "ClickstreamGlueJob",
            name="clickstream-json-to-parquet",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=(
                    "s3://megazone-clickstream-processed-demo/"
                    "scripts/glue_clickstream_json_to_parquet.py"
                ),
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1
            ),
            default_arguments={
                "--job-bookmark-option": "job-bookmark-enable"
            },
            timeout=30
        )

        glue_database = glue.CfnDatabase(
            self,
            "ClickstreamGlueDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="clickstream_db"
            )
        )
        crawler_role = iam.Role(
            self,
            "GlueCrawlerRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com")
        )

        crawler_role.add_managed_policy(
            iam.ManagedPolicy.from_aws_managed_policy_name(
                "service-role/AWSGlueServiceRole"
            )
        )
        processed_bucket.grant_read(crawler_role)
        glue.CfnCrawler(
            self,
            "ClickstreamCrawler",
            role=crawler_role.role_arn,
            database_name=glue_database.ref,
            targets=glue.CfnCrawler.TargetsProperty(
                s3_targets=[
                    glue.CfnCrawler.S3TargetProperty(
                        path=f"s3://{processed_bucket.bucket_name}/"
                    )
                ]
            ),
            table_prefix="clickstream_",
            schema_change_policy=glue.CfnCrawler.SchemaChangePolicyProperty(
                update_behavior="UPDATE_IN_DATABASE",
                delete_behavior="LOG"
            )
        )

        #uncomment below both blocks to schedule the glue job for every 15 mins

        # schedule_rule = events.Rule(
        #     self,
        #     "GlueBatchSchedule",
        #     schedule=events.Schedule.rate(Duration.minutes(15))
        # )

        # schedule_rule.add_target(
        #     targets.GlueStartJobRun(
        #         glue_job_name=glue_job.name
        #     )
        # )

