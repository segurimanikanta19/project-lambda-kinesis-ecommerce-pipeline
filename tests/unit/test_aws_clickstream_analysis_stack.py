import aws_cdk as cdk
from aws_cdk.assertions import Template

from aws_clickstream_analysis.aws_clickstream_analysis_stack import (
    AwsClickstreamAnalysisStack
)


def get_template():
    app = cdk.App()
    stack = AwsClickstreamAnalysisStack(app, "TestStack")
    return Template.from_stack(stack)


def test_s3_buckets_created():
    template = get_template()

    template.has_resource_properties(
        "AWS::S3::Bucket",
        {
            "BucketName": "megazone-clickstream-raw-demo"
        }
    )

    template.has_resource_properties(
        "AWS::S3::Bucket",
        {
            "BucketName": "megazone-clickstream-processed-demo"
        }
    )


def test_s3_buckets_have_retain_policy():
    template = get_template()

    template.has_resource(
        "AWS::S3::Bucket",
        {
            "DeletionPolicy": "Retain"
        }
    )


def test_firehose_delivery_stream_exists():
    template = get_template()

    template.resource_count_is(
        "AWS::KinesisFirehose::DeliveryStream",
        1
    )


def test_glue_job_exists():
    template = get_template()

    template.resource_count_is(
        "AWS::Glue::Job",
        1
    )

# uncomment this test when eventscheduler block is uncommented in CDK block
# def test_eventbridge_rule_exists():
#     template = get_template()
#
#     template.resource_count_is(
#         "AWS::Events::Rule",
#         1
#     )
