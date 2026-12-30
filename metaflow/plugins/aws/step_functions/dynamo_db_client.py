import time

from metaflow.metaflow_config import SFN_DYNAMO_DB_TABLE


def _parse_foreach_join_task_id(entry):
    # Entries written with split indices have the form "<index>:<task_id>".
    # Legacy unprefixed entries are preserved after indexed entries.
    prefix, sep, task_id = entry.partition(":")
    if sep and prefix.isascii() and prefix.isdigit() and task_id:
        return (0, int(prefix), task_id)
    return (1, 0, entry)


class DynamoDbClient(object):
    def __init__(self):
        from ..aws_client import get_aws_client

        self._client = get_aws_client("dynamodb")
        self.name = SFN_DYNAMO_DB_TABLE

    def save_foreach_cardinality(self, foreach_split_task_id, foreach_cardinality, ttl):
        return self._client.put_item(
            TableName=self.name,
            Item={
                "pathspec": {"S": foreach_split_task_id},
                "for_each_cardinality": {
                    "NS": list(map(str, range(foreach_cardinality)))
                },
                "ttl": {"N": str(ttl)},
            },
        )

    def save_parent_task_id_for_foreach_join(
        self, foreach_split_task_id, foreach_join_parent_task_id, split_index=None
    ):
        value = (
            "%d:%s" % (int(split_index), foreach_join_parent_task_id)
            if split_index is not None
            else foreach_join_parent_task_id
        )
        ex = None
        for attempt in range(10):
            try:
                return self._client.update_item(
                    TableName=self.name,
                    Key={"pathspec": {"S": foreach_split_task_id}},
                    UpdateExpression="ADD parent_task_ids_for_foreach_join :val",
                    ExpressionAttributeValues={":val": {"SS": [value]}},
                )
            except self._client.exceptions.ClientError as error:
                ex = error
                if (
                    error.response["Error"]["Code"]
                    == "ProvisionedThroughputExceededException"
                ):
                    # hopefully, enough time for AWS to scale up! otherwise
                    # ensure sufficient on-demand throughput for dynamo db
                    # is provisioned ahead of time
                    sleep_time = min((2**attempt) * 10, 60)
                    time.sleep(sleep_time)
                else:
                    raise
        raise ex

    def get_parent_task_ids_for_foreach_join(self, foreach_split_task_id):
        response = self._client.get_item(
            TableName=self.name,
            Key={"pathspec": {"S": foreach_split_task_id}},
            ProjectionExpression="parent_task_ids_for_foreach_join",
            ConsistentRead=True,
        )
        raw_ids = response["Item"]["parent_task_ids_for_foreach_join"]["SS"]
        parsed = [_parse_foreach_join_task_id(entry) for entry in raw_ids]
        parsed.sort(key=lambda item: (item[0], item[1]))
        return [task_id for _, _, task_id in parsed]
