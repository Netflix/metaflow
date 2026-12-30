import time

from metaflow.metaflow_config import SFN_DYNAMO_DB_TABLE


# Keep each DynamoDB item well below the 400 KiB limit even for large
# Distributed Map foreaches where `for_each_cardinality` (NS) shares chunk 0
# with `parent_task_ids_for_foreach_join` (SS).
_FOREACH_JOIN_CHUNK_SIZE = 4000


def _parse_foreach_join_task_id(entry):
    # Entries written with split indices have the form "<index>:<task_id>".
    # Legacy unprefixed entries are preserved after indexed entries.
    prefix, sep, task_id = entry.partition(":")
    if sep and prefix and task_id and all("0" <= c <= "9" for c in prefix):
        return (0, int(prefix), task_id)
    return (1, 0, entry)


def _foreach_join_chunk_key(foreach_split_task_id, chunk_idx):
    if chunk_idx == 0:
        return foreach_split_task_id
    return "%s:%d" % (foreach_split_task_id, chunk_idx)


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
        self,
        foreach_split_task_id,
        foreach_join_parent_task_id,
        split_index=None,
        ttl=None,
    ):
        if split_index is not None:
            idx = int(split_index)
            value = "%d:%s" % (idx, foreach_join_parent_task_id)
            chunk_idx = idx // _FOREACH_JOIN_CHUNK_SIZE
        else:
            value = foreach_join_parent_task_id
            chunk_idx = 0

        item_key = _foreach_join_chunk_key(foreach_split_task_id, chunk_idx)
        update_kwargs = {
            "TableName": self.name,
            "Key": {"pathspec": {"S": item_key}},
            "UpdateExpression": "ADD parent_task_ids_for_foreach_join :val",
            "ExpressionAttributeValues": {":val": {"SS": [value]}},
        }
        if chunk_idx > 0 and ttl is not None:
            update_kwargs["UpdateExpression"] = (
                "ADD parent_task_ids_for_foreach_join :val "
                "SET #ttl = if_not_exists(#ttl, :ttl)"
            )
            update_kwargs["ExpressionAttributeNames"] = {"#ttl": "ttl"}
            update_kwargs["ExpressionAttributeValues"][":ttl"] = {"N": str(ttl)}

        ex = None
        for attempt in range(10):
            try:
                return self._client.update_item(**update_kwargs)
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
            ProjectionExpression="parent_task_ids_for_foreach_join, for_each_cardinality",
            ConsistentRead=True,
        )
        item = response["Item"]
        raw_ids = list(item.get("parent_task_ids_for_foreach_join", {}).get("SS", []))
        cardinality = len(item.get("for_each_cardinality", {}).get("NS", []))
        if cardinality > _FOREACH_JOIN_CHUNK_SIZE:
            num_chunks = (
                cardinality + _FOREACH_JOIN_CHUNK_SIZE - 1
            ) // _FOREACH_JOIN_CHUNK_SIZE
            for chunk_idx in range(1, num_chunks):
                chunk_resp = self._client.get_item(
                    TableName=self.name,
                    Key={
                        "pathspec": {
                            "S": _foreach_join_chunk_key(
                                foreach_split_task_id, chunk_idx
                            )
                        }
                    },
                    ProjectionExpression="parent_task_ids_for_foreach_join",
                    ConsistentRead=True,
                )
                chunk_item = chunk_resp.get("Item")
                if chunk_item and "parent_task_ids_for_foreach_join" in chunk_item:
                    raw_ids.extend(chunk_item["parent_task_ids_for_foreach_join"]["SS"])
        parsed = [_parse_foreach_join_task_id(entry) for entry in raw_ids]
        parsed.sort(key=lambda entry: (entry[0], entry[1]))
        return [task_id for _, _, task_id in parsed]
