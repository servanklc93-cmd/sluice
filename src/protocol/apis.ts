// The requests this broker answers, field by field, from Kafka's message
// definitions (clients/src/main/resources/common/message/*.json). Versions
// past `max` aren't advertised, so clients never send them.

import { f, type Field } from "./schema.js";

export interface Api {
  key: number;
  name: string;
  min: number;
  max: number;
  flexible: number; // first version with compact encoding and tagged fields
  request: Field[];
  response: Field[];
}

const throttle = (versions = "0+") => f("throttleTimeMs", "int32", versions);

const Produce: Api = {
  key: 0, name: "Produce", min: 3, max: 9, flexible: 9,
  request: [
    f("transactionalId", "string", "3+", "3+"),
    f("acks", "int16"),
    f("timeoutMs", "int32"),
    f("topics", [
      f("name", "string"),
      f("partitions", [f("index", "int32"), f("records", "records", undefined, "0+")]),
    ]),
  ],
  response: [
    f("responses", [
      f("name", "string"),
      f("partitions", [
        f("index", "int32"),
        f("errorCode", "int16"),
        f("baseOffset", "int64"),
        f("logAppendTimeMs", "int64", "2+"),
        f("logStartOffset", "int64", "5+"),
        f("recordErrors", [f("batchIndex", "int32"), f("message", "string", undefined, "0+")], "8+"),
        f("errorMessage", "string", "8+", "8+"),
      ]),
    ]),
    throttle("1+"),
  ],
};

const Fetch: Api = {
  key: 1, name: "Fetch", min: 4, max: 12, flexible: 12,
  request: [
    f("replicaId", "int32"),
    f("maxWaitMs", "int32"),
    f("minBytes", "int32"),
    f("maxBytes", "int32"),
    f("isolationLevel", "int8"),
    f("sessionId", "int32", "7+"),
    f("sessionEpoch", "int32", "7+"),
    f("topics", [
      f("topic", "string"),
      f("partitions", [
        f("partition", "int32"),
        f("currentLeaderEpoch", "int32", "9+"),
        f("fetchOffset", "int64"),
        f("lastFetchedEpoch", "int32", "12+"),
        f("logStartOffset", "int64", "5+"),
        f("partitionMaxBytes", "int32"),
      ]),
    ]),
    f("forgottenTopics", [f("topic", "string"), f("partitions", "int32[]")], "7+"),
    f("rackId", "string", "11+"),
  ],
  response: [
    throttle(),
    f("errorCode", "int16", "7+"),
    f("sessionId", "int32", "7+"),
    f("responses", [
      f("topic", "string"),
      f("partitions", [
        f("partitionIndex", "int32"),
        f("errorCode", "int16"),
        f("highWatermark", "int64"),
        f("lastStableOffset", "int64"),
        f("logStartOffset", "int64", "5+"),
        f("abortedTransactions", [f("producerId", "int64"), f("firstOffset", "int64")], undefined, "4+"),
        f("preferredReadReplica", "int32", "11+"),
        f("records", "records", undefined, "0+"),
      ]),
    ]),
  ],
};

const ListOffsets: Api = {
  key: 2, name: "ListOffsets", min: 1, max: 7, flexible: 6,
  request: [
    f("replicaId", "int32"),
    f("isolationLevel", "int8", "2+"),
    f("topics", [
      f("name", "string"),
      f("partitions", [f("partitionIndex", "int32"), f("currentLeaderEpoch", "int32", "4+"), f("timestamp", "int64")]),
    ]),
  ],
  response: [
    throttle("2+"),
    f("topics", [
      f("name", "string"),
      f("partitions", [
        f("partitionIndex", "int32"),
        f("errorCode", "int16"),
        f("timestamp", "int64"),
        f("offset", "int64"),
        f("leaderEpoch", "int32", "4+"),
      ]),
    ]),
  ],
};

const Metadata: Api = {
  key: 3, name: "Metadata", min: 0, max: 12, flexible: 9,
  request: [
    f("topics", [f("topicId", "uuid", "10+"), f("name", "string", undefined, "10+")], undefined, "1+"),
    f("allowAutoTopicCreation", "bool", "4+"),
    f("includeClusterAuthorizedOperations", "bool", "8-10"),
    f("includeTopicAuthorizedOperations", "bool", "8+"),
  ],
  response: [
    throttle("3+"),
    f("brokers", [f("nodeId", "int32"), f("host", "string"), f("port", "int32"), f("rack", "string", "1+", "1+")]),
    f("clusterId", "string", "2+", "2+"),
    f("controllerId", "int32", "1+"),
    f("topics", [
      f("errorCode", "int16"),
      f("name", "string", undefined, "12+"),
      f("topicId", "uuid", "10+"),
      f("isInternal", "bool", "1+"),
      f("partitions", [
        f("errorCode", "int16"),
        f("partitionIndex", "int32"),
        f("leaderId", "int32"),
        f("leaderEpoch", "int32", "7+"),
        f("replicaNodes", "int32[]"),
        f("isrNodes", "int32[]"),
        f("offlineReplicas", "int32[]", "5+"),
      ]),
      f("topicAuthorizedOperations", "int32", "8+"),
    ]),
    f("clusterAuthorizedOperations", "int32", "8-10"),
  ],
};

const OffsetCommit: Api = {
  key: 8, name: "OffsetCommit", min: 0, max: 8, flexible: 8,
  request: [
    f("groupId", "string"),
    f("generationId", "int32", "1+"),
    f("memberId", "string", "1+"),
    f("groupInstanceId", "string", "7+", "7+"),
    f("retentionTimeMs", "int64", "2-4"),
    f("topics", [
      f("name", "string"),
      f("partitions", [
        f("partitionIndex", "int32"),
        f("committedOffset", "int64"),
        f("committedLeaderEpoch", "int32", "6+"),
        f("commitTimestamp", "int64", "1"),
        f("committedMetadata", "string", undefined, "0+"),
      ]),
    ]),
  ],
  response: [
    throttle("3+"),
    f("topics", [f("name", "string"), f("partitions", [f("partitionIndex", "int32"), f("errorCode", "int16")])]),
  ],
};

const OffsetFetch: Api = {
  key: 9, name: "OffsetFetch", min: 0, max: 7, flexible: 6,
  request: [
    f("groupId", "string"),
    f("topics", [f("name", "string"), f("partitionIndexes", "int32[]")], undefined, "2+"),
    f("requireStable", "bool", "7+"),
  ],
  response: [
    throttle("3+"),
    f("topics", [
      f("name", "string"),
      f("partitions", [
        f("partitionIndex", "int32"),
        f("committedOffset", "int64"),
        f("committedLeaderEpoch", "int32", "5+"),
        f("metadata", "string", undefined, "0+"),
        f("errorCode", "int16"),
      ]),
    ]),
    f("errorCode", "int16", "2+"),
  ],
};

const FindCoordinator: Api = {
  key: 10, name: "FindCoordinator", min: 0, max: 4, flexible: 3,
  request: [
    f("key", "string", "0-3"),
    f("keyType", "int8", "1+"),
    f("coordinatorKeys", "string[]", "4+"),
  ],
  response: [
    throttle("1+"),
    f("errorCode", "int16", "0-3"),
    f("errorMessage", "string", "1-3", "1-3"),
    f("nodeId", "int32", "0-3"),
    f("host", "string", "0-3"),
    f("port", "int32", "0-3"),
    f("coordinators", [
      f("key", "string"),
      f("nodeId", "int32"),
      f("host", "string"),
      f("port", "int32"),
      f("errorCode", "int16"),
      f("errorMessage", "string", undefined, "0+"),
    ], "4+"),
  ],
};

const JoinGroup: Api = {
  key: 11, name: "JoinGroup", min: 0, max: 7, flexible: 6,
  request: [
    f("groupId", "string"),
    f("sessionTimeoutMs", "int32"),
    f("rebalanceTimeoutMs", "int32", "1+"),
    f("memberId", "string"),
    f("groupInstanceId", "string", "5+", "5+"),
    f("protocolType", "string"),
    f("protocols", [f("name", "string"), f("metadata", "bytes")]),
  ],
  response: [
    throttle("2+"),
    f("errorCode", "int16"),
    f("generationId", "int32"),
    f("protocolType", "string", "7+", "7+"),
    f("protocolName", "string", undefined, "7+"),
    f("leader", "string"),
    f("memberId", "string"),
    f("members", [f("memberId", "string"), f("groupInstanceId", "string", "5+", "5+"), f("metadata", "bytes")]),
  ],
};

const Heartbeat: Api = {
  key: 12, name: "Heartbeat", min: 0, max: 4, flexible: 4,
  request: [
    f("groupId", "string"),
    f("generationId", "int32"),
    f("memberId", "string"),
    f("groupInstanceId", "string", "3+", "3+"),
  ],
  response: [throttle("1+"), f("errorCode", "int16")],
};

const LeaveGroup: Api = {
  key: 13, name: "LeaveGroup", min: 0, max: 4, flexible: 4,
  request: [
    f("groupId", "string"),
    f("memberId", "string", "0-2"),
    f("members", [f("memberId", "string"), f("groupInstanceId", "string", undefined, "0+")], "3+"),
  ],
  response: [
    throttle("1+"),
    f("errorCode", "int16"),
    f("members", [f("memberId", "string"), f("groupInstanceId", "string", undefined, "0+"), f("errorCode", "int16")], "3+"),
  ],
};

const SyncGroup: Api = {
  key: 14, name: "SyncGroup", min: 0, max: 5, flexible: 4,
  request: [
    f("groupId", "string"),
    f("generationId", "int32"),
    f("memberId", "string"),
    f("groupInstanceId", "string", "3+", "3+"),
    f("protocolType", "string", "5+", "5+"),
    f("protocolName", "string", "5+", "5+"),
    f("assignments", [f("memberId", "string"), f("assignment", "bytes")]),
  ],
  response: [
    throttle("1+"),
    f("errorCode", "int16"),
    f("protocolType", "string", "5+", "5+"),
    f("protocolName", "string", "5+", "5+"),
    f("assignment", "bytes"),
  ],
};

const DescribeGroups: Api = {
  key: 15, name: "DescribeGroups", min: 0, max: 5, flexible: 5,
  request: [f("groups", "string[]"), f("includeAuthorizedOperations", "bool", "3+")],
  response: [
    throttle("1+"),
    f("groups", [
      f("errorCode", "int16"),
      f("groupId", "string"),
      f("groupState", "string"),
      f("protocolType", "string"),
      f("protocolData", "string"),
      f("members", [
        f("memberId", "string"),
        f("groupInstanceId", "string", "4+", "4+"),
        f("clientId", "string"),
        f("clientHost", "string"),
        f("memberMetadata", "bytes"),
        f("memberAssignment", "bytes"),
      ]),
      f("authorizedOperations", "int32", "3+"),
    ]),
  ],
};

const ListGroups: Api = {
  key: 16, name: "ListGroups", min: 0, max: 4, flexible: 3,
  request: [f("statesFilter", "string[]", "4+")],
  response: [
    throttle("1+"),
    f("errorCode", "int16"),
    f("groups", [f("groupId", "string"), f("protocolType", "string"), f("groupState", "string", "4+")]),
  ],
};

const ApiVersions: Api = {
  key: 18, name: "ApiVersions", min: 0, max: 3, flexible: 3,
  request: [f("clientSoftwareName", "string", "3+"), f("clientSoftwareVersion", "string", "3+")],
  response: [
    f("errorCode", "int16"),
    f("apiKeys", [f("apiKey", "int16"), f("minVersion", "int16"), f("maxVersion", "int16")]),
    throttle("1+"),
  ],
};

const CreateTopics: Api = {
  key: 19, name: "CreateTopics", min: 0, max: 5, flexible: 5,
  request: [
    f("topics", [
      f("name", "string"),
      f("numPartitions", "int32"),
      f("replicationFactor", "int16"),
      f("assignments", [f("partitionIndex", "int32"), f("brokerIds", "int32[]")]),
      f("configs", [f("name", "string"), f("value", "string", undefined, "0+")]),
    ]),
    f("timeoutMs", "int32"),
    f("validateOnly", "bool", "1+"),
  ],
  response: [
    throttle("2+"),
    f("topics", [
      f("name", "string"),
      f("errorCode", "int16"),
      f("errorMessage", "string", "1+", "0+"),
      f("numPartitions", "int32", "5+"),
      f("replicationFactor", "int16", "5+"),
      f("configs", [
        f("name", "string"),
        f("value", "string", undefined, "0+"),
        f("readOnly", "bool"),
        f("configSource", "int8"),
        f("isSensitive", "bool"),
      ], "5+", "5+"),
    ]),
  ],
};

const DeleteTopics: Api = {
  key: 20, name: "DeleteTopics", min: 0, max: 4, flexible: 4,
  request: [f("topicNames", "string[]"), f("timeoutMs", "int32")],
  response: [throttle("1+"), f("responses", [f("name", "string"), f("errorCode", "int16")])],
};

const InitProducerId: Api = {
  key: 22, name: "InitProducerId", min: 0, max: 4, flexible: 2,
  request: [
    f("transactionalId", "string", undefined, "0+"),
    f("transactionTimeoutMs", "int32"),
    f("producerId", "int64", "3+"),
    f("producerEpoch", "int16", "3+"),
  ],
  response: [throttle(), f("errorCode", "int16"), f("producerId", "int64"), f("producerEpoch", "int16")],
};

export const APIS: Api[] = [
  Produce, Fetch, ListOffsets, Metadata, OffsetCommit, OffsetFetch, FindCoordinator,
  JoinGroup, Heartbeat, LeaveGroup, SyncGroup, DescribeGroups, ListGroups, ApiVersions, CreateTopics, DeleteTopics, InitProducerId,
];
export const API_BY_KEY = new Map(APIS.map((a) => [a.key, a]));
export const KEY = Object.fromEntries(APIS.map((a) => [a.name, a.key])) as Record<string, number>;

export const ERR = {
  UNKNOWN_SERVER_ERROR: -1,
  NONE: 0,
  OFFSET_OUT_OF_RANGE: 1,
  CORRUPT_MESSAGE: 2,
  UNKNOWN_TOPIC_OR_PARTITION: 3,
  LEADER_NOT_AVAILABLE: 5,
  REQUEST_TIMED_OUT: 7,
  MESSAGE_TOO_LARGE: 10,
  COORDINATOR_NOT_AVAILABLE: 15,
  NOT_COORDINATOR: 16,
  INVALID_TOPIC_EXCEPTION: 17,
  RECORD_LIST_TOO_LARGE: 18,
  INVALID_REQUIRED_ACKS: 21,
  ILLEGAL_GENERATION: 22,
  INCONSISTENT_GROUP_PROTOCOL: 23,
  INVALID_GROUP_ID: 24,
  UNKNOWN_MEMBER_ID: 25,
  INVALID_SESSION_TIMEOUT: 26,
  REBALANCE_IN_PROGRESS: 27,
  UNSUPPORTED_VERSION: 35,
  TOPIC_ALREADY_EXISTS: 36,
  INVALID_PARTITIONS: 37,
  INVALID_REPLICATION_FACTOR: 38,
  INVALID_CONFIG: 40,
  INVALID_REQUEST: 42,
  UNSUPPORTED_FOR_MESSAGE_FORMAT: 43,
  OUT_OF_ORDER_SEQUENCE_NUMBER: 45,
  DUPLICATE_SEQUENCE_NUMBER: 46,
  INVALID_PRODUCER_EPOCH: 47,
  TRANSACTIONAL_ID_AUTHORIZATION_FAILED: 53,
  UNKNOWN_PRODUCER_ID: 59,
  UNSUPPORTED_COMPRESSION_TYPE: 76,
  MEMBER_ID_REQUIRED: 79,
  INVALID_RECORD: 87,
} as const;
