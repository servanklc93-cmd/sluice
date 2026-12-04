// Shutting down must not wait on clients: a fetch parked in a long poll is
// woken and its connection closed, so close() returns promptly.
import { expect, it } from "vitest";
import { KEY } from "../src/protocol/apis.js";
import { RawClient, startBroker } from "./helpers.js";

it("close() doesn't wait for long-polling fetches or open connections", async () => {
  const broker = await startBroker(); // default cap: a fetch may wait 30 s
  const c = await RawClient.connect(broker.port);
  await c.request(KEY.Metadata, 12, { topics: [{ topicId: null, name: "quiet" }], allowAutoTopicCreation: true, includeTopicAuthorizedOperations: false });
  const part = { partition: 0, currentLeaderEpoch: -1, fetchOffset: 0, logStartOffset: -1, partitionMaxBytes: 1 << 16 };
  c.request(KEY.Fetch, 12, { replicaId: -1, maxWaitMs: 25_000, minBytes: 1, maxBytes: 1 << 16, isolationLevel: 0, sessionId: 0, sessionEpoch: -1, topics: [{ topic: "quiet", partitions: [part] }], forgottenTopics: [], rackId: "" }, 30_000).catch(() => {});
  await new Promise((r) => setTimeout(r, 100)); // let it park
  const t0 = Date.now();
  await broker.close();
  expect(Date.now() - t0).toBeLessThan(1000);
  await new Promise((r) => setTimeout(r, 50));
  expect(c.closed).toBe(true);
});
