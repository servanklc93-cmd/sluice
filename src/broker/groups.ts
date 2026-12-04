// The group coordinator: Kafka's classic rebalance protocol.
//
//   Empty ──join──▶ PreparingRebalance ──everyone rejoined (or timeout)──▶
//   CompletingRebalance ──leader sends assignments (SyncGroup)──▶ Stable
//
// The broker never decides who gets which partition. It collects the
// members, picks one as leader, gives the leader everyone's subscription,
// and hands each member the assignment the leader sends back. A member that
// joins, leaves, or misses its heartbeats sends the group back to
// PreparingRebalance; the others find out from their next heartbeat
// (REBALANCE_IN_PROGRESS) and join again.

import crypto from "node:crypto";
import { ERR } from "../protocol/apis.js";

type State = "Empty" | "PreparingRebalance" | "CompletingRebalance" | "Stable";

interface Protocol { name: string; metadata: Buffer }

export interface JoinResult {
  errorCode: number;
  generationId: number;
  protocolType: string | null;
  protocolName: string | null;
  leader: string;
  memberId: string;
  members: { memberId: string; groupInstanceId: string | null; metadata: Buffer }[];
}

interface Member {
  id: string;
  clientId: string;
  clientHost: string;
  instanceId: string | null;
  sessionTimeoutMs: number;
  rebalanceTimeoutMs: number;
  protocolType: string;
  protocols: Protocol[];
  awaitingJoin: ((r: JoinResult) => void) | null;
  awaitingSync: ((r: { errorCode: number; assignment: Buffer }) => void) | null;
  assignment: Buffer;
  timer: NodeJS.Timeout | null;
}

export interface JoinRequest {
  groupId: string;
  memberId: string;
  groupInstanceId: string | null;
  sessionTimeoutMs: number;
  rebalanceTimeoutMs: number;
  protocolType: string;
  protocols: Protocol[];
  requireKnownMemberId: boolean; // JoinGroup v4+
  clientId: string;
  clientHost: string;
}

export interface GroupOptions {
  initialRebalanceDelayMs: number;
  minSessionTimeoutMs: number;
  maxSessionTimeoutMs: number;
}

export class Group {
  state: State = "Empty";
  generation = 0;
  protocolType: string | null = null;
  protocolName: string | null = null;
  leader = "";
  readonly members = new Map<string, Member>();
  private pending = new Map<string, NodeJS.Timeout>(); // ids handed out, not joined yet
  private rebalanceTimer: NodeJS.Timeout | null = null;
  private initialDelayUntil = 0;
  private initialDelayCap = 0;

  constructor(readonly id: string, private opts: GroupOptions, private onChange: (g: Group) => void) {}

  join(req: JoinRequest): Promise<JoinResult> {
    const fail = (errorCode: number, memberId = req.memberId): Promise<JoinResult> =>
      Promise.resolve({ errorCode, generationId: -1, protocolType: null, protocolName: null, leader: "", memberId, members: [] });

    if (req.sessionTimeoutMs < this.opts.minSessionTimeoutMs || req.sessionTimeoutMs > this.opts.maxSessionTimeoutMs) {
      return fail(ERR.INVALID_SESSION_TIMEOUT);
    }
    if (req.protocols.length === 0 || (this.members.size > 0 && (req.protocolType !== this.protocolType || !this.supportsAny(req.protocols)))) {
      return fail(ERR.INCONSISTENT_GROUP_PROTOCOL);
    }

    let memberId = req.memberId;
    if (memberId === "") {
      memberId = `${req.clientId || "member"}-${crypto.randomUUID()}`;
      if (req.requireKnownMemberId) {
        // KIP-394: hand out an id first, so a client that retries a timed-out
        // join doesn't leave a ghost member behind
        this.pending.set(memberId, setTimeout(() => this.pending.delete(memberId), req.sessionTimeoutMs).unref());
        return fail(ERR.MEMBER_ID_REQUIRED, memberId);
      }
    } else if (!this.members.has(memberId) && !this.pending.has(memberId)) {
      return fail(ERR.UNKNOWN_MEMBER_ID);
    }
    const pendingTimer = this.pending.get(memberId);
    if (pendingTimer) { clearTimeout(pendingTimer); this.pending.delete(memberId); }

    return new Promise((resolve) => {
      const existing = this.members.get(memberId);
      const changed = !existing || !sameProtocols(existing.protocols, req.protocols);
      const m: Member = existing ?? {
        id: memberId, clientId: req.clientId, clientHost: req.clientHost, instanceId: req.groupInstanceId, sessionTimeoutMs: 0, rebalanceTimeoutMs: 0,
        protocolType: req.protocolType, protocols: [], awaitingJoin: null, awaitingSync: null,
        assignment: Buffer.alloc(0), timer: null,
      };
      m.sessionTimeoutMs = req.sessionTimeoutMs;
      m.rebalanceTimeoutMs = req.rebalanceTimeoutMs;
      m.protocols = req.protocols;
      if (m.awaitingJoin) m.awaitingJoin(this.joinError(m.id, ERR.UNKNOWN_MEMBER_ID)); // a newer join replaces it
      m.awaitingJoin = resolve;
      if (!existing) {
        this.members.set(memberId, m);
        if (this.members.size === 1) this.protocolType = req.protocolType;
      }
      this.touch(m);

      if (this.state === "Stable" && !changed && m.id !== this.leader) {
        // nothing new: hand back the current generation
        m.awaitingJoin = null;
        resolve(this.joinResult(m));
        return;
      }
      if (this.state === "CompletingRebalance" && !changed) {
        m.awaitingJoin = null;
        resolve(this.joinResult(m));
        return;
      }
      if (this.state !== "PreparingRebalance") this.prepareRebalance(!existing);
      else if (!existing && this.initialDelayUntil > 0) this.extendInitialDelay();
      this.maybeCompleteJoin();
    });
  }

  sync(memberId: string, generationId: number, assignments: { memberId: string; assignment: Buffer }[]): Promise<{ errorCode: number; assignment: Buffer }> {
    const m = this.members.get(memberId);
    const fail = (errorCode: number) => Promise.resolve({ errorCode, assignment: Buffer.alloc(0) });
    if (!m) return fail(ERR.UNKNOWN_MEMBER_ID);
    if (generationId !== this.generation) return fail(ERR.ILLEGAL_GENERATION);
    if (this.state === "PreparingRebalance" || this.state === "Empty") return fail(ERR.REBALANCE_IN_PROGRESS);
    this.touch(m);
    if (this.state === "Stable") return Promise.resolve({ errorCode: ERR.NONE, assignment: m.assignment });

    return new Promise((resolve) => {
      if (m.awaitingSync) m.awaitingSync({ errorCode: ERR.REBALANCE_IN_PROGRESS, assignment: Buffer.alloc(0) });
      m.awaitingSync = resolve;
      if (memberId === this.leader) {
        const given = new Map(assignments.map((a) => [a.memberId, a.assignment]));
        for (const member of this.members.values()) member.assignment = given.get(member.id) ?? Buffer.alloc(0);
        this.state = "Stable";
        for (const member of this.members.values()) {
          if (member.awaitingSync) {
            member.awaitingSync({ errorCode: ERR.NONE, assignment: member.assignment });
            member.awaitingSync = null;
          }
        }
        this.onChange(this);
      }
    });
  }

  heartbeat(memberId: string, generationId: number): number {
    const m = this.members.get(memberId);
    if (!m) return ERR.UNKNOWN_MEMBER_ID;
    if (generationId !== this.generation) return ERR.ILLEGAL_GENERATION;
    this.touch(m);
    if (this.state === "PreparingRebalance") return ERR.REBALANCE_IN_PROGRESS;
    return ERR.NONE;
  }

  leave(memberId: string): number {
    const m = this.members.get(memberId);
    if (!m) return ERR.UNKNOWN_MEMBER_ID;
    this.remove(m, "left");
    return ERR.NONE;
  }

  // may a member commit offsets for this generation?
  canCommit(memberId: string, generationId: number): number {
    if (generationId < 0 && memberId === "") {
      // a consumer that assigns partitions itself, outside any group
      return this.members.size === 0 ? ERR.NONE : ERR.UNKNOWN_MEMBER_ID;
    }
    const m = this.members.get(memberId);
    if (!m) return ERR.UNKNOWN_MEMBER_ID;
    if (generationId !== this.generation) return ERR.ILLEGAL_GENERATION;
    if (this.state === "PreparingRebalance") return ERR.REBALANCE_IN_PROGRESS;
    this.touch(m);
    return ERR.NONE;
  }

  describe() {
    return {
      errorCode: 0,
      groupId: this.id,
      groupState: this.state === "Empty" && this.members.size === 0 ? "Empty" : this.state,
      protocolType: this.protocolType ?? "",
      protocolData: this.state === "Stable" ? this.protocolName ?? "" : "",
      members: [...this.members.values()].map((m) => ({
        memberId: m.id,
        groupInstanceId: m.instanceId,
        clientId: m.clientId,
        clientHost: m.clientHost,
        memberMetadata: this.state === "Stable" ? m.protocols.find((p) => p.name === this.protocolName)?.metadata ?? Buffer.alloc(0) : Buffer.alloc(0),
        memberAssignment: this.state === "Stable" ? m.assignment : Buffer.alloc(0),
      })),
      authorizedOperations: -2147483648,
    };
  }

  shutdown(): void {
    if (this.rebalanceTimer) clearTimeout(this.rebalanceTimer);
    for (const m of this.members.values()) if (m.timer) clearTimeout(m.timer);
    for (const t of this.pending.values()) clearTimeout(t);
  }

  // ---

  private supportsAny(protocols: Protocol[]): boolean {
    const names = new Set(protocols.map((p) => p.name));
    for (const m of this.members.values()) if (!m.protocols.some((p) => names.has(p.name))) return false;
    return true;
  }

  // the protocol every member supports that most of them list first
  private chooseProtocol(): string | null {
    const all = [...this.members.values()];
    const common = all[0].protocols.map((p) => p.name).filter((n) => all.every((m) => m.protocols.some((p) => p.name === n)));
    if (common.length === 0) return null;
    const votes = new Map<string, number>();
    for (const m of all) {
      const pick = m.protocols.find((p) => common.includes(p.name))!.name;
      votes.set(pick, (votes.get(pick) ?? 0) + 1);
    }
    return [...votes].sort((a, b) => b[1] - a[1] || common.indexOf(a[0]) - common.indexOf(b[0]))[0][0];
  }

  // the session clock restarts on every request the member makes
  private touch(m: Member): void {
    if (m.timer) clearTimeout(m.timer);
    m.timer = setTimeout(() => {
      // a member parked in JoinGroup is waiting on us, not dead
      if (m.awaitingJoin) return this.touch(m);
      this.remove(m, "expired");
    }, m.sessionTimeoutMs);
    m.timer.unref();
  }

  private remove(m: Member, _why: string): void {
    if (m.timer) clearTimeout(m.timer);
    this.members.delete(m.id);
    m.awaitingJoin?.(this.joinError(m.id, ERR.UNKNOWN_MEMBER_ID));
    m.awaitingSync?.({ errorCode: ERR.UNKNOWN_MEMBER_ID, assignment: Buffer.alloc(0) });
    if (this.members.size === 0) {
      if (this.rebalanceTimer) clearTimeout(this.rebalanceTimer);
      this.rebalanceTimer = null;
      this.state = "Empty";
      this.leader = "";
      this.protocolName = null;
      this.protocolType = null;
      this.generation++;
      this.onChange(this);
      return;
    }
    if (this.state === "Stable" || this.state === "CompletingRebalance") this.prepareRebalance(false);
    else if (this.state === "PreparingRebalance") this.maybeCompleteJoin();
  }

  private prepareRebalance(newMember: boolean): void {
    const wasEmpty = this.state === "Empty";
    // whoever is waiting for an assignment from the old generation won't get one
    for (const m of this.members.values()) {
      if (m.awaitingSync) {
        m.awaitingSync({ errorCode: ERR.REBALANCE_IN_PROGRESS, assignment: Buffer.alloc(0) });
        m.awaitingSync = null;
      }
    }
    this.state = "PreparingRebalance";
    if (this.rebalanceTimer) clearTimeout(this.rebalanceTimer);
    const timeout = Math.max(...[...this.members.values()].map((m) => m.rebalanceTimeoutMs));
    if (wasEmpty && newMember && this.opts.initialRebalanceDelayMs > 0) {
      // the first consumers of a group usually start together: wait a moment
      // so they land in one generation instead of rebalancing once per member
      this.initialDelayCap = Date.now() + timeout;
      this.extendInitialDelay();
    } else {
      this.initialDelayUntil = 0;
      this.rebalanceTimer = setTimeout(() => this.completeJoin(), timeout);
      this.rebalanceTimer.unref();
    }
  }

  private extendInitialDelay(): void {
    if (this.rebalanceTimer) clearTimeout(this.rebalanceTimer);
    this.initialDelayUntil = Math.min(Date.now() + this.opts.initialRebalanceDelayMs, this.initialDelayCap);
    this.rebalanceTimer = setTimeout(() => {
      this.initialDelayUntil = 0;
      this.completeJoin();
    }, Math.max(0, this.initialDelayUntil - Date.now()));
    this.rebalanceTimer.unref();
  }

  private maybeCompleteJoin(): void {
    if (this.state !== "PreparingRebalance" || this.initialDelayUntil > 0) return;
    for (const m of this.members.values()) if (!m.awaitingJoin) return;
    this.completeJoin();
  }

  private completeJoin(): void {
    if (this.state !== "PreparingRebalance") return;
    if (this.rebalanceTimer) clearTimeout(this.rebalanceTimer);
    this.rebalanceTimer = null;
    // members that didn't rejoin in time are out
    for (const m of [...this.members.values()]) {
      if (!m.awaitingJoin) {
        if (m.timer) clearTimeout(m.timer);
        this.members.delete(m.id);
      }
    }
    this.generation++;
    if (this.members.size === 0) {
      this.state = "Empty";
      this.leader = "";
      this.onChange(this);
      return;
    }
    this.protocolName = this.chooseProtocol();
    if (!this.members.has(this.leader)) this.leader = this.members.keys().next().value!;
    this.state = "CompletingRebalance";
    for (const m of this.members.values()) {
      const resolve = m.awaitingJoin!;
      m.awaitingJoin = null;
      this.touch(m);
      resolve(this.joinResult(m));
    }
    this.onChange(this);
  }

  private joinResult(m: Member): JoinResult {
    const isLeader = m.id === this.leader;
    return {
      errorCode: ERR.NONE,
      generationId: this.generation,
      protocolType: this.protocolType,
      protocolName: this.protocolName,
      leader: this.leader,
      memberId: m.id,
      members: isLeader
        ? [...this.members.values()].map((x) => ({
            memberId: x.id,
            groupInstanceId: x.instanceId,
            metadata: x.protocols.find((p) => p.name === this.protocolName)?.metadata ?? Buffer.alloc(0),
          }))
        : [],
    };
  }

  private joinError(memberId: string, errorCode: number): JoinResult {
    return { errorCode, generationId: -1, protocolType: null, protocolName: null, leader: "", memberId, members: [] };
  }
}

function sameProtocols(a: Protocol[], b: Protocol[]): boolean {
  return a.length === b.length && a.every((p, i) => p.name === b[i].name && p.metadata.equals(b[i].metadata));
}

export class GroupCoordinator {
  readonly groups = new Map<string, Group>();
  constructor(private opts: GroupOptions) {}

  get(id: string, create: boolean): Group | undefined {
    let g = this.groups.get(id);
    if (!g && create) {
      g = new Group(id, this.opts, () => {});
      this.groups.set(id, g);
    }
    return g;
  }

  shutdown(): void {
    for (const g of this.groups.values()) g.shutdown();
  }
}
