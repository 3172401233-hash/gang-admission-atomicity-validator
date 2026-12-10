import { EventRing, MinHeap } from "./bounded.js";
import { ExternalEffectGateway } from "./gateway.js";
import { Journal } from "./ledger.js";
import {
  DEFAULT_CONFIG,
  GangState,
  ReservationState,
  admissionError,
} from "./model.js";
import { ResourceRegistry, findPlacement, normalizeMember } from "./resources.js";
import { uid } from "./util.js";

export class GangAdmissionAuthority {
  constructor(options = {}) {
    if (!options.clock) throw new Error("GangAdmissionAuthority requires a clock");
    if (!options.cluster) throw new Error("GangAdmissionAuthority requires a cluster");

    this.clock = options.clock;
    this.cluster = options.cluster;
    this.config = { ...DEFAULT_CONFIG, ...(options.config ?? {}) };
    this.registry = new ResourceRegistry(this.cluster);
    this.gateway = options.gateway ?? new ExternalEffectGateway({
      maxEffects: this.config.maxEffects,
      faults: options.faults,
    });
    this.journal = options.journal ?? new Journal();
    this.audit = new EventRing(this.config.maxAuditEvents);
    this.listeners = new Set();

    this.gangs = new Map();
    this.reservations = new Map();
    this.effects = new Map();
    this.normalJobs = new Map();
    this.requestKeys = new Map();

    this.leader = {
      term: 1,
      instanceId: "bootstrap-scheduler",
      claimedAt: this.clock.nowMs(),
      expiresAt: this.clock.nowMs() + this.config.leaderLeaseTtlMs,
    };

    this.expiryHeap = new MinHeap((left, right) => left.at - right.at || left.id - right.id);
    this.queueSequence = 0;
    this.running = false;
    this.tickTimerId = null;
    this.tickErrors = 0;

    this.counters = {
      gangsSubmitted: 0,
      gangsPrepared: 0,
      gangsRunning: 0,
      gangsCompleted: 0,
      gangsFailed: 0,
      gangsRequeued: 0,
      reservationsPrepared: 0,
      reservationsExpired: 0,
      staleEpochRejected: 0,
      expiredCommitRejected: 0,
      duplicateCommits: 0,
      membersStarted: 0,
      memberStartFailures: 0,
      compensationsStarted: 0,
      membersCompensated: 0,
      compensationRetries: 0,
      compensationDeadlineExceeded: 0,
      queueFullRejections: 0,
      capacityRejections: 0,
      normalSubmitted: 0,
      normalCompleted: 0,
      normalFailed: 0,
      leadershipClaims: 0,
      tickCount: 0,
    };
    this.cleanupLatencyMs = [];

    this.replayJournal();
  }

  on(type, handler) {
    const listener = { type, handler };
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  emit(type, payload = {}) {
    const event = { at: this.clock.nowMs(), type, ...payload };
    this.audit.push(event);
    for (const listener of this.listeners) {
      if (listener.type === type || listener.type === "*") listener.handler(event);
    }
    return event;
  }

  start() {
    if (this.running) return;
    this.running = true;
    this.#scheduleTick(this.config.sweepIntervalMs);
  }

  stop() {
    this.running = false;
    if (this.tickTimerId !== null) {
      this.clock.cancel(this.tickTimerId);
      this.tickTimerId = null;
    }
  }

  claimLeadership(input) {
    const now = this.clock.nowMs();
    const term = Number(input.term);
    if (!Number.isInteger(term) || term < 1) {
      throw admissionError("invalid_epoch", "scheduler term must be a positive integer");
    }
    if (term < this.leader.term) {
      this.counters.staleEpochRejected += 1;
      this.emit("stale_epoch_rejected", {
        attemptedTerm: term,
        currentTerm: this.leader.term,
        instanceId: input.instanceId,
      });
      throw admissionError("stale_scheduler_epoch", `term ${term} is older than ${this.leader.term}`);
    }
    if (term === this.leader.term && input.instanceId !== this.leader.instanceId) {
      throw admissionError("leader_conflict", `term ${term} is owned by ${this.leader.instanceId}`);
    }

    this.leader = {
      term,
      instanceId: input.instanceId ?? `scheduler-${term}`,
      claimedAt: now,
      expiresAt: now + this.config.leaderLeaseTtlMs,
    };
    this.#saveLeader();
    this.counters.leadershipClaims += 1;
    this.emit("leadership_claimed", { ...this.leader });
    return this.getLeader();
  }

  renewLeadership(input) {
    if (Number(input.term) !== this.leader.term || input.instanceId !== this.leader.instanceId) {
      this.counters.staleEpochRejected += 1;
      throw admissionError("stale_scheduler_epoch", "leadership renewal was fenced");
    }
    this.leader.expiresAt = this.clock.nowMs() + this.config.leaderLeaseTtlMs;
    this.#saveLeader();
    return this.getLeader();
  }

  getLeader() {
    return { ...this.leader };
  }

  submitGang(input, caller = this.#systemCaller()) {
    this.#assertCaller(caller);
    const request = this.#normalizeGangRequest(input);
    const existingKey = this.requestKeys.get(request.idempotencyKey);
    if (existingKey) return this.getGang(existingKey);

    if (this.gangs.size >= this.config.maxGangs) {
      this.counters.queueFullRejections += 1;
      throw admissionError("gang_limit", `max active/recorded gangs is ${this.config.maxGangs}`);
    }

    const queuedCount = [...this.gangs.values()].filter((gang) => gang.state === GangState.QUEUED).length;
    if (queuedCount >= this.config.maxQueueSize) {
      this.counters.queueFullRejections += 1;
      this.emit("queue_full", { queueSize: queuedCount, maxQueueSize: this.config.maxQueueSize });
      throw admissionError("queue_full", `wait queue is full at ${this.config.maxQueueSize}`);
    }

    const now = this.clock.nowMs();
    const gang = {
      ...request,
      state: GangState.QUEUED,
      enqueuedAt: now,
      updatedAt: now,
      sequence: (this.queueSequence += 1),
      attempt: 0,
      reservationId: null,
      placement: null,
      startedMemberIds: [],
      failedMemberId: null,
      failureReason: null,
      failureStartedAt: null,
      compensationDeadlineAt: null,
      completionTimerId: null,
      completesAt: null,
      cleanupLatencyMs: null,
    };

    this.gangs.set(gang.jobId, gang);
    this.requestKeys.set(gang.idempotencyKey, gang.jobId);
    this.#saveGang(gang);
    this.counters.gangsSubmitted += 1;
    this.emit("gang_submitted", { jobId: gang.jobId, idempotencyKey: gang.idempotencyKey });
    return this.getGang(gang.jobId);
  }

  prepareGang(input, caller = this.#systemCaller()) {
    this.#assertCaller(caller);
    const request = this.#normalizeGangRequest(input);
    const existingKey = this.requestKeys.get(request.idempotencyKey);
    if (existingKey) {
      const existing = this.gangs.get(existingKey);
      const reservation = existing?.reservationId ? this.reservations.get(existing.reservationId) : null;
      return {
        gang: this.getGang(existing.jobId),
        reservation: reservation ? this.getReservation(reservation.id) : null,
      };
    }

    if (this.gangs.size >= this.config.maxGangs) {
      throw admissionError("gang_limit", `max gangs is ${this.config.maxGangs}`);
    }
    if (this.reservations.size >= this.config.maxReservations) {
      throw admissionError("reservation_limit", `max reservations is ${this.config.maxReservations}`);
    }

    const placement = findPlacement(this.cluster, this.registry, request.members);
    if (!placement) {
      this.counters.capacityRejections += 1;
      throw admissionError("insufficient_capacity", "no atomic placement satisfies all gang members");
    }

    const now = this.clock.nowMs();
    const gang = {
      ...request,
      state: GangState.RESERVED,
      enqueuedAt: now,
      updatedAt: now,
      sequence: (this.queueSequence += 1),
      attempt: 1,
      reservationId: null,
      placement,
      startedMemberIds: [],
      failedMemberId: null,
      failureReason: null,
      failureStartedAt: null,
      compensationDeadlineAt: null,
      completionTimerId: null,
      completesAt: request.durationMs ? now + request.durationMs : null,
      cleanupLatencyMs: null,
    };

    const reservation = this.#createReservation(gang, placement, caller);
    this.gangs.set(gang.jobId, gang);
    this.requestKeys.set(gang.idempotencyKey, gang.jobId);
    this.#saveGang(gang);
    this.counters.gangsPrepared += 1;
    this.emit("gang_prepared", {
      jobId: gang.jobId,
      reservationId: reservation.id,
      expiresAt: reservation.expiresAt,
      schedulerTerm: reservation.schedulerTerm,
    });
    return { gang: this.getGang(gang.jobId), reservation: this.getReservation(reservation.id) };
  }

  commitGang(ticket, caller = this.#systemCaller()) {
    const reservationId = ticket?.reservationId ?? ticket?.id;
    const fenceToken = ticket?.fenceToken ?? ticket?.token;
    const reservation = this.reservations.get(reservationId);
    if (!reservation) throw admissionError("reservation_not_found", `unknown reservation ${reservationId}`);
    if (reservation.fenceToken !== fenceToken) {
      throw admissionError("fence_mismatch", "reservation fence token does not match");
    }

    const now = this.clock.nowMs();
    if (reservation.state === ReservationState.PREPARED) {
      if (reservation.expiresAt <= now) {
        this.#expireReservation(reservation, "commit_after_expiry");
        this.counters.expiredCommitRejected += 1;
        this.emit("expired_commit_rejected", { reservationId, jobId: reservation.gangId });
        throw admissionError("reservation_expired", `reservation ${reservationId} expired`);
      }
      this.#assertCaller(caller);

      reservation.state = ReservationState.COMMITTED;
      reservation.committedAt = now;
      reservation.activationDeadlineAt = now + this.config.activationTimeoutMs;
      const gang = this.gangs.get(reservation.gangId);
      gang.state = GangState.ACTIVATING;
      gang.updatedAt = now;
      this.#saveReservation(reservation);
      this.#saveGang(gang);
      this.emit("gang_committed", { jobId: gang.jobId, reservationId });
      this.#activateReservation(reservation, gang);
      return { gang: this.getGang(gang.jobId), reservation: this.getReservation(reservation.id) };
    }

    if ([
      ReservationState.COMMITTED,
      ReservationState.ACTIVATING,
      ReservationState.ACTIVE,
    ].includes(reservation.state)) {
      this.counters.duplicateCommits += 1;
      return {
        gang: this.getGang(reservation.gangId),
        reservation: this.getReservation(reservation.id),
        duplicate: true,
      };
    }

    if (reservation.state === ReservationState.EXPIRED) {
      this.counters.expiredCommitRejected += 1;
      this.emit("expired_commit_rejected", { reservationId, jobId: reservation.gangId });
      throw admissionError("reservation_expired", `reservation ${reservationId} is expired`);
    }

    this.counters.expiredCommitRejected += 1;
    this.emit("closed_commit_rejected", {
      reservationId,
      state: reservation.state,
      callerTerm: caller?.term,
      currentTerm: this.leader.term,
    });
    throw admissionError("reservation_closed", `reservation ${reservationId} is ${reservation.state}`);
  }

  abortReservation(ticket, reason = "aborted_by_scheduler") {
    const reservationId = ticket?.reservationId ?? ticket?.id;
    const fenceToken = ticket?.fenceToken ?? ticket?.token;
    const reservation = this.reservations.get(reservationId);
    if (!reservation) throw admissionError("reservation_not_found", `unknown reservation ${reservationId}`);
    if (reservation.fenceToken !== fenceToken) throw admissionError("fence_mismatch", "fence token mismatch");
    if (reservation.state !== ReservationState.PREPARED) return this.getReservation(reservationId);

    const now = this.clock.nowMs();
    reservation.state = ReservationState.ABORTED;
    reservation.closedAt = now;
    this.registry.releaseHold(reservation.id);
    const gang = this.gangs.get(reservation.gangId);
    if (gang && gang.state === GangState.RESERVED) {
      gang.state = GangState.FAILED;
      gang.failureReason = reason;
      gang.completedAt = now;
      gang.cleanupLatencyMs = 0;
      this.#saveGang(gang);
    }
    this.#saveReservation(reservation);
    this.emit("reservation_aborted", { reservationId, reason });
    return this.getReservation(reservationId);
  }

  submitNormalJob(input) {
    const request = {
      jobId: input.jobId ?? uid("normal"),
      cpuCores: Number(input.cpuCores ?? 1),
      memoryMiB: Number(input.memoryMiB ?? 2048),
      gpu: Number(input.gpu ?? 0),
      volumeCount: Number(input.volumeCount ?? 0),
      durationMs: Number(input.durationMs ?? 1000),
    };
    if (this.normalJobs.size >= this.config.maxNormalJobs) {
      throw admissionError("normal_limit", `max normal jobs is ${this.config.maxNormalJobs}`);
    }
    const placement = findPlacement(this.cluster, this.registry, [request]);
    if (!placement) {
      this.counters.normalFailed += 1;
      throw admissionError("insufficient_capacity", "normal job cannot be placed");
    }

    const now = this.clock.nowMs();
    const job = {
      ...request,
      state: "STARTING",
      createdAt: now,
      updatedAt: now,
      placement: placement[0],
      holdId: `normal-${request.jobId}`,
      completesAt: now + request.durationMs,
      timerId: null,
      releaseAttempts: 0,
    };

    this.registry.reservePlan(placement, {
      holdId: job.holdId,
      kind: "normal",
      ownerId: job.jobId,
      fenceToken: uid("fence"),
      at: now,
    });

    const resourceKeys = [`member:normal:${job.jobId}`, ...placement[0].volumeIds.map((id) => `volume:${id}`)];
    const outcome = this.gateway.startMember({
      idempotencyKey: `start:normal:${job.jobId}`,
      gangId: `normal:${job.jobId}`,
      memberId: job.jobId,
      resourceKeys,
      fenceToken: job.holdId,
    });
    if (!outcome.ok) {
      this.registry.releaseHold(job.holdId);
      this.counters.normalFailed += 1;
      throw admissionError("external_start_failed", outcome.error?.message ?? "normal start failed");
    }

    job.state = GangState.RUNNING;
    job.timerId = this.clock.schedule(request.durationMs, () => this.completeNormalJob(job.jobId));
    this.normalJobs.set(job.jobId, job);
    this.#saveNormalJob(job);
    this.counters.normalSubmitted += 1;
    this.emit("normal_started", { jobId: job.jobId });
    return this.getNormalJob(job.jobId);
  }

  completeNormalJob(jobId) {
    const job = this.normalJobs.get(jobId);
    if (!job || job.state === GangState.COMPLETED) return this.getNormalJob(jobId);
    if (job.state === GangState.RUNNING) job.state = "CLEANUP_PENDING";
    job.updatedAt = this.clock.nowMs();
    this.#reconcileNormalJob(job);
    return this.getNormalJob(jobId);
  }

  completeGang(jobId) {
    const gang = this.gangs.get(jobId);
    if (!gang) throw admissionError("gang_not_found", `unknown gang ${jobId}`);
    if (gang.state === GangState.COMPLETED || gang.state === GangState.FAILED) {
      return this.getGang(jobId);
    }
    if (gang.state === GangState.RUNNING) {
      gang.state = GangState.COMPLETING;
      gang.updatedAt = this.clock.nowMs();
      const reservation = this.reservations.get(gang.reservationId);
      if (reservation) {
        reservation.state = ReservationState.RELEASING;
        this.#saveReservation(reservation);
      }
      this.#saveGang(gang);
      this.emit("gang_completion_started", { jobId });
    }
    this.#reconcileCleanup(gang, GangState.COMPLETED);
    return this.getGang(jobId);
  }

  tick() {
    this.counters.tickCount += 1;
    try {
      this.sweepExpired();
      this.reconcile();
      this.processQueue();
      this.reconcile();
    } catch (error) {
      this.tickErrors += 1;
      this.emit("tick_error", { message: error.message, code: error.code });
      throw error;
    } finally {
      if (this.running) this.#scheduleTick(this.config.sweepIntervalMs);
    }
  }

  sweepExpired() {
    const now = this.clock.nowMs();
    while (this.expiryHeap.size > 0) {
      const entry = this.expiryHeap.peek();
      if (entry.at > now) break;
      this.expiryHeap.pop();
      const reservation = this.reservations.get(entry.id);
      if (
        reservation &&
        reservation.state === ReservationState.PREPARED &&
        reservation.expiresAt <= now
      ) {
        this.#expireReservation(reservation, "reservation_lease_expired");
      }
    }
  }

  processQueue() {
    const queued = [...this.gangs.values()]
      .filter((gang) => gang.state === GangState.QUEUED)
      .sort((left, right) => left.enqueuedAt - right.enqueuedAt || left.sequence - right.sequence);

    const now = this.clock.nowMs();
    for (const gang of queued) {
      if (gang.state !== GangState.QUEUED) continue;
      if (now - gang.enqueuedAt > gang.queueDeadlineMs) {
        gang.state = GangState.FAILED;
        gang.failureReason = "queue_deadline_exceeded";
        gang.completedAt = now;
        gang.cleanupLatencyMs = 0;
        this.#saveGang(gang);
        this.counters.gangsFailed += 1;
        this.emit("gang_failed", { jobId: gang.jobId, reason: gang.failureReason });
        continue;
      }

      try {
        const placement = findPlacement(this.cluster, this.registry, gang.members);
        if (!placement) {
          this.counters.capacityRejections += 1;
          continue;
        }
        const reservation = this.#createReservation(gang, placement, this.#systemCaller());
        this.commitGang(
          { reservationId: reservation.id, fenceToken: reservation.fenceToken },
          this.#systemCaller(),
        );
      } catch (error) {
        if (error.code === "insufficient_capacity" || error.code === "resource_capacity_conflict") {
          this.counters.capacityRejections += 1;
          continue;
        }
        throw error;
      }
    }
  }

  reconcile() {
    for (const gang of this.gangs.values()) {
      if (gang.state === GangState.FAILING || gang.state === GangState.COMPLETING) {
        this.#reconcileCleanup(gang, gang.state === GangState.FAILING ? GangState.FAILED : GangState.COMPLETED);
      }
    }
    for (const job of this.normalJobs.values()) {
      if (job.state === "CLEANUP_PENDING") this.#reconcileNormalJob(job);
    }
  }

  recoverPending() {
    this.sweepExpired();
    const summary = { committed: 0, requeued: 0, reconciled: 0, rescheduled: 0 };

    for (const gang of this.gangs.values()) {
      if (gang.state === GangState.RESERVED && gang.reservationId) {
        const reservation = this.reservations.get(gang.reservationId);
        if (reservation?.state === ReservationState.PREPARED) {
          if (reservation.expiresAt <= this.clock.nowMs()) {
            this.#expireReservation(reservation, "recovery_expiry");
            summary.requeued += 1;
          } else {
            this.commitGang(
              { reservationId: reservation.id, fenceToken: reservation.fenceToken },
              this.#systemCaller(),
            );
            summary.committed += 1;
          }
        }
      } else if (gang.state === GangState.FAILING || gang.state === GangState.COMPLETING) {
        this.#reconcileCleanup(
          gang,
          gang.state === GangState.FAILING ? GangState.FAILED : GangState.COMPLETED,
        );
        summary.reconciled += 1;
      } else if (gang.state === GangState.RUNNING && gang.completesAt !== null) {
        gang.completionTimerId = this.clock.schedule(
          Math.max(0, gang.completesAt - this.clock.nowMs()),
          () => this.completeGang(gang.jobId),
        );
        summary.rescheduled += 1;
      }
    }

    for (const job of this.normalJobs.values()) {
      if (job.state === GangState.RUNNING && job.completesAt !== null) {
        job.timerId = this.clock.schedule(
          Math.max(0, job.completesAt - this.clock.nowMs()),
          () => this.completeNormalJob(job.jobId),
        );
        summary.rescheduled += 1;
      } else if (job.state === "CLEANUP_PENDING") {
        this.#reconcileNormalJob(job);
      }
    }

    this.processQueue();
    return summary;
  }

  getGang(jobId) {
    const gang = this.gangs.get(jobId);
    return gang ? structuredClone(gang) : null;
  }

  getReservation(reservationId) {
    const reservation = this.reservations.get(reservationId);
    return reservation ? structuredClone(reservation) : null;
  }

  getNormalJob(jobId) {
    const job = this.normalJobs.get(jobId);
    return job ? structuredClone(job) : null;
  }

  snapshot() {
    return {
      at: this.clock.nowMs(),
      leader: this.getLeader(),
      counts: {
        gangs: this.gangs.size,
        queuedGangs: [...this.gangs.values()].filter((gang) => gang.state === GangState.QUEUED).length,
        reservations: this.reservations.size,
        effects: this.effects.size,
        normalJobs: this.normalJobs.size,
        volumeOwners: this.registry.volumeOwners.size,
        holds: this.registry.holds.size,
        auditEvents: this.audit.size,
      },
      utilization: this.registry.utilization(),
      counters: { ...this.counters },
      stateBytes: this.stateBytes(),
    };
  }

  stateBytes() {
    let bytes = this.registry.stateBytes() + this.gateway.stateBytes() + this.audit.size * 220;
    for (const gang of this.gangs.values()) bytes += JSON.stringify(gang).length * 2;
    for (const reservation of this.reservations.values()) bytes += JSON.stringify(reservation).length * 2;
    for (const effect of this.effects.values()) bytes += JSON.stringify(effect).length * 2;
    for (const job of this.normalJobs.values()) bytes += JSON.stringify(job).length * 2;
    return bytes;
  }

  replayJournal() {
    for (const event of this.journal.events) {
      if (event.type === "leader_upsert") this.leader = { ...event.record };
      if (event.type === "request_key_upsert") this.requestKeys.set(event.record.key, event.record.jobId);
      if (event.type === "gang_upsert") this.gangs.set(event.record.jobId, event.record);
      if (event.type === "reservation_upsert") this.reservations.set(event.record.id, event.record);
      if (event.type === "effect_upsert") this.effects.set(event.record.id, event.record);
      if (event.type === "normal_job_upsert") this.normalJobs.set(event.record.jobId, event.record);
    }
    this.#rebuildRegistryFromRecords();
    for (const reservation of this.reservations.values()) {
      if (reservation.state === ReservationState.PREPARED) {
        this.expiryHeap.push({ at: reservation.expiresAt, id: reservation.id });
      }
    }
  }

  #normalizeGangRequest(input) {
    if (!input || !Array.isArray(input.members) || input.members.length === 0) {
      throw admissionError("invalid_gang", "gang requires at least one member");
    }
    if (input.members.length > this.config.maxMembersPerGang) {
      throw admissionError("member_limit", `gang exceeds max ${this.config.maxMembersPerGang} members`);
    }
    const memberIds = new Set();
    const members = input.members.map((member, index) => {
      const normalized = normalizeMember(member, index);
      if (memberIds.has(normalized.memberId)) {
        throw admissionError("duplicate_member", `duplicate member ${normalized.memberId}`);
      }
      memberIds.add(normalized.memberId);
      return normalized;
    });
    const totalMembers = [...this.gangs.values()].reduce(
      (sum, gang) => sum + gang.members.length,
      0,
    );
    if (totalMembers + members.length > this.config.maxTotalMembers) {
      throw admissionError("total_member_limit", `total members exceed ${this.config.maxTotalMembers}`);
    }

    const jobId = input.jobId ?? uid("gang");
    return {
      jobId,
      idempotencyKey: input.idempotencyKey ?? `gang-key:${jobId}`,
      tenant: input.tenant ?? "default",
      priority: Number(input.priority ?? 0),
      durationMs: input.durationMs === undefined ? null : Math.max(0, Number(input.durationMs)),
      queueDeadlineMs: Math.min(
        this.config.queueMaxAgeMs,
        Math.max(100, Number(input.queueDeadlineMs ?? this.config.queueMaxAgeMs)),
      ),
      members,
    };
  }

  #systemCaller() {
    return { instanceId: this.leader.instanceId, term: this.leader.term };
  }

  #assertCaller(caller) {
    const term = Number(caller?.term ?? this.leader.term);
    const instanceId = caller?.instanceId ?? this.leader.instanceId;
    if (!Number.isInteger(term) || term < 1) {
      throw admissionError("invalid_epoch", "caller term is invalid");
    }
    if (term < this.leader.term) {
      this.counters.staleEpochRejected += 1;
      this.emit("stale_epoch_rejected", {
        attemptedTerm: term,
        currentTerm: this.leader.term,
        instanceId,
      });
      throw admissionError("stale_scheduler_epoch", `caller term ${term} is fenced by ${this.leader.term}`);
    }
    if (term > this.leader.term) {
      throw admissionError("leader_not_claimed", `caller term ${term} has not acquired leadership`);
    }
    return { term, instanceId };
  }

  #createReservation(gang, placement, caller) {
    const now = this.clock.nowMs();
    const id = uid("res");
    const fenceToken = uid("fence");
    const reservation = {
      id,
      gangId: gang.jobId,
      attempt: gang.attempt,
      state: ReservationState.PREPARED,
      createdAt: now,
      expiresAt: now + this.config.reservationTtlMs,
      committedAt: null,
      activationDeadlineAt: null,
      closedAt: null,
      schedulerTerm: caller?.term ?? this.leader.term,
      fenceToken,
      plan: placement,
      holdId: id,
    };

    this.registry.reservePlan(placement, {
      holdId: id,
      kind: "gang",
      ownerId: gang.jobId,
      fenceToken,
      at: now,
    });

    this.reservations.set(id, reservation);
    this.expiryHeap.push({ at: reservation.expiresAt, id });
    gang.reservationId = id;
    gang.placement = placement;
    gang.state = GangState.RESERVED;
    gang.updatedAt = now;
    this.#saveReservation(reservation);
    return reservation;
  }

  #activateReservation(reservation, gang) {
    const now = this.clock.nowMs();
    reservation.state = ReservationState.ACTIVATING;

    for (const placement of reservation.plan) {
      const effectId = `effect:${gang.jobId}:${placement.memberId}`;
      const resourceKeys = [
        `member:${gang.jobId}:${placement.memberId}`,
        ...placement.volumeIds.map((volumeId) => `volume:${volumeId}`),
      ];
      const effect = {
        id: effectId,
        gangId: gang.jobId,
        memberId: placement.memberId,
        reservationId: reservation.id,
        idempotencyKey: `start:${gang.jobId}:${placement.memberId}`,
        resourceKeys,
        status: "PENDING",
        attempts: 0,
        createdAt: now,
        updatedAt: now,
        startedAt: null,
        releasedAt: null,
        lastError: null,
      };
      this.effects.set(effectId, effect);
      this.#saveEffect(effect);

      const outcome = this.gateway.startMember({
        idempotencyKey: effect.idempotencyKey,
        gangId: gang.jobId,
        memberId: placement.memberId,
        resourceKeys,
        fenceToken: reservation.fenceToken,
      });
      effect.attempts = outcome.effect?.attempts ?? effect.attempts;
      effect.updatedAt = this.clock.nowMs();

      if (outcome.ok) {
        effect.status = "STARTED";
        effect.startedAt = this.clock.nowMs();
        gang.startedMemberIds.push(placement.memberId);
        this.counters.membersStarted += 1;
        this.#saveEffect(effect);
        this.emit("member_started", {
          jobId: gang.jobId,
          memberId: placement.memberId,
          resourceKeys,
        });
      } else {
        effect.status = "FAILED";
        effect.lastError = outcome.error?.code ?? "external_start_failed";
        gang.failedMemberId = placement.memberId;
        gang.failureReason = effect.lastError;
        this.counters.memberStartFailures += 1;
        this.#saveEffect(effect);
        this.#saveGang(gang);
        this.emit("member_start_failed", {
          jobId: gang.jobId,
          memberId: placement.memberId,
          reason: effect.lastError,
        });
        break;
      }
    }

    this.#saveReservation(reservation);
    if (gang.failedMemberId) {
      this.#beginCompensation(gang, `member_start_failed:${gang.failureReason}`);
      return;
    }

    reservation.state = ReservationState.ACTIVE;
    gang.state = GangState.RUNNING;
    gang.runningAt = this.clock.nowMs();
    gang.completesAt = gang.durationMs === null ? null : this.clock.nowMs() + gang.durationMs;
    if (gang.durationMs !== null) {
      gang.completionTimerId = this.clock.schedule(gang.durationMs, () => this.completeGang(gang.jobId));
    }
    this.#saveReservation(reservation);
    this.#saveGang(gang);
    this.counters.gangsRunning += 1;
    this.emit("gang_running", { jobId: gang.jobId, members: gang.members.length });
  }

  #beginCompensation(gang, reason) {
    if (gang.state === GangState.FAILING || gang.state === GangState.FAILED) return;
    const now = this.clock.nowMs();
    gang.state = GangState.FAILING;
    gang.failureReason = reason;
    gang.failureStartedAt = now;
    gang.compensationDeadlineAt = now + this.config.recoveryDeadlineMs;
    if (gang.completionTimerId !== null) {
      this.clock.cancel(gang.completionTimerId);
      gang.completionTimerId = null;
    }
    const reservation = this.reservations.get(gang.reservationId);
    if (reservation) {
      reservation.state = ReservationState.RELEASING;
      reservation.releaseStartedAt = now;
      this.#saveReservation(reservation);
    }
    this.counters.compensationsStarted += 1;
    this.#saveGang(gang);
    this.emit("gang_failing", { jobId: gang.jobId, reason });
    this.#reconcileCleanup(gang, GangState.FAILED);
  }

  #reconcileCleanup(gang, finalState) {
    const reservation = this.reservations.get(gang.reservationId);
    if (!reservation) {
      gang.state = finalState;
      gang.completedAt = this.clock.nowMs();
      this.#saveGang(gang);
      return;
    }

    const now = this.clock.nowMs();
    let allReleased = true;

    for (const placement of reservation.plan) {
      const effectId = `effect:${gang.jobId}:${placement.memberId}`;
      const effect = this.effects.get(effectId);

      if (!effect) {
        this.registry.releaseMemberAllocation(reservation.id, placement.memberId);
        continue;
      }
      if (effect.status === "RELEASED") continue;

      if (effect.status === "STARTED" || effect.status === "RELEASE_FAILED") {
        const outcome = this.gateway.releaseMember({
          idempotencyKey: effect.idempotencyKey,
          resourceKeys: effect.resourceKeys,
          gangId: gang.jobId,
          memberId: placement.memberId,
        });
        effect.attempts += 1;
        effect.updatedAt = now;
        if (outcome.ok) {
          effect.status = "RELEASED";
          effect.releasedAt = now;
          effect.lastError = null;
          this.registry.releaseMemberAllocation(reservation.id, placement.memberId);
          this.counters.membersCompensated += 1;
          this.#saveEffect(effect);
          this.emit("member_released", { jobId: gang.jobId, memberId: placement.memberId });
        } else {
          effect.status = "RELEASE_FAILED";
          effect.lastError = outcome.error?.code ?? "release_failed";
          this.counters.compensationRetries += 1;
          allReleased = false;
          this.#saveEffect(effect);
        }
      } else if (effect.status === "FAILED") {
        this.registry.releaseMemberAllocation(reservation.id, placement.memberId);
        effect.status = "RELEASED";
        effect.releasedAt = now;
        this.#saveEffect(effect);
      } else {
        allReleased = false;
      }
    }

    if (!allReleased) {
      if (gang.compensationDeadlineAt && now > gang.compensationDeadlineAt) {
        this.counters.compensationDeadlineExceeded += 1;
        this.emit("compensation_deadline_exceeded", {
          jobId: gang.jobId,
          deadlineAt: gang.compensationDeadlineAt,
          at: now,
        });
      }
      return;
    }

    this.registry.releaseHold(reservation.id);
    reservation.state = finalState === GangState.COMPLETED
      ? ReservationState.COMPLETED
      : ReservationState.RELEASED;
    reservation.closedAt = now;
    gang.state = finalState;
    gang.completedAt = now;
    if (gang.failureStartedAt !== null) {
      gang.cleanupLatencyMs = now - gang.failureStartedAt;
      this.cleanupLatencyMs.push(gang.cleanupLatencyMs);
    } else {
      gang.cleanupLatencyMs = 0;
    }
    gang.completionTimerId = null;
    this.#saveReservation(reservation);
    this.#saveGang(gang);
    if (finalState === GangState.FAILED) this.counters.gangsFailed += 1;
    if (finalState === GangState.COMPLETED) this.counters.gangsCompleted += 1;
    this.emit(finalState === GangState.FAILED ? "gang_failed" : "gang_completed", {
      jobId: gang.jobId,
      cleanupLatencyMs: gang.cleanupLatencyMs,
    });
  }

  #expireReservation(reservation, reason) {
    if (reservation.state !== ReservationState.PREPARED) return false;
    const now = this.clock.nowMs();
    reservation.state = ReservationState.EXPIRED;
    reservation.closedAt = now;
    this.registry.releaseHold(reservation.id);
    this.counters.reservationsExpired += 1;

    const gang = this.gangs.get(reservation.gangId);
    if (gang) {
      gang.updatedAt = now;
      gang.reservationId = null;
      gang.placement = null;
      if (now - gang.enqueuedAt > gang.queueDeadlineMs) {
        gang.state = GangState.FAILED;
        gang.failureReason = "admission_deadline_exceeded";
        gang.completedAt = now;
        gang.cleanupLatencyMs = now - reservation.expiresAt;
        this.cleanupLatencyMs.push(gang.cleanupLatencyMs);
        this.counters.gangsFailed += 1;
        this.emit("gang_failed", { jobId: gang.jobId, reason: gang.failureReason });
      } else {
        gang.state = GangState.QUEUED;
        this.counters.gangsRequeued += 1;
        this.emit("gang_requeued_after_expiry", { jobId: gang.jobId, reason });
      }
      this.#saveGang(gang);
    }

    this.#saveReservation(reservation);
    this.emit("reservation_expired", { reservationId: reservation.id, jobId: reservation.gangId, reason });
    return true;
  }

  #reconcileNormalJob(job) {
    const now = this.clock.nowMs();
    const resourceKeys = [
      `member:normal:${job.jobId}`,
      ...job.placement.volumeIds.map((volumeId) => `volume:${volumeId}`),
    ];
    const outcome = this.gateway.releaseMember({
      idempotencyKey: `start:normal:${job.jobId}`,
      resourceKeys,
      gangId: `normal:${job.jobId}`,
      memberId: job.jobId,
    });
    job.releaseAttempts += 1;
    job.updatedAt = now;
    if (outcome.ok) {
      this.registry.releaseHold(job.holdId);
      job.state = GangState.COMPLETED;
      this.counters.normalCompleted += 1;
      this.#saveNormalJob(job);
      this.emit("normal_completed", { jobId: job.jobId });
    } else {
      job.state = "CLEANUP_PENDING";
      this.#saveNormalJob(job);
    }
  }

  #rebuildRegistryFromRecords() {
    for (const reservation of this.reservations.values()) {
      if ([
        ReservationState.PREPARED,
        ReservationState.COMMITTED,
        ReservationState.ACTIVATING,
        ReservationState.ACTIVE,
        ReservationState.RELEASING,
      ].includes(reservation.state)) {
        this.registry.reservePlan(reservation.plan, {
          holdId: reservation.id,
          kind: "gang",
          ownerId: reservation.gangId,
          fenceToken: reservation.fenceToken,
          at: reservation.createdAt,
        });
        for (const placement of reservation.plan) {
          const effect = this.effects.get(`effect:${reservation.gangId}:${placement.memberId}`);
          if (!effect || effect.status === "FAILED" || effect.status === "RELEASED") {
            this.registry.releaseMemberAllocation(reservation.id, placement.memberId);
          }
        }
      }
    }
    for (const job of this.normalJobs.values()) {
      if (job.state === GangState.RUNNING || job.state === "STARTING" || job.state === "CLEANUP_PENDING") {
        this.registry.reservePlan([job.placement], {
          holdId: job.holdId,
          kind: "normal",
          ownerId: job.jobId,
          fenceToken: job.holdId,
          at: job.createdAt,
        });
        if (job.state === GangState.COMPLETED) this.registry.releaseHold(job.holdId);
      }
    }
  }

  #scheduleTick(delay) {
    this.tickTimerId = this.clock.schedule(delay, () => this.tick());
  }

  #saveLeader() {
    this.journal.append({ at: this.clock.nowMs(), type: "leader_upsert", record: { ...this.leader } });
  }

  #saveGang(gang) {
    this.gangs.set(gang.jobId, gang);
    this.requestKeys.set(gang.idempotencyKey, gang.jobId);
    this.journal.append({ at: this.clock.nowMs(), type: "gang_upsert", record: gang });
    this.journal.append({
      at: this.clock.nowMs(),
      type: "request_key_upsert",
      record: { key: gang.idempotencyKey, jobId: gang.jobId },
    });
  }

  #saveReservation(reservation) {
    this.reservations.set(reservation.id, reservation);
    this.journal.append({ at: this.clock.nowMs(), type: "reservation_upsert", record: reservation });
  }

  #saveEffect(effect) {
    this.effects.set(effect.id, effect);
    this.journal.append({ at: this.clock.nowMs(), type: "effect_upsert", record: effect });
  }

  #saveNormalJob(job) {
    this.normalJobs.set(job.jobId, job);
    this.journal.append({ at: this.clock.nowMs(), type: "normal_job_upsert", record: job });
  }
}
