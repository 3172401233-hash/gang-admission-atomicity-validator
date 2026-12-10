import { GangState, ReservationState } from "./model.js";

export function checkInvariants(authority, options = {}) {
  const violations = [];
  const add = (code, message, details = {}) => violations.push({ code, message, details });
  const config = authority.config;
  const registry = authority.registry;
  const gateway = authority.gateway;

  for (const node of authority.cluster.nodes) {
    const usage = registry.usage.get(node.id);
    if (!usage) continue;
    if (usage.cpuCores > node.cpuCores + 1e-9) {
      add("cpu_overcommit", `node ${node.id} CPU overcommitted`, { usage, capacity: node.cpuCores });
    }
    if (usage.memoryMiB > node.memoryMiB + 1e-9) {
      add("memory_overcommit", `node ${node.id} memory overcommitted`, {
        usage,
        capacity: node.memoryMiB,
      });
    }
    if (usage.gpu > node.gpu + 1e-9) {
      add("gpu_overcommit", `node ${node.id} GPU overcommitted`, { usage, capacity: node.gpu });
    }
  }

  const scannedVolumeOwners = new Map();
  for (const hold of registry.holds.values()) {
    for (const placement of hold.plan) {
      for (const volumeId of placement.volumeIds) {
        const ownerKey = `${hold.id}:${placement.memberId}`;
        const previous = scannedVolumeOwners.get(volumeId);
        if (previous && previous.ownerKey !== ownerKey && !placement.released) {
          add("exclusive_volume_double_owner", `volume ${volumeId} has two live hold owners`, {
            volumeId,
            previous,
            current: { ownerKey, holdId: hold.id, memberId: placement.memberId },
          });
        }
        scannedVolumeOwners.set(volumeId, { ownerKey, holdId: hold.id, memberId: placement.memberId });
      }
    }
  }

  for (const [volumeId, owner] of registry.volumeOwners) {
    const volume = authority.cluster.volumes.get(volumeId);
    if (!volume) add("unknown_volume_owner", `owner references unknown volume ${volumeId}`);
    if (!registry.holds.has(owner.holdId)) {
      add("volume_owner_without_hold", `volume ${volumeId} owner ${owner.holdId} has no hold`);
    }
  }

  if (authority.gangs.size > config.maxGangs) {
    add("gang_count_limit", `gang count ${authority.gangs.size} exceeds ${config.maxGangs}`);
  }
  if (authority.reservations.size > config.maxReservations) {
    add("reservation_count_limit", `reservation count exceeds ${config.maxReservations}`);
  }
  if (authority.effects.size > config.maxEffects) {
    add("effect_count_limit", `effect count exceeds ${config.maxEffects}`);
  }

  let queuedCount = 0;
  let totalMembers = 0;
  for (const gang of authority.gangs.values()) {
    totalMembers += gang.members.length;
    if (gang.state === GangState.QUEUED) queuedCount += 1;

    if (gang.members.length > config.maxMembersPerGang) {
      add("gang_member_limit", `gang ${gang.jobId} has ${gang.members.length} members`);
    }

    const reservation = gang.reservationId ? authority.reservations.get(gang.reservationId) : null;
    const effects = gang.members.map((member) =>
      authority.effects.get(`effect:${gang.jobId}:${member.memberId}`),
    ).filter(Boolean);

    if (gang.state === GangState.FAILED) {
      const started = effects.filter((effect) => effect.status === "STARTED");
      if (started.length > 0) {
        add("failed_gang_has_started_effect", `failed gang ${gang.jobId} still has started effects`, {
          jobId: gang.jobId,
          effects: started.map((effect) => effect.id),
        });
      }
      if (reservation && ![ReservationState.RELEASED, ReservationState.EXPIRED, ReservationState.ABORTED]) {
        add("failed_gang_reservation_live", `failed gang ${gang.jobId} reservation is ${reservation.state}`);
      }
      if (registry.holds.has(gang.reservationId)) {
        add("failed_gang_hold_leak", `failed gang ${gang.jobId} still has resource hold`);
      }
    }

    if (gang.state === GangState.RUNNING) {
      const notStarted = effects.filter((effect) => effect.status !== "STARTED");
      if (notStarted.length > 0) {
        add("running_gang_missing_members", `running gang ${gang.jobId} has non-started effects`, {
          jobId: gang.jobId,
          states: notStarted.map((effect) => effect.status),
        });
      }
      if (!reservation || reservation.state !== ReservationState.ACTIVE) {
        add("running_gang_reservation_not_active", `running gang ${gang.jobId} reservation state invalid`);
      }
    }

    if (options.expectDrained && ![GangState.COMPLETED, GangState.FAILED].includes(gang.state)) {
      add("gang_not_terminal_after_drain", `gang ${gang.jobId} remains ${gang.state}`, {
        jobId: gang.jobId,
        state: gang.state,
      });
    }
  }

  if (queuedCount > config.maxQueueSize) add("queue_limit", `queue size ${queuedCount} exceeds cap`);
  if (totalMembers > config.maxTotalMembers) add("total_member_limit", `total members ${totalMembers} exceeds cap`);

  if (options.expectDrained) {
    for (const job of authority.normalJobs.values()) {
      if (job.state !== GangState.COMPLETED) {
        add("normal_job_not_terminal", `normal job ${job.jobId} remains ${job.state}`);
      }
    }
    const residual = gateway.residualOwners();
    if (residual.length > 0) {
      add("external_side_effect_residual", "external gateway still owns resources after drain", {
        owners: residual.slice(0, 20),
        count: residual.length,
      });
    }
  }

  const stateBytes = authority.stateBytes();
  if (stateBytes > config.maxStateBytes) {
    add("state_byte_limit", `estimated state ${stateBytes} exceeds ${config.maxStateBytes}`);
  }

  return {
    ok: violations.length === 0,
    violations,
    stats: {
      gangs: authority.gangs.size,
      queuedGangs: queuedCount,
      totalMembers,
      reservations: authority.reservations.size,
      effects: authority.effects.size,
      normalJobs: authority.normalJobs.size,
      volumeOwners: registry.volumeOwners.size,
      externalOwners: gateway.owners.size,
      stateBytes,
      utilization: registry.utilization(),
    },
  };
}

export class NaiveNegativeControl {
  constructor(cluster) {
    this.cluster = cluster;
    this.resourceLeases = new Map();
    this.externalOwners = new Map();
    this.violations = [];
    this.events = [];
    this.preemptionLoops = 0;
  }

  record(code, message, details = {}) {
    this.violations.push({ code, message, details });
    this.events.push({ at: details.at ?? 0, code, ...details });
  }

  reserveMember({ gangId, memberId, nodeId, resources, volumeId, at, ttlMs }) {
    const resourceKey = `resource:${nodeId}:${volumeId ?? resources.gpu ?? memberId}`;
    const existing = this.resourceLeases.get(resourceKey);
    if (existing && existing.expiresAt > at) {
      this.record("naive_capacity_conflict", "member reservation collided with live lease", {
        resourceKey,
        at,
        gangId,
      });
      return null;
    }
    const lease = {
      resourceKey,
      gangId,
      memberId,
      nodeId,
      volumeId,
      epoch: (existing?.epoch ?? 0) + 1,
      createdAt: at,
      expiresAt: at + ttlMs,
      active: false,
    };
    this.resourceLeases.set(resourceKey, lease);
    return lease;
  }

  startMember(lease, at) {
    lease.active = true;
    const owners = this.externalOwners.get(lease.resourceKey) ?? [];
    owners.push({ gangId: lease.gangId, memberId: lease.memberId, epoch: lease.epoch, at });
    this.externalOwners.set(lease.resourceKey, owners);
    if (owners.length > 1) {
      this.record("double_external_ownership", "same external resource has multiple valid owners", {
        resourceKey: lease.resourceKey,
        at,
        owners: owners.map((owner) => `${owner.gangId}/${owner.memberId}@${owner.epoch}`),
      });
    }
  }

  reactivateExpired(lease, at) {
    if (lease.expiresAt <= at) {
      this.record("expired_lease_reactivated", "old scheduler reactivated an expired lease without fencing", {
        resourceKey: lease.resourceKey,
        at,
        expiresAt: lease.expiresAt,
        gangId: lease.gangId,
      });
    }
    lease.expiresAt = at + 1000;
    lease.active = true;
    this.startMember(lease, at);
  }

  waitForever(gangId, memberIds, at) {
    for (const memberId of memberIds) {
      this.record("permanent_member_wait", "gang member remained pending after failure window", {
        gangId,
        memberId,
        at,
      });
    }
  }

  preemptLoop(at) {
    this.preemptionLoops += 1;
    this.record("preemption_loop", "naive scheduler alternated preemption and reallocation", {
      at,
      iteration: this.preemptionLoops,
    });
  }
}

export function runNaiveNegativeControl() {
  const cluster = {
    nodes: [{ id: "node-1", gpu: 4, cpuCores: 32, memoryMiB: 65536, volumeIds: ["vol-node-1-01", "vol-node-1-02", "vol-node-1-03", "vol-node-1-04"] }],
    volumes: new Map(
      ["vol-node-1-01", "vol-node-1-02", "vol-node-1-03", "vol-node-1-04"].map((id) => [
        id,
        { id, nodeId: "node-1", capacityMiB: 102400 },
      ]),
    ),
  };
  const naive = new NaiveNegativeControl(cluster);
  const memberCount = 4;
  const ttlMs = 500;
  const leasesA = [];

  for (let index = 0; index < memberCount; index += 1) {
    const volumeId = cluster.nodes[0].volumeIds[index];
    const lease = naive.reserveMember({
      gangId: "gang-A",
      memberId: `a-m${index}`,
      nodeId: "node-1",
      resources: { gpu: 1, memoryMiB: 16384 },
      volumeId,
      at: 0,
      ttlMs,
    });
    leasesA.push(lease);
  }

  naive.startMember(leasesA[0], 0);
  naive.record("partial_side_effect_leak", "gang-A started first member but remaining members failed", {
    at: 600,
    gangId: "gang-A",
    leakedMember: "a-m0",
  });

  const leasesB = [];
  for (let index = 0; index < memberCount; index += 1) {
    const volumeId = cluster.nodes[0].volumeIds[index];
    const lease = naive.reserveMember({
      gangId: "gang-B",
      memberId: `b-m${index}`,
      nodeId: "node-1",
      resources: { gpu: 1, memoryMiB: 16384 },
      volumeId,
      at: 700,
      ttlMs: 800,
    });
    leasesB.push(lease);
    naive.startMember(lease, 700);
  }

  naive.reactivateExpired(leasesA[0], 1000);
  for (let iteration = 0; iteration < 3; iteration += 1) {
    naive.preemptLoop(1200 + iteration * 100);
  }
  naive.waitForever("gang-A", ["a-m1", "a-m2", "a-m3"], 3000);

  const codes = [...new Set(naive.violations.map((violation) => violation.code))];
  return {
    ok: naive.violations.length === 0,
    detected: codes.length > 0,
    violationCount: naive.violations.length,
    codes,
    violations: naive.violations,
    externalOwnerCount: naive.externalOwners.size,
  };
}
