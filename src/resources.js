import { admissionError } from "./model.js";
import { safeNumber } from "./util.js";

export function createCluster(options = {}) {
  const nodeCount = options.nodeCount ?? 16;
  const gpuPerNode = options.gpuPerNode ?? 8;
  const cpuCoresPerNode = options.cpuCoresPerNode ?? 64;
  const memoryMiBPerNode = options.memoryMiBPerNode ?? 131072;
  const volumesPerNode = options.volumesPerNode ?? 8;
  const volumeCapacityMiB = options.volumeCapacityMiB ?? 102400;

  const nodes = [];
  const volumes = new Map();

  for (let nodeIndex = 0; nodeIndex < nodeCount; nodeIndex += 1) {
    const nodeId = `node-${String(nodeIndex + 1).padStart(2, "0")}`;
    const volumeIds = [];
    for (let volumeIndex = 0; volumeIndex < volumesPerNode; volumeIndex += 1) {
      const volumeId = `vol-${nodeId}-${String(volumeIndex + 1).padStart(2, "0")}`;
      volumeIds.push(volumeId);
      volumes.set(volumeId, {
        id: volumeId,
        nodeId,
        capacityMiB: volumeCapacityMiB,
      });
    }
    nodes.push({
      id: nodeId,
      gpu: gpuPerNode,
      cpuCores: cpuCoresPerNode,
      memoryMiB: memoryMiBPerNode,
      volumeIds,
    });
  }

  return { nodes, volumes };
}

export function normalizeMember(member, index) {
  const explicitVolumes = Array.isArray(member.volumeIds) ? [...member.volumeIds] : [];
  return {
    memberId: member.memberId ?? `member-${index}`,
    cpuCores: safeNumber(member.cpuCores, 0),
    memoryMiB: safeNumber(member.memoryMiB, 0),
    gpu: safeNumber(member.gpu, 0),
    volumeCount: safeNumber(member.volumeCount, explicitVolumes.length),
    volumeIds: explicitVolumes,
    volumeCapacityMiB: safeNumber(member.volumeCapacityMiB, 0),
  };
}

function emptyUsage() {
  return { cpuCores: 0, memoryMiB: 0, gpu: 0 };
}

export class ResourceRegistry {
  constructor(cluster) {
    this.cluster = cluster;
    this.usage = new Map();
    this.volumeOwners = new Map();
    this.holds = new Map();
    this.conflictRejections = 0;
  }

  getUsage(nodeId) {
    let usage = this.usage.get(nodeId);
    if (!usage) {
      usage = emptyUsage();
      this.usage.set(nodeId, usage);
    }
    return usage;
  }

  reservePlan(plan, owner) {
    const nodeById = new Map(this.cluster.nodes.map((node) => [node.id, node]));

    for (const placement of plan) {
      const node = nodeById.get(placement.nodeId);
      if (!node) {
        throw admissionError("unknown_node", `unknown node ${placement.nodeId}`);
      }
      const usage = this.getUsage(node.id);
      const resources = placement.resources;
      if (
        usage.cpuCores + resources.cpuCores > node.cpuCores ||
        usage.memoryMiB + resources.memoryMiB > node.memoryMiB ||
        usage.gpu + resources.gpu > node.gpu
      ) {
        this.conflictRejections += 1;
        throw admissionError("resource_capacity_conflict", `capacity conflict on ${node.id}`, {
          nodeId: node.id,
          usage,
          requested: resources,
        });
      }

      for (const volumeId of placement.volumeIds) {
        const volume = this.cluster.volumes.get(volumeId);
        if (!volume || volume.nodeId !== node.id) {
          throw admissionError("unknown_volume", `volume ${volumeId} is not attached to ${node.id}`);
        }
        if (this.volumeOwners.has(volumeId)) {
          this.conflictRejections += 1;
          throw admissionError("exclusive_volume_conflict", `volume ${volumeId} already has an owner`, {
            volumeId,
            currentOwner: this.volumeOwners.get(volumeId),
          });
        }
      }
    }

    const hold = {
      id: owner.holdId,
      kind: owner.kind ?? "gang",
      ownerId: owner.ownerId,
      fenceToken: owner.fenceToken ?? null,
      createdAt: owner.at ?? 0,
      plan,
    };

    for (const placement of plan) {
      const usage = this.getUsage(placement.nodeId);
      usage.cpuCores += placement.resources.cpuCores;
      usage.memoryMiB += placement.resources.memoryMiB;
      usage.gpu += placement.resources.gpu;
      for (const volumeId of placement.volumeIds) {
        this.volumeOwners.set(volumeId, {
          volumeId,
          holdId: hold.id,
          ownerId: hold.ownerId,
          memberId: placement.memberId,
          fenceToken: hold.fenceToken,
        });
      }
    }

    this.holds.set(hold.id, hold);
    return hold;
  }

  releaseMemberAllocation(holdId, memberId) {
    const hold = this.holds.get(holdId);
    if (!hold) return false;
    const placement = hold.plan.find((item) => item.memberId === memberId);
    if (!placement || placement.released) return false;

    const usage = this.usage.get(placement.nodeId);
    if (usage) {
      usage.cpuCores = Math.max(0, usage.cpuCores - placement.resources.cpuCores);
      usage.memoryMiB = Math.max(0, usage.memoryMiB - placement.resources.memoryMiB);
      usage.gpu = Math.max(0, usage.gpu - placement.resources.gpu);
    }
    for (const volumeId of placement.volumeIds) {
      const owner = this.volumeOwners.get(volumeId);
      if (owner && owner.holdId === holdId && owner.memberId === memberId) {
        this.volumeOwners.delete(volumeId);
      }
    }
    placement.released = true;
    return true;
  }

  releaseHold(holdId) {
    const hold = this.holds.get(holdId);
    if (!hold) return false;
    for (const placement of hold.plan) {
      this.releaseMemberAllocation(holdId, placement.memberId);
    }
    this.holds.delete(holdId);
    return true;
  }

  utilization() {
    let cpuUsed = 0;
    let memoryUsedMiB = 0;
    let gpuUsed = 0;
    for (const node of this.cluster.nodes) {
      const usage = this.usage.get(node.id) ?? emptyUsage();
      cpuUsed += usage.cpuCores;
      memoryUsedMiB += usage.memoryMiB;
      gpuUsed += usage.gpu;
    }
    const cpuCapacity = this.cluster.nodes.reduce((sum, node) => sum + node.cpuCores, 0);
    const memoryCapacity = this.cluster.nodes.reduce((sum, node) => sum + node.memoryMiB, 0);
    const gpuCapacity = this.cluster.nodes.reduce((sum, node) => sum + node.gpu, 0);
    const volumeCapacity = this.cluster.volumes.size;
    const volumeUsed = this.volumeOwners.size;

    const gpu = gpuCapacity > 0 ? gpuUsed / gpuCapacity : 0;
    const memory = memoryCapacity > 0 ? memoryUsedMiB / memoryCapacity : 0;
    const cpu = cpuCapacity > 0 ? cpuUsed / cpuCapacity : 0;
    const volumes = volumeCapacity > 0 ? volumeUsed / volumeCapacity : 0;
    return {
      cpu,
      memory,
      gpu,
      volumes,
      average: (gpu + memory + volumes + cpu) / 4,
      balanced: (gpu + memory + volumes) / 3,
      cpuUsed,
      memoryUsedMiB,
      gpuUsed,
      volumeUsed,
    };
  }

  stateBytes() {
    let bytes = 0;
    for (const usage of this.usage.values()) {
      bytes += 64;
      bytes += String(usage.cpuCores).length * 2;
      bytes += String(usage.memoryMiB).length * 2;
      bytes += String(usage.gpu).length * 2;
    }
    bytes += this.volumeOwners.size * 128;
    bytes += this.holds.size * 256;
    for (const hold of this.holds.values()) {
      bytes += JSON.stringify(hold.plan).length * 2;
    }
    return bytes;
  }
}

export function findPlacement(cluster, registry, rawMembers) {
  const members = rawMembers.map(normalizeMember);
  const plannedUsage = new Map();
  const plannedVolumes = new Set();
  const placements = [];

  for (const member of members) {
    let bestCandidate = null;

    for (const node of cluster.nodes) {
      const current = registry.usage.get(node.id) ?? emptyUsage();
      const planned = plannedUsage.get(node.id) ?? emptyUsage();
      const freeCpu = node.cpuCores - current.cpuCores - planned.cpuCores;
      const freeMemory = node.memoryMiB - current.memoryMiB - planned.memoryMiB;
      const freeGpu = node.gpu - current.gpu - planned.gpu;

      if (
        member.cpuCores > freeCpu ||
        member.memoryMiB > freeMemory ||
        member.gpu > freeGpu
      ) {
        continue;
      }

      let chosenVolumes = [];
      if (member.volumeIds.length > 0) {
        const requested = member.volumeIds;
        const valid = requested.every((volumeId) => {
          const volume = cluster.volumes.get(volumeId);
          return (
            volume &&
            volume.nodeId === node.id &&
            volume.capacityMiB >= member.volumeCapacityMiB &&
            !registry.volumeOwners.has(volumeId) &&
            !plannedVolumes.has(volumeId)
          );
        });
        if (!valid) continue;
        chosenVolumes = [...requested];
      } else if (member.volumeCount > 0) {
        const available = node.volumeIds.filter((volumeId) => {
          const volume = cluster.volumes.get(volumeId);
          return (
            volume.capacityMiB >= member.volumeCapacityMiB &&
            !registry.volumeOwners.has(volumeId) &&
            !plannedVolumes.has(volumeId)
          );
        });
        if (available.length < member.volumeCount) continue;
        chosenVolumes = available.slice(0, member.volumeCount);
      }

      const leftoverGpu = Math.max(0, freeGpu - member.gpu);
      const leftoverMemory = Math.max(0, freeMemory - member.memoryMiB);
      const leftoverCpu = Math.max(0, freeCpu - member.cpuCores);
      const score =
        leftoverGpu * 1000 +
        leftoverMemory / 16384 +
        leftoverCpu * 0.25 +
        node.id.charCodeAt(5) * 0.001;

      const candidate = { node, chosenVolumes, score };
      if (!bestCandidate || candidate.score < bestCandidate.score) {
        bestCandidate = candidate;
      }
    }

    if (!bestCandidate) return null;

    const placement = {
      memberId: member.memberId,
      nodeId: bestCandidate.node.id,
      resources: {
        cpuCores: member.cpuCores,
        memoryMiB: member.memoryMiB,
        gpu: member.gpu,
      },
      volumeIds: bestCandidate.chosenVolumes,
    };
    placements.push(placement);

    const planned = plannedUsage.get(placement.nodeId) ?? emptyUsage();
    planned.cpuCores += placement.resources.cpuCores;
    planned.memoryMiB += placement.resources.memoryMiB;
    planned.gpu += placement.resources.gpu;
    plannedUsage.set(placement.nodeId, planned);
    for (const volumeId of placement.volumeIds) plannedVolumes.add(volumeId);
  }

  return placements;
}
