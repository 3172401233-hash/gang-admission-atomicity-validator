import { admissionError } from "./model.js";
import { mulberry32 } from "./util.js";

export class FaultPlan {
  constructor(options = {}) {
    this.seed = options.seed ?? 1;
    this.rng = mulberry32(this.seed);
    this.startFailureRate = options.startFailureRate ?? 0;
    this.releaseFailureRate = options.releaseFailureRate ?? 0;
    this.forceStartFailures = options.forceStartFailures ?? new Map();
    this.forceReleaseFailures = options.forceReleaseFailures ?? new Map();
    this.keyFilter = options.keyFilter ?? (() => true);
    this.startFaultedKeys = new Set();
    this.releaseFaultedKeys = new Set();
  }

  startFailureForKey(key) {
    if (!this.keyFilter(key)) return null;
    const forcedRemaining = this.forceStartFailures.get(key) ?? 0;
    if (forcedRemaining > 0) {
      this.forceStartFailures.set(key, forcedRemaining - 1);
      return { code: "external_start_unavailable", message: "forced start fault" };
    }
    if (!this.startFaultedKeys.has(key) && this.rng() < this.startFailureRate) {
      this.startFaultedKeys.add(key);
      return { code: "external_start_unavailable", message: "injected start fault" };
    }
    return null;
  }

  releaseFailureForKey(key) {
    if (!this.keyFilter(key)) return null;
    const forcedRemaining = this.forceReleaseFailures.get(key) ?? 0;
    if (forcedRemaining > 0) {
      this.forceReleaseFailures.set(key, forcedRemaining - 1);
      return { code: "external_release_unavailable", message: "forced release fault" };
    }
    if (!this.releaseFaultedKeys.has(key) && this.rng() < this.releaseFailureRate) {
      this.releaseFaultedKeys.add(key);
      return { code: "external_release_unavailable", message: "injected release fault" };
    }
    return null;
  }
}

export class ExternalEffectGateway {
  constructor(options = {}) {
    this.maxEffects = options.maxEffects ?? 8192;
    this.faults = options.faults ?? new FaultPlan();
    this.effects = new Map();
    this.owners = new Map();
    this.duplicateStarts = 0;
    this.duplicateReleases = 0;
  }

  startMember(request) {
    const key = request.idempotencyKey;
    let effect = this.effects.get(key);
    if (!effect && this.effects.size >= this.maxEffects) {
      throw admissionError("effect_limit", "external effect table is full");
    }

    if (effect && effect.status === "succeeded") {
      this.duplicateStarts += 1;
      return { ok: true, duplicate: true, effect };
    }

    if (!effect) {
      effect = {
        idempotencyKey: key,
        gangId: request.gangId,
        memberId: request.memberId,
        resourceKeys: [...(request.resourceKeys ?? [])],
        status: "pending",
        attempts: 0,
        releaseStatus: "not_needed",
        releaseAttempts: 0,
        lastError: null,
      };
      this.effects.set(key, effect);
    }

    effect.attempts += 1;
    const fault = this.faults.startFailureForKey(key);
    if (fault) {
      effect.status = "failed";
      effect.lastError = fault.code;
      return { ok: false, error: fault, effect };
    }

    effect.status = "succeeded";
    effect.lastError = null;
    effect.resourceKeys = [...(request.resourceKeys ?? [])];
    for (const resourceKey of effect.resourceKeys) {
      this.owners.set(resourceKey, {
        resourceKey,
        owner: `${request.gangId}/${request.memberId}`,
        idempotencyKey: key,
        fenceToken: request.fenceToken ?? null,
      });
    }
    return { ok: true, effect, duplicate: false };
  }

  releaseMember(request) {
    const key = request.idempotencyKey;
    const effect = this.effects.get(key);
    if (!effect) {
      return { ok: true, duplicate: true, effect: null };
    }

    if (effect.releaseStatus === "released") {
      this.duplicateReleases += 1;
      return { ok: true, duplicate: true, effect };
    }

    effect.releaseAttempts += 1;
    const fault = this.faults.releaseFailureForKey(key);
    if (fault) {
      effect.releaseStatus = "failed";
      effect.lastError = fault.code;
      return { ok: false, error: fault, effect };
    }

    const resourceKeys = request.resourceKeys ?? effect.resourceKeys;
    for (const resourceKey of resourceKeys) {
      const owner = this.owners.get(resourceKey);
      if (owner && owner.idempotencyKey === key) {
        this.owners.delete(resourceKey);
      }
    }
    effect.releaseStatus = "released";
    effect.lastError = null;
    return { ok: true, effect, duplicate: false };
  }

  residualOwners() {
    return [...this.owners.entries()].map(([resourceKey, owner]) => ({ resourceKey, ...owner }));
  }

  stateBytes() {
    let bytes = this.owners.size * 160;
    for (const effect of this.effects.values()) {
      bytes += 220 + effect.resourceKeys.length * 48;
    }
    return bytes;
  }
}
