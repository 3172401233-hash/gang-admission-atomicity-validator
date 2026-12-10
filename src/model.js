export const DEFAULT_CONFIG = Object.freeze({
  leaderLeaseTtlMs: 1000,
  reservationTtlMs: 1500,
  sweepIntervalMs: 100,
  activationTimeoutMs: 1000,
  recoveryDeadlineMs: 5000,
  queueMaxAgeMs: 6000,
  maxQueueSize: 256,
  maxGangs: 512,
  maxMembersPerGang: 32,
  maxTotalMembers: 4096,
  maxReservations: 8192,
  maxEffects: 8192,
  maxNormalJobs: 2048,
  maxJobRecords: 4096,
  maxAuditEvents: 12000,
  maxStateBytes: 64 * 1024 * 1024,
  baseControlPlaneLatencyMs: 5,
});

export const GangState = Object.freeze({
  QUEUED: "QUEUED",
  RESERVED: "RESERVED",
  ACTIVATING: "ACTIVATING",
  RUNNING: "RUNNING",
  COMPLETING: "COMPLETING",
  COMPLETED: "COMPLETED",
  FAILING: "FAILING",
  FAILED: "FAILED",
});

export const ReservationState = Object.freeze({
  PREPARED: "PREPARED",
  COMMITTED: "COMMITTED",
  ACTIVATING: "ACTIVATING",
  ACTIVE: "ACTIVE",
  RELEASING: "RELEASING",
  RELEASED: "RELEASED",
  COMPLETED: "COMPLETED",
  EXPIRED: "EXPIRED",
  ABORTED: "ABORTED",
});

export class GangAdmissionError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = "GangAdmissionError";
    this.code = code;
    this.details = details;
  }
}

export function admissionError(code, message, details) {
  return new GangAdmissionError(code, message, details);
}
