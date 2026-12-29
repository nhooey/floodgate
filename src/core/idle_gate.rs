use super::budget::AdmissionBlockReason;
use super::scheduler::Holder;
use super::types::PressureState;
use crate::idle::{HumanIdleReading, IdleTelemetrySnapshot, PowerSource};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Admission class for `floodgate run`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionClass {
    #[default]
    Heavy,
    Idle,
}

impl fmt::Display for AdmissionClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Heavy => write!(f, "heavy"),
            Self::Idle => write!(f, "idle"),
        }
    }
}

/// Criteria for evaluating an `--class idle` admission request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdleAdmissionRequest {
    pub min_human_idle_ms: u64,
    pub require_ac: bool,
    pub headless_is_idle: bool,
}

/// Structured denial reason for an idle-class admission request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IdleDenialReason {
    PressureNotNormal {
        state: PressureState,
    },
    AdmissionHeld {
        reason: String,
    },
    HeavySlotsActive {
        active_heavy_slots: usize,
    },
    IdleLeaseActive {
        holder_pid: u32,
        holder_command: String,
    },
    HumanNotIdle {
        observed_ms: u64,
        required_ms: u64,
    },
    NoInteractiveSession,
    IdleTelemetryUnavailable,
    NotOnAcPower {
        power_source: PowerSource,
    },
}

impl fmt::Display for IdleDenialReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PressureNotNormal { state } => {
                write!(f, "pressure state is {state} (requires normal)")
            }
            Self::AdmissionHeld { reason } => write!(f, "admission held: {reason}"),
            Self::HeavySlotsActive { active_heavy_slots } => {
                write!(f, "{active_heavy_slots} heavy slot(s) active")
            }
            Self::IdleLeaseActive {
                holder_pid,
                holder_command,
            } => write!(
                f,
                "idle lease already held by pid {holder_pid} ({holder_command})"
            ),
            Self::HumanNotIdle {
                observed_ms,
                required_ms,
            } => write!(
                f,
                "human idle {}s < required {}s",
                observed_ms / 1000,
                required_ms / 1000
            ),
            Self::NoInteractiveSession => {
                write!(f, "no interactive session (--headless-is-idle=false)")
            }
            Self::IdleTelemetryUnavailable => write!(f, "human-idle telemetry unavailable"),
            Self::NotOnAcPower { power_source } => {
                write!(f, "power source is {power_source} (requires ac)")
            }
        }
    }
}

/// Pure admission predicate for `--class idle --try`.
/// Admits only when pressure is `Normal`, no admission hold is active,
/// `active_heavy_slots == 0`, no other idle lease is active, human idle meets
/// `min_human_idle_ms` (or headless fallback applies), and AC power holds if required.
pub fn evaluate_idle_admission(
    pressure_state: PressureState,
    admission_block_reason: Option<&AdmissionBlockReason>,
    active_heavy_slots: usize,
    active_idle_holder: Option<&Holder>,
    idle_telemetry: &IdleTelemetrySnapshot,
    req: &IdleAdmissionRequest,
) -> Result<(), IdleDenialReason> {
    if pressure_state != PressureState::Normal {
        return Err(IdleDenialReason::PressureNotNormal {
            state: pressure_state,
        });
    }
    if let Some(reason) = admission_block_reason {
        return Err(IdleDenialReason::AdmissionHeld {
            reason: reason.to_string(),
        });
    }
    if active_heavy_slots > 0 {
        return Err(IdleDenialReason::HeavySlotsActive { active_heavy_slots });
    }
    if let Some(holder) = active_idle_holder {
        return Err(IdleDenialReason::IdleLeaseActive {
            holder_pid: holder.pid,
            holder_command: holder.command.clone(),
        });
    }
    match idle_telemetry.human_idle {
        HumanIdleReading::Idle { duration_ms } => {
            if duration_ms < req.min_human_idle_ms {
                return Err(IdleDenialReason::HumanNotIdle {
                    observed_ms: duration_ms,
                    required_ms: req.min_human_idle_ms,
                });
            }
        }
        HumanIdleReading::NoSession => {
            if !req.headless_is_idle {
                return Err(IdleDenialReason::NoInteractiveSession);
            }
        }
        HumanIdleReading::Unavailable => {
            if req.min_human_idle_ms > 0 {
                return Err(IdleDenialReason::IdleTelemetryUnavailable);
            }
        }
    }
    if req.require_ac && idle_telemetry.power_source != PowerSource::Ac {
        return Err(IdleDenialReason::NotOnAcPower {
            power_source: idle_telemetry.power_source,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::types::{PriorityClass, QosTier, SlotRole};
    use super::*;

    #[test]
    fn idle_admission_predicate_gates_pressure_heavy_idle_ac_and_headless() {
        let idle_snap = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Idle {
                duration_ms: 600_000,
            },
            power_source: PowerSource::Ac,
        };
        let req = IdleAdmissionRequest {
            min_human_idle_ms: 600_000,
            require_ac: true,
            headless_is_idle: true,
        };

        // All gates pass.
        assert_eq!(
            evaluate_idle_admission(PressureState::Normal, None, 0, None, &idle_snap, &req),
            Ok(())
        );

        // Non-Normal pressure denies.
        assert_eq!(
            evaluate_idle_admission(PressureState::Elevated, None, 0, None, &idle_snap, &req),
            Err(IdleDenialReason::PressureNotNormal {
                state: PressureState::Elevated
            })
        );
        assert_eq!(
            evaluate_idle_admission(PressureState::Pressured, None, 0, None, &idle_snap, &req),
            Err(IdleDenialReason::PressureNotNormal {
                state: PressureState::Pressured
            })
        );

        // Admission block reason (e.g. warmup or supervisor hold) denies.
        let hold = AdmissionBlockReason::Warmup { remaining_ms: 2000 };
        assert!(matches!(
            evaluate_idle_admission(
                PressureState::Normal,
                Some(&hold),
                0,
                None,
                &idle_snap,
                &req
            ),
            Err(IdleDenialReason::AdmissionHeld { .. })
        ));

        // Active heavy slot denies.
        assert_eq!(
            evaluate_idle_admission(PressureState::Normal, None, 1, None, &idle_snap, &req),
            Err(IdleDenialReason::HeavySlotsActive {
                active_heavy_slots: 1
            })
        );

        // Existing idle lease denies.
        let holder = Holder {
            id: 99,
            pid: 4242,
            command: "bg-task".to_string(),
            acquired_at_ms: 1000,
            qos: QosTier::Background,
            role: SlotRole::Idle,
            priority_class: PriorityClass::Idle,
            task_epoch_ms: 1000,
            child_pid: None,
            fifo_path: None,
            ..Holder::default()
        };
        assert_eq!(
            evaluate_idle_admission(
                PressureState::Normal,
                None,
                0,
                Some(&holder),
                &idle_snap,
                &req
            ),
            Err(IdleDenialReason::IdleLeaseActive {
                holder_pid: 4242,
                holder_command: "bg-task".to_string(),
            })
        );

        // Human idle below threshold denies.
        let active_human = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Idle {
                duration_ms: 599_999,
            },
            power_source: PowerSource::Ac,
        };
        assert_eq!(
            evaluate_idle_admission(PressureState::Normal, None, 0, None, &active_human, &req),
            Err(IdleDenialReason::HumanNotIdle {
                observed_ms: 599_999,
                required_ms: 600_000,
            })
        );

        // Headless (NoSession) respects headless_is_idle flag.
        let headless = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::NoSession,
            power_source: PowerSource::Ac,
        };
        assert_eq!(
            evaluate_idle_admission(PressureState::Normal, None, 0, None, &headless, &req),
            Ok(())
        );
        let strict_session_req = IdleAdmissionRequest {
            headless_is_idle: false,
            ..req
        };
        assert_eq!(
            evaluate_idle_admission(
                PressureState::Normal,
                None,
                0,
                None,
                &headless,
                &strict_session_req
            ),
            Err(IdleDenialReason::NoInteractiveSession)
        );

        // Unavailable telemetry denies when min_human_idle_ms > 0.
        let unavailable = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Unavailable,
            power_source: PowerSource::Ac,
        };
        assert_eq!(
            evaluate_idle_admission(PressureState::Normal, None, 0, None, &unavailable, &req),
            Err(IdleDenialReason::IdleTelemetryUnavailable)
        );

        // Battery or unknown power denies when require_ac is true, passes when false.
        let on_battery = IdleTelemetrySnapshot {
            human_idle: HumanIdleReading::Idle {
                duration_ms: 600_000,
            },
            power_source: PowerSource::Battery,
        };
        assert_eq!(
            evaluate_idle_admission(PressureState::Normal, None, 0, None, &on_battery, &req),
            Err(IdleDenialReason::NotOnAcPower {
                power_source: PowerSource::Battery
            })
        );
        let no_ac_req = IdleAdmissionRequest {
            require_ac: false,
            ..req
        };
        assert_eq!(
            evaluate_idle_admission(
                PressureState::Normal,
                None,
                0,
                None,
                &on_battery,
                &no_ac_req
            ),
            Ok(())
        );
    }
}
