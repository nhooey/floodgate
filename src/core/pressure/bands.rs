use crate::core::types::{
    DecompressBands, PressureState, SwapHeadroomBands, SwapinBands, SwapoutBands,
};

pub(super) fn eval_upper_three_band(
    prev: PressureState,
    value: f64,
    bands: &SwapinBands,
) -> PressureState {
    let entered = if value >= bands.critical.enter {
        PressureState::Critical
    } else if value >= bands.pressured.enter {
        PressureState::Pressured
    } else if value >= bands.elevated.enter {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical => {
            if value >= bands.critical.exit {
                PressureState::Critical
            } else if value >= bands.pressured.exit {
                PressureState::Pressured
            } else if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Pressured => {
            if value >= bands.pressured.exit {
                PressureState::Pressured
            } else if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated => {
            if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

pub(super) fn eval_upper_two_band(
    prev: PressureState,
    value: f64,
    bands: &SwapoutBands,
) -> PressureState {
    let entered = if value >= bands.pressured.enter {
        PressureState::Pressured
    } else if value >= bands.elevated.enter {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical | PressureState::Pressured => {
            if value >= bands.pressured.exit {
                PressureState::Pressured
            } else if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated => {
            if value >= bands.elevated.exit {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

pub(super) fn eval_headroom_band(
    prev: PressureState,
    headroom_gib: Option<f64>,
    bands: &SwapHeadroomBands,
) -> PressureState {
    let Some(h) = headroom_gib else {
        return PressureState::Normal;
    };

    let entered = if h < bands.critical.enter {
        PressureState::Critical
    } else if h < bands.pressured.enter {
        PressureState::Pressured
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical => {
            if h < bands.critical.exit {
                PressureState::Critical
            } else if h < bands.pressured.exit {
                PressureState::Pressured
            } else {
                PressureState::Normal
            }
        }
        PressureState::Pressured => {
            if h < bands.pressured.exit {
                PressureState::Pressured
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated | PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}

pub(super) fn eval_decompress_band(
    prev: PressureState,
    value: f64,
    bands: Option<&DecompressBands>,
) -> PressureState {
    let Some(b) = bands else {
        return PressureState::Normal;
    };
    let entered = if b.critical.is_some_and(|c| value >= c.enter) {
        PressureState::Critical
    } else if b.pressured.is_some_and(|p| value >= p.enter) {
        PressureState::Pressured
    } else if b.elevated.is_some_and(|e| value >= e.enter) {
        PressureState::Elevated
    } else {
        PressureState::Normal
    };

    let retained = match prev {
        PressureState::Critical => {
            if b.critical.is_some_and(|c| value >= c.exit) {
                PressureState::Critical
            } else if b.pressured.is_some_and(|p| value >= p.exit) {
                PressureState::Pressured
            } else if b.elevated.is_some_and(|e| value >= e.exit) {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Pressured => {
            if b.pressured.is_some_and(|p| value >= p.exit) {
                PressureState::Pressured
            } else if b.elevated.is_some_and(|e| value >= e.exit) {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Elevated => {
            if b.elevated.is_some_and(|e| value >= e.exit) {
                PressureState::Elevated
            } else {
                PressureState::Normal
            }
        }
        PressureState::Normal => PressureState::Normal,
    };

    entered.max(retained)
}
