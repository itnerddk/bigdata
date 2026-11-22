"""Model outputs + race state -> the recommendation a strategist sees. Plain functions."""
import math

from f1pit import config

MIN_LAPS_FOR_STOP = 3  # too close to the finish for a stop to pay off
CHEAP_STOP_WINDOW = 8  # under SC/VSC a window this close is worth taking now
MIN_STINT_LAPS = 5  # don't pit again straight after a stop, however cheap

OUTPUT_SCHEMA = (
    "action string, laps_to_window int, rate_used double, suggested_compound string, reason string"
)


def blended_rate(model_rate, live_rate, stint_laps):
    """Trust the live rate more as the stint gives it more laps to go on."""
    model_rate = max(0.0, model_rate or 0.0)
    if live_rate is None:
        return model_rate
    live_rate = min(0.5, max(0.0, live_rate))
    weight = min(0.5, stint_laps / 30)
    return weight * live_rate + (1 - weight) * model_rate


def laps_to_window(rate, pit_loss, age, remaining, must_stop):
    """Laps until a stop pays off, or None if it won't before the finish.

    With linear degradation d, a stint of L laps loses d*L^2/2. Spreading the pit loss P over
    the stint, the cost per lap P/L + d*L/2 is lowest at L = sqrt(2P/d). If the race ends
    before that, the one remaining stop is best when it splits the remaining distance evenly.
    """
    if remaining < MIN_LAPS_FOR_STOP:
        return None
    even_split = (age + remaining) / 2
    stop_pays = rate > 0 and rate * even_split ** 2 >= pit_loss
    if not (stop_pays or must_stop):
        return None
    best_age = min(math.sqrt(2 * pit_loss / rate), even_split) if stop_pays else even_split
    window = max(0, math.ceil(best_age - age))
    if must_stop:
        window = min(window, remaining - 1)
    return window


def next_compound(compound, remaining, must_stop, rainfall, stint_lengths):
    if rainfall:
        return "WET" if compound == "WET" else "INTERMEDIATE"
    options = [c for c in config.DRY_COMPOUNDS if not (must_stop and c == compound)]
    for option in options:  # softest first
        if stint_lengths.get(option, 0) >= remaining:
            return option
    return options[-1]


def recommend(row, probability, model_rate, threshold, stint_lengths):
    remaining = row["laps_remaining"]
    compound = row["compound"]
    age = row["stint_laps"]
    on_slicks = compound in config.DRY_COMPOUNDS
    must_stop = on_slicks and not row["two_compounds"]

    rate = blended_rate(model_rate, row["degradation_s_per_lap"], age)
    window = laps_to_window(rate, row["pit_loss_s"], age, remaining, must_stop)
    likely = probability >= threshold
    is_open = window == 0
    cheap = row["safety_car"] or row["vsc"]
    rain_on_slicks = bool(row["rainfall"]) and on_slicks

    reasons = []
    if cheap:
        name = "SC" if row["safety_car"] else "VSC"
        reasons.append(f"{name}: stop costs {row['pit_loss_s']:.0f} s")
    if rain_on_slicks:
        reasons.append("rain on slick tyres")
    if is_open:
        reasons.append(f"tyres {age} laps old, losing {rate:.2f} s/lap: stop pays off")
    if likely:
        reasons.append(f"teams pit here {probability:.0%} of the time")

    if row["pitting"]:
        action, reasons = "STAY_OUT", ["already in the pit lane"]
    elif remaining < MIN_LAPS_FOR_STOP and not rain_on_slicks:
        action, reasons = "STAY_OUT", ["too few laps left to stop"]
    elif (
        cheap
        and age >= MIN_STINT_LAPS
        and (must_stop or likely or (window is not None and window <= CHEAP_STOP_WINDOW))
    ):
        action = "BOX_NOW"
    elif likely and (is_open or rain_on_slicks):
        action = "BOX_NOW"
    elif likely or is_open or rain_on_slicks:
        action = "WINDOW_OPEN"
    else:
        action = "STAY_OUT"
        reasons.append("no stop needed" if window is None else f"window opens in {window} laps")

    suggested = next_compound(compound, remaining, must_stop, row["rainfall"], stint_lengths)
    return action, window, rate, suggested, "; ".join(reasons)
