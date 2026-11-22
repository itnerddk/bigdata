import pytest

from f1pit import strategy

BASE = {
    "laps_remaining": 30, "compound": "MEDIUM", "stint_laps": 12, "two_compounds": False,
    "degradation_s_per_lap": None, "pit_loss_s": 22.0, "safety_car": False, "vsc": False,
    "rainfall": False, "pitting": False,
}
LENGTHS = {"SOFT": 14, "MEDIUM": 18, "HARD": 25}


def recommend(probability=0.05, rate=0.04, **changes):
    return strategy.recommend({**BASE, **changes}, probability, rate, 0.28, LENGTHS)


def test_window_matches_the_formula():
    # sqrt(2 * 22 / 0.11) = 20 laps
    assert strategy.laps_to_window(0.11, 22, 5, 50, False) == 15
    assert strategy.laps_to_window(0.11, 22, 25, 50, False) == 0


def test_no_window_without_degradation_unless_a_stop_is_mandatory():
    assert strategy.laps_to_window(0.0, 22, 10, 30, False) is None
    assert strategy.laps_to_window(0.0, 22, 10, 30, True) == 10


@pytest.mark.parametrize("changes,action", [
    ({}, "STAY_OUT"),
    ({"probability": 0.5}, "WINDOW_OPEN"),
    ({"probability": 0.5, "stint_laps": 40}, "BOX_NOW"),
    ({"safety_car": True, "pit_loss_s": 12.0}, "BOX_NOW"),
    ({"safety_car": True, "two_compounds": True, "rate": 0.0}, "STAY_OUT"),
    ({"safety_car": True, "stint_laps": 2, "probability": 0.5}, "WINDOW_OPEN"),
    ({"rainfall": True}, "WINDOW_OPEN"),
    ({"pitting": True, "probability": 0.9}, "STAY_OUT"),
    ({"laps_remaining": 1, "probability": 0.9}, "STAY_OUT"),
])
def test_actions(changes, action):
    result = recommend(**changes)
    assert result[0] == action and result[4]


def test_next_compound():
    assert strategy.next_compound("HARD", 12, False, False, LENGTHS) == "SOFT"
    assert strategy.next_compound("HARD", 40, True, False, LENGTHS) == "MEDIUM"
    assert strategy.next_compound("SOFT", 40, False, True, LENGTHS) == "INTERMEDIATE"
