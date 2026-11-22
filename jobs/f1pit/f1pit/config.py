"""Constants that batch and stream code must agree on."""

PIT_HORIZON_LAPS = 3  # the k in "pits within k laps"

TRAIN_YEARS = (2018, 2019, 2020, 2021, 2022, 2023)
VALIDATION_YEARS = (2024,)  # picks the decision threshold
TEST_YEARS = (2025,)  # only ever used for reporting

MIN_RACE_LAP_ROWS = 100  # fewer is not a race (Spa 2021 has 60)

# Assumption, we have no fuel data: a car gets this much faster per lap as fuel burns off.
FUEL_S_PER_LAP = 0.055

# Assumption: a stop costs this share of the green-flag pit loss while the field is slowed down.
SC_PIT_LOSS_FACTOR = 0.55
VSC_PIT_LOSS_FACTOR = 0.65

DRY_COMPOUNDS = ("SOFT", "MEDIUM", "HARD")
WET_COMPOUNDS = ("INTERMEDIATE", "WET")

TRACK_CLEAR = "1"
SAFETY_CAR = "4"
RED_FLAG = "5"
VSC = "6"
VSC_ENDING = "7"
