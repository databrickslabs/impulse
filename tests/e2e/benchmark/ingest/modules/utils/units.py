"""Units of the channel mapping: unit families and the unit each source unit converts to."""

import math

# Multiplier to the family's base unit, by family (`group_id`) and unit.
UNIT_FAMILIES = {
    "power": {"W": 1.0, "kW": 1e3},
    "energy": {"J": 1.0, "kWh": 3.6e6},
    "torque": {"Nm": 1.0, "kNm": 1e3},
    "force": {"N": 1.0, "kN": 1e3},
    "length": {"m": 1.0, "km": 1e3},
    "angle": {"rad": 1.0, "deg": math.pi / 180},
    "velocity": {"m/s": 1.0, "km/h": 1 / 3.6},
    "angular_velocity": {"rad/s": 1.0, "rpm": 2 * math.pi / 60},
    "acceleration": {"m/s^2": 1.0, "g": 9.80665},
    "angular_acceleration": {"rad/s^2": 1.0, "deg/s^2": math.pi / 180},
    "time": {"s": 1.0, "min": 60.0},
    "pressure": {"Pa": 1.0, "kPa": 1e3},
    "voltage": {"V": 1.0, "kV": 1e3},
    "current": {"A": 1.0, "mA": 1e-3},
}

# The target unit of each source unit. Signals of other units (unitless, `degC`, whose offset a
# factor can't express) keep their values.
TARGET_UNITS = {
    "W": "kW",
    "J": "kWh",
    "kWh": "J",
    "Nm": "kNm",
    "N": "kN",
    "m": "km",
    "rad": "deg",
    "deg": "rad",
    "m/s": "km/h",
    "rad/s": "rpm",
    "m/s^2": "g",
    "rad/s^2": "deg/s^2",
    "s": "min",
    "Pa": "kPa",
    "V": "kV",
    "A": "mA",
}
