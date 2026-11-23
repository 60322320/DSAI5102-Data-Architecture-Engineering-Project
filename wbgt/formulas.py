"""WBGT and wet-bulb formulas, in two forms: plain Python (for unit tests and documentation)
and Spark column expressions (used in the pipeline). Both implement the same equations.

- Wet bulb Tw: Stull (2011), from air temperature T (deg C) and relative humidity RH (%).
- WBGT shade (PRIMARY): psychrometric approximation WBGT ~= 0.7 Tw + 0.3 T.
  Physically bounded (never above air temperature). Used as the main WBGT for every hour.
  It ignores solar load, so for sun-exposed outdoor work it is a CONSERVATIVE LOWER BOUND:
  real outdoor WBGT is at least this high.
- WBGT daytime (COMPARISON ONLY): Australian Bureau of Meteorology simplified approximation,
      WBGT = 0.567 T + 0.393 e + 3.94,  e = RH/100 * 6.105 * exp(17.27 T / (237.7 + T))  [hPa]
  It assumes moderately high sun and light wind. In Gulf heat and humidity it extrapolates to
  physically implausible values (up to 44.8 C in this dataset, versus ~35-36 C observed
  extremes), so it is kept only as a column for comparison, not used for decisions.
Design decision recorded after the pipeline's own range check flagged the issue (Nov 2026).
"""
import math

LEGAL_STOP_WORK_C = 32.1   # Ministerial Decision No. 17 of 2021


def wet_bulb_stull(t: float, rh: float) -> float:
    """Stull (2011). Its fit error (~0.3 C) can put Tw slightly above T near saturation,
    which is physically impossible, so the result is capped at the air temperature."""
    tw = (t * math.atan(0.151977 * math.sqrt(rh + 8.313659)) + math.atan(t + rh)
          - math.atan(rh - 1.676331) + 0.00391838 * rh ** 1.5 * math.atan(0.023101 * rh) - 4.686035)
    return min(tw, t)


def vapour_pressure_hpa(t: float, rh: float) -> float:
    return rh / 100 * 6.105 * math.exp(17.27 * t / (237.7 + t))


def wbgt_daytime(t: float, rh: float) -> float:
    return 0.567 * t + 0.393 * vapour_pressure_hpa(t, rh) + 3.94


def wbgt_shade(t: float, rh: float) -> float:
    return 0.7 * wet_bulb_stull(t, rh) + 0.3 * t


def wbgt(t: float, rh: float, shortwave_wm2: float = 0.0) -> float:
    """Primary WBGT: shade/psychrometric approximation (conservative lower bound)."""
    return wbgt_shade(t, rh)


# ---------------- Spark column versions ----------------
def spark_columns(t_col: str = "temp_c", rh_col: str = "rh_pct", sw_col: str = "radiation_wm2") -> dict:
    """Return Spark Column expressions {name: expr}. Pure column maths, no UDFs."""
    from pyspark.sql import functions as F
    T, RH, SW = F.col(t_col), F.col(rh_col), F.col(sw_col)
    tw_raw = (T * F.atan(0.151977 * F.sqrt(RH + 8.313659)) + F.atan(T + RH) - F.atan(RH - 1.676331)
              + 0.00391838 * F.pow(RH, 1.5) * F.atan(0.023101 * RH) - 4.686035)
    tw = F.least(tw_raw, T)   # wet bulb can never exceed air temperature
    e = RH / 100 * 6.105 * F.exp(17.27 * T / (237.7 + T))
    day = 0.567 * T + 0.393 * e + 3.94
    shade = 0.7 * tw + 0.3 * T
    return {"wet_bulb_c": tw, "wbgt_day_c": day, "wbgt_shade_c": shade, "wbgt_c": shade}
