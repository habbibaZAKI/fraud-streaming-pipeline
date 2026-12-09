"""
Real-time transaction generator.

Python port of the Phase 1 Spark generator (same columns, same distributions,
same fraud-risk formula), so the live stream looks exactly like the data the
saved model was trained on.

Extra realism for the demo:
  * a simulated clock (day/night cycle runs fast, so hour-of-day patterns appear)
  * periodic "fraud campaigns": a burst of foreign, new-device, high-amount
    online payments, so the dashboard can show a spike and trigger actions.
"""
import math
import numpy as np

CATEGORIES = [(0.28, "grocery"), (0.48, "restaurant"), (0.60, "fuel"), (0.78, "online_retail"),
              (0.84, "travel"), (0.90, "electronics"), (0.96, "entertainment"), (1.01, "health")]
CHANNELS = [(0.45, "pos"), (0.80, "online"), (0.92, "mobile_app"), (1.01, "atm")]
COUNTRIES = [(0.94, "EG"), (0.96, "US"), (0.975, "GB"), (0.985, "DE"), (0.993, "AE"), (1.01, "TR")]
CATEGORY_EFFECT = {"electronics": 0.9, "travel": 0.7, "online_retail": 0.5, "grocery": -0.4}
INTERCEPT = -7.5  # same calibration as Phase 1 (~2 % fraud)


def _pick(table, u):
    for threshold, value in table:
        if u < threshold:
            return value
    return table[-1][1]


class TransactionGenerator:
    def __init__(self, seed=7, start_id=100_000_000):
        self.rng = np.random.default_rng(seed)
        self.next_id = start_id

    def fraud_probability(self, t, hour):
        """Phase 1 risk score -> probability (uses the TRUE values, before missing values are injected)."""
        foreign = t["merchant_country"] != "EG"
        night = 0 <= hour <= 5
        score = (INTERCEPT
                 + 0.8 * math.log(t["amount"] / t["avg_amount_30d"])
                 + 2.2 * foreign
                 + 1.6 * t["is_new_device"]
                 + 0.30 * t["txn_count_24h"]
                 + 0.8 * t["failed_attempts_1h"]
                 + 1.3 * night
                 + 1.0 * (t["channel"] in ("online", "mobile_app"))
                 + CATEGORY_EFFECT.get(t["merchant_category"], 0.0)
                 + 1.0 * (t["account_age_days"] < 90)
                 + 0.15 * math.log1p(t["distance_from_home_km"])
                 + 1.8 * (t["is_new_device"] == 1 and night)
                 + 1.5 * (foreign and t["amount"] > 3 * t["avg_amount_30d"])
                 + 1.2 * (t["txn_count_24h"] >= 5)
                 + 0.2 * self.rng.standard_normal())
        return 1.0 / (1.0 + math.exp(-score))

    def next(self, sim_time, campaign=False):
        r = self.rng
        u = r.random
        t = {"transaction_id": self.next_id,
             "customer_id": int(u() * 2_000_000),
             "merchant_id": int(u() * 50_000),
             "timestamp": sim_time.strftime("%Y-%m-%d %H:%M:%S"),
             "amount": round(math.exp(3.5 + r.standard_normal()), 2)}
        self.next_id += 1

        t["merchant_category"] = _pick(CATEGORIES, u())
        t["channel"] = _pick(CHANNELS, u())
        if t["channel"] in ("pos", "atm"):
            t["device_type"] = "terminal"
        elif t["channel"] == "mobile_app":
            t["device_type"] = "mobile"
        else:
            t["device_type"] = "mobile" if u() < 0.4 else "desktop"
        t["merchant_country"] = _pick(COUNTRIES, u())
        t["account_age_days"] = int(u() * 3650) + 1
        t["customer_age"] = int(u() * 62) + 18
        t["is_new_device"] = int(t["channel"] in ("online", "mobile_app") and u() < 0.06)
        t["txn_count_24h"] = int(min(math.floor(-math.log(1 - u()) * 1.5), 30))
        t["failed_attempts_1h"] = int(math.floor(-math.log(1 - u()) * 0.25))
        t["avg_amount_30d"] = round(math.exp(3.5 + r.standard_normal() * 0.6), 2)

        if campaign:  # coordinated card-testing / account-takeover style attack
            t["merchant_country"] = ["TR", "AE", "US", "GB"][int(u() * 4)]
            t["channel"] = "online"
            t["device_type"] = "desktop" if u() < 0.6 else "mobile"
            t["is_new_device"] = int(u() < 0.75)
            t["merchant_category"] = ["electronics", "travel", "online_retail"][int(u() * 3)]
            t["amount"] = round(t["avg_amount_30d"] * (3 + u() * 6), 2)
            t["txn_count_24h"] = int(3 + u() * 7)
            t["failed_attempts_1h"] = int(u() * 3)

        if t["merchant_country"] != "EG":
            t["distance_from_home_km"] = round(math.exp(7.0 + r.standard_normal() * 0.8), 1)
        else:
            t["distance_from_home_km"] = round(math.exp(2.5 + r.standard_normal() * 1.3), 1)

        p = self.fraud_probability(t, sim_time.hour)
        t["is_fraud"] = int(u() < p)

        # realistic missing values, injected AFTER the label (same as Phase 1)
        if t["account_age_days"] < 30 or u() < 0.02:
            t["avg_amount_30d"] = None
        if u() < 0.02:
            t["distance_from_home_km"] = None
        if u() < 0.01:
            t["device_type"] = None

        t["scenario"] = "fraud_campaign" if campaign else "normal"
        return t
