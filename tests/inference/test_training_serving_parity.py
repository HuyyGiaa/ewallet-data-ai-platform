"""Training/serving parity of the 41 model inputs (P3 M2).

The same transaction and the same 31 historical values go through the training
assembly (``ai_platform.ml.training.build.assemble_training_frame``) and through the
Fraud API assembler. Both must give the same 41 values in ``MODEL_FEATURE_COLUMNS``
order, with training NaN where serving sends JSON null.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math
import unittest

import pandas as pd

from ai_platform.features.feast.schema import FEATURE_SPECS
from ai_platform.inference.assembler import CanonicalFeatureAssembler, HistoricalFeatureSet
from ai_platform.inference.schemas import FraudPredictionRequest
from ai_platform.ml.training.build import assemble_training_frame
from ai_platform.ml.training.contract import (
    HISTORICAL_FEATURE_COLUMNS,
    MODEL_FEATURE_COLUMNS,
    NULLABLE_HISTORICAL_FEATURE_COLUMNS,
)

UTC = timezone.utc
T = datetime(2026, 5, 20, 12, 0, 0, 500000, tzinfo=UTC)
INTEGER_FEATURES = {
    f"{view}__{name}" for view, spec in FEATURE_SPECS.items() for name in spec["integer_features"]
}


def historical_values(*, merchant: bool, nulls: tuple[str, ...] = (), zeros: tuple[str, ...] = ()):
    values: dict[str, object] = {}
    for index, name in enumerate(HISTORICAL_FEATURE_COLUMNS):
        if name.startswith("merchant_behavior__") and not merchant:
            values[name] = None
        elif name in nulls:
            values[name] = None
        elif name in zeros:
            values[name] = 0 if name in INTEGER_FEATURES else 0.0
        else:
            values[name] = index + 3 if name in INTEGER_FEATURES else 1000.0 + 37.25 * index
    return values


def request(*, merchant: bool, kind: str, channel: str = "app", amount: float = 125000.0):
    return FraudPredictionRequest.model_validate(
        {
            "transaction_id": "parity-tx",
            "event_timestamp": T,
            "user_id": "u", "account_id": "a", "device_id": "d",
            "merchant_id": "m" if merchant else None,
            "counterparty_account_id": "c" if kind == "transfer" else None,
            "type": kind, "amount": amount, "currency": "VND", "channel": channel,
        }
    )


def training_row(req: FraudPredictionRequest, values: dict[str, object]) -> pd.Series:
    source = pd.DataFrame(
        [{
            "transaction_id": req.transaction_id,
            "event_timestamp": pd.Timestamp(req.event_timestamp),
            "user_id": req.user_id, "account_id": req.account_id, "device_id": req.device_id,
            "merchant_id": req.merchant_id,
            "label": 0, "fraud_type": None,
            **req.request_time_features(),
        }]
    )
    historical = pd.DataFrame([{name: values[name] for name in HISTORICAL_FEATURE_COLUMNS}])
    frame = assemble_training_frame(source, historical)
    return frame.iloc[0]


def serving_vector(req: FraudPredictionRequest, values: dict[str, object]):
    stamp = T - timedelta(minutes=1)
    timestamps = {
        name: None if (req.merchant_id is None and name.startswith("merchant_behavior__")) else stamp
        for name in HISTORICAL_FEATURE_COLUMNS
    }
    return CanonicalFeatureAssembler().assemble(req, HistoricalFeatureSet(values, timestamps))


class TrainingServingParityTest(unittest.TestCase):
    def assert_parity(self, req, values) -> None:
        trained = training_row(req, values)
        served = serving_vector(req, values)
        self.assertEqual(MODEL_FEATURE_COLUMNS, served.columns)
        for column, value in zip(served.columns, served.values, strict=True):
            expected = trained[column]
            with self.subTest(column=column):
                if value is None:
                    self.assertTrue(pd.isna(expected), f"serving null, training {expected!r}")
                elif isinstance(value, str):
                    self.assertEqual(expected, value)
                elif isinstance(value, bool):
                    self.assertEqual(bool(expected), value)
                else:
                    self.assertFalse(pd.isna(expected), f"training null, serving {value!r}")
                    self.assertTrue(math.isclose(float(expected), float(value), rel_tol=0, abs_tol=1e-12))

    def test_payment_with_merchant(self) -> None:
        self.assert_parity(request(merchant=True, kind="payment"), historical_values(merchant=True))

    def test_withdraw_without_merchant_keeps_nulls(self) -> None:
        self.assert_parity(request(merchant=False, kind="withdraw", channel="atm"),
                           historical_values(merchant=False))

    def test_transfer_with_unknown_channel(self) -> None:
        self.assert_parity(request(merchant=False, kind="transfer", channel="UNKNOWN"),
                           historical_values(merchant=False))

    def test_nullable_values_and_zero_denominators_stay_null(self) -> None:
        values = historical_values(
            merchant=True,
            nulls=tuple(sorted(NULLABLE_HISTORICAL_FEATURE_COLUMNS)),
            zeros=("user_behavior__user_tx_count_1h", "merchant_behavior__merchant_tx_count_24h"),
        )
        req = request(merchant=True, kind="payment")
        self.assert_parity(req, values)
        served = serving_vector(req, values).as_dict()
        for derived in ("amount_ratio_to_user_avg_30d", "amount_zscore_user_30d",
                        "account_tx_share_1h", "merchant_activity_rate_ratio_10m_vs_24h"):
            self.assertIsNone(served[derived])

    def test_integer_features_stay_integers(self) -> None:
        served = serving_vector(request(merchant=True, kind="payment"),
                                historical_values(merchant=True)).as_dict()
        for name in INTEGER_FEATURES:
            self.assertIs(int, type(served[name]), name)


if __name__ == "__main__":
    unittest.main()
