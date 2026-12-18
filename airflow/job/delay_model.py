"""Predict the arrival delay at the next station from an observed departure."""

import argparse
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import joblib
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import sklearn
from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
from sklearn.metrics import accuracy_score, classification_report, confusion_matrix, f1_score

from prediction_graph import prediction_driver, save_predictions


HISTORY = Path("/data/silver/infrabel")
MODEL_DIR = Path("/data/models/arrival_delay")
BANDS = ["À l’heure ou en avance", "Plus de 0 à moins de 5 min", "5 à moins de 10 min",
         "10 à moins de 15 min", "15 min ou plus"]
SEED = 42
MAX_EXAMPLES = 1_500_000
COLUMNS = [
    "service_date", "train_number", "station_id", "measurement_type",
    "scheduledArrivalTime", "scheduledDepartureTime", "retard_arrive", "retard_depart",
    "latitude", "longitude_gare",
]


def delay_band(seconds):
    """Transform a late in category"""
    return np.searchsorted([1, 300, 600, 900], np.rint(seconds), side="right")


def features(frame):
    """Use only information available when the previous train stop is left"""
    local_time = pd.to_datetime(frame["scheduledArrivalTime"], unit="s", utc=True).dt.tz_convert(
        "Europe/Brussels"
    )
    # Make the variable for the model
    return pd.DataFrame({
        "previous_delay_minutes": (frame["previous_delay"].clip(lower=0) / 60).round(),
        "scheduled_travel_seconds": frame["scheduledArrivalTime"] - frame["previous_departure"],
        "arrival_hour": local_time.dt.hour,
        "weekday": local_time.dt.dayofweek,
        "latitude": pd.to_numeric(frame["latitude"], errors="coerce"),
        "longitude": pd.to_numeric(frame["longitude_gare"], errors="coerce"),
    }).astype("float32")


def monthly_examples(path):
    """Transform the history in example for the model """

    stops = pq.ParquetFile(path).read(columns=COLUMNS).to_pandas(date_as_object=False)
    
    # In Infrabel there are checkpoint on the way another that the station
    endpoint = stops["scheduledArrivalTime"].isna() | stops["scheduledDepartureTime"].isna()
    calls = stops.loc[stops["measurement_type"].eq("=") | endpoint].copy()
    calls["scheduled"] = calls["scheduledArrivalTime"].fillna(calls["scheduledDepartureTime"])
    calls = calls.dropna(subset=["service_date", "train_number", "scheduled"])

    # Regroup the observation by date and train num
    journey = ["service_date", "train_number"]
    calls = calls.sort_values(journey + ["scheduled", "station_id"])

    # Shift before filtering labels so an origin with no arrival can supply the first departure
    previous = calls.groupby(journey, sort=False)[["scheduledDepartureTime", "retard_depart"]].shift()
    calls["previous_departure"] = previous["scheduledDepartureTime"]
    calls["previous_delay"] = previous["retard_depart"]
    calls = calls.dropna(subset=[
        "station_id", "scheduledArrivalTime", "retard_arrive", "previous_departure", "previous_delay"
    ])
    calls = calls.loc[calls["scheduledArrivalTime"] > calls["previous_departure"]]
    
    # Choose varialbe and the target
    result = features(calls)
    result["service_date"] = calls["service_date"]
    result["seconds"] = calls["retard_arrive"].astype("int32")
    return result.reset_index(drop=True)


def load_history():
    """Load all months in the silver """
    paths = sorted(HISTORY.glob("month=*/stops.parquet"))
    if not paths:
        raise ValueError("No Silver history found. Run infrabel_history first.")
    
    per_month = MAX_EXAMPLES // len(paths)
    samples = []
    for path in paths:
        month = monthly_examples(path)
        print(f"{path.parent.name}: {len(month)} eligible arrivals", flush=True)
        
        if len(month) > per_month:
            month = month.sample(n=per_month, random_state=SEED)
        
        samples.append(month)
    data = pd.concat(samples, ignore_index=True)
    dates = sorted(data["service_date"].unique())

    if len(dates) < 5:
        raise ValueError("At least five distinct service dates are required.")
    validation_start = dates[len(dates) * 3 // 5]
    test_start = dates[len(dates) * 4 // 5]
    days = data.pop("service_date")
    
    return data, days, {
        "train": days < validation_start,
        "validation": (days >= validation_start) & (days < test_start),
        "test": days >= test_start,
    }


def predict_bands(model, values):
    """Use two model and regroup the result """
    predictions = model["estimator"].predict(values)
    if model["method"] == "regression":
        return delay_band(predictions)
    return predictions.astype(int)


def scores(actual, predicted):
    return {
        "accuracy": float(
            accuracy_score(actual, predicted)
            ),
        "macro_f1": float(
            f1_score(
            actual, 
            predicted, 
            labels=range(len(BANDS)),
            average="macro",
            zero_division=0)),
    }


def train():
    data, days, splits = load_history()
    seconds = data.pop("seconds")
    labels = delay_band(seconds)

    fit = splits["train"]
    validation = splits["validation"]
    test = splits["test"]
    if len(np.unique(labels[fit])) < 2:
        raise ValueError("Training requires at least two observed delay bands.")

    report = {"bands": BANDS, "sklearn": sklearn.__version__, "periods": {}, "validation": {}}
    for name, mask in splits.items():
        report["periods"][name] = {
            "from": str(days[mask].min().date()), "to": str(days[mask].max().date()),
            "rows": int(mask.sum()),
        }
    print(report["periods"], flush=True)
    options = dict(max_iter=60, max_leaf_nodes=15, min_samples_leaf=60, early_stopping=False,
                   random_state=SEED)
    candidates = {
        "classification": HistGradientBoostingClassifier(**options),
        "regression": HistGradientBoostingRegressor(loss="absolute_error", **options),
    }
    for method, estimator in candidates.items():
        target = labels if method == "classification" else seconds
        estimator.fit(data[fit], target[fit])
        prediction = predict_bands({"method": method, "estimator": estimator}, data[validation])
        report["validation"][method] = scores(labels[validation], prediction)
        print(method, report["validation"][method], flush=True)

    # Select on validation only the final time period is used once for evaluation
    winner = max(candidates, key=lambda method: report["validation"][method]["macro_f1"])
    model = {"method": winner, "estimator": candidates[winner], "bands": BANDS}
    actual = labels[test]
    predicted = predict_bands(model, data[test])
    previous = delay_band(data.loc[test, "previous_delay_minutes"] * 60)
    majority = np.bincount(labels[fit]).argmax()
    report.update({
        "selected_method": winner, "test": scores(actual, predicted),
        "previous_delay_baseline": scores(actual, previous),
        "majority_baseline": scores(actual, np.full_like(actual, majority)),
        "confusion_matrix": confusion_matrix(actual, predicted, labels=range(len(BANDS))).tolist(),
        "by_band": classification_report(actual, predicted, labels=range(len(BANDS)),
                                         target_names=BANDS, zero_division=0, output_dict=True),
    })
    print("Selected:", winner, "Test:", report["test"], flush=True)
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=MODEL_DIR) as temporary:
        stage = Path(temporary)
        joblib.dump(model, stage / "model.joblib", compress=3)
        restored = joblib.load(stage / "model.joblib")
        np.testing.assert_array_equal(predict_bands(restored, data[test].iloc[:100]), predicted[:100])
        (stage / "metrics.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
        version = MODEL_DIR / uuid4().hex
        stage.rename(version)
        link = MODEL_DIR / f".current-{version.name}"
        link.symlink_to(version.name, target_is_directory=True)
        link.replace(MODEL_DIR / "current")


def next_arrival(message):
    """Link the model with the data from kafka"""
    for previous, stop in zip(message["stops"]["stop"], message["stops"]["stop"][1:]):
        if previous.get("left") != "1" or stop.get("arrived") != "0":
            continue
        if previous.get("canceled") == "1" or stop.get("canceled") == "1":
            continue
        try:
            departure = int(previous["scheduledDepartureTime"])
            delay = int(previous["departureDelay"])
            arrival = int(stop["scheduledArrivalTime"])
            observed = int(message["timestamp"])
        except (KeyError, TypeError, ValueError):
            continue
        if departure + delay > observed or arrival <= departure:
            continue
        origin = previous.get("stationinfo") or {}
        info = stop.get("stationinfo") or {}
        if not origin.get("id") or not info.get("id"):
            continue
        return {
            "train": message["vehicle"], "observed_at": observed, "from_station": previous["station"],
            "from_station_id": origin["id"], "from_latitude": origin.get("locationY"),
            "from_longitude": origin.get("locationX"),
            "station": stop["station"], "station_id": info["id"],
            "latitude": info.get("locationY"), "longitude_gare": info.get("locationX"),
            "scheduledArrivalTime": arrival, "previous_departure": departure, "previous_delay": delay,
        }
    return None


def score_arrivals(model, rows):
    """Apply the same features and band labels for replay and live inference."""
    frame = pd.DataFrame(rows)
    indices = predict_bands(model, features(frame))
    frame["delay_band"] = [model["bands"][index] for index in indices]
    return frame


def predict():
    version = (MODEL_DIR / "current").resolve(strict=True)
    model = joblib.load(version / "model.joblib")
    source = Path("/data/bronze/irail")
    latest = {}
    files = sorted(source.glob("part-*.parquet"), key=lambda path: path.stat().st_mtime, reverse=True)
    for path in files[:100]:
        for raw in pq.ParquetFile(path).read(columns=["json"]).column("json").to_pylist():
            message = json.loads(raw)
            train_id = message["vehicle"]
            if train_id not in latest or int(message["timestamp"]) > int(latest[train_id]["timestamp"]):
                latest[train_id] = message
    rows = [row for message in latest.values() if (row := next_arrival(message))]
    columns = ["observed_at", "train", "from_station", "from_station_id", "station", "station_id",
               "scheduledArrivalTime", "previous_delay", "delay_band"]
    frame = pd.DataFrame(columns=columns)
    if rows:
        frame = score_arrivals(model, rows).sort_values(["observed_at", "train"], ascending=[False, True])
        with prediction_driver() as driver:
            save_predictions(frame.to_dict("records"), version.name, driver)
        for field in ("observed_at", "scheduledArrivalTime"):
            frame[field] = pd.to_datetime(frame[field], unit="s", utc=True).dt.tz_convert("Europe/Brussels")
    else:
        print("No eligible next arrivals in the latest iRail snapshots.")
    output = MODEL_DIR / "predictions.csv"
    with TemporaryDirectory(dir=MODEL_DIR) as temporary:
        staged = Path(temporary) / output.name
        frame.to_csv(staged, columns=columns, index=False)
        staged.replace(output)
    print(frame[["train", "from_station", "station", "delay_band"]].to_string(index=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["train", "predict"])
    args = parser.parse_args()
    if args.command == "train":
        train()
    else:
        predict()
