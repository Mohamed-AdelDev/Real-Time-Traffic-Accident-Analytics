
import argparse
import json
import os
import secrets
import time
import uuid

import pandas as pd

try:
    from .generators import generate_dataset
except ImportError:
    from generators import generate_dataset


ACCIDENT_FIELDS = [
    "accident_id", "accident_date", "accident_time", "day_of_week",
    "month", "year", "accident_severity", "number_of_vehicles",
    "number_of_casualties", "accident_duration_minutes",
    "traffic_conditions", "light_conditions"
]

LOCATION_FIELDS = [
    "country", "city", "area", "latitude", "longitude", "road_name",
    "road_type", "urban_or_rural", "junction_type", "speed_limit"
]

WEATHER_FIELDS = [
    "weather_condition", "temperature_celsius", "humidity_percentage",
    "visibility_km", "wind_speed_kmh", "precipitation_mm"
]

ROAD_FIELDS = [
    "road_surface_condition", "road_lighting", "road_hazards", "road_works"
]

FACTOR_FIELDS = [
    "primary_cause", "speeding_involved", "distracted_driving",
    "drunk_driving", "reckless_driving", "poor_road_condition",
    "weather_related", "traffic_violation", "driver_fatigue"
]


def to_records(df):
    return df.astype(object).where(df.notna(), None).to_dict("records")


def load_tables(folder):
    def read(name, int_columns=()):
        return pd.read_csv(
            os.path.join(folder, name),
            keep_default_na=False,
            na_values=[""],
            dtype={column: "Int64" for column in int_columns}
        )

    return (
        read("Accidents.csv"),
        read(
            "Vehicles.csv",
            ["driver_age", "driver_experience_years", "engine_capacity_cc"]
        ),
        read("Casualties.csv", ["age"])
    )


def build_event(accident, vehicles, casualties):
    return {
        "event_type": "traffic_accident",
        "is_synthetic": True,
        "event_timestamp": (
            f"{accident['accident_date']}T{accident['accident_time']}"
        ),
        "accident": {
            field: accident[field] for field in ACCIDENT_FIELDS
        },
        "location": {
            field: accident[field] for field in LOCATION_FIELDS
        },
        "weather": {
            field: accident[field] for field in WEATHER_FIELDS
        },
        "road_conditions": {
            field: accident[field] for field in ROAD_FIELDS
        },
        "contributing_factors": {
            field: accident[field] for field in FACTOR_FIELDS
        },
        "vehicles": vehicles,
        "casualties": casualties
    }


def iter_events(folder, delay_seconds=0.0):
    accidents, vehicles, casualties = load_tables(folder)

    vehicles_by_accident = {
        key: to_records(group)
        for key, group in vehicles.groupby("accident_id")
    }

    casualties_by_accident = {
        key: to_records(group)
        for key, group in casualties.groupby("accident_id")
    }

    for accident in to_records(accidents):
        key = accident["accident_id"]

        yield build_event(
            accident,
            vehicles_by_accident.get(key, []),
            casualties_by_accident.get(key, [])
        )

        if delay_seconds:
            time.sleep(delay_seconds)


def iter_generated_events(num_accidents, seed=None):
    if seed is None:
        seed = secrets.randbits(32)

    accidents, vehicles, casualties = generate_dataset(
        num_accidents=num_accidents,
        seed=seed,
        show_progress=False
    )

    accident_id_map = {
        old_id: f"ACC{uuid.uuid4().hex.upper()}"
        for old_id in accidents["accident_id"]
    }

    vehicle_id_map = {
        old_id: f"VEH{uuid.uuid4().hex.upper()}"
        for old_id in vehicles["vehicle_id"]
    }

    casualties["casualty_id"] = [
        f"CAS{uuid.uuid4().hex.upper()}"
        for _ in range(len(casualties))
    ]

    accidents["accident_id"] = accidents["accident_id"].map(
        accident_id_map
    )

    vehicles["accident_id"] = vehicles["accident_id"].map(
        accident_id_map
    )

    vehicles["vehicle_id"] = vehicles["vehicle_id"].map(
        vehicle_id_map
    )

    casualties["accident_id"] = casualties["accident_id"].map(
        accident_id_map
    )

    casualties["vehicle_id"] = casualties["vehicle_id"].map(
        lambda value: (
            vehicle_id_map.get(value)
            if pd.notna(value)
            else None
        )
    )

    vehicles_by_accident = {
        key: to_records(group)
        for key, group in vehicles.groupby("accident_id")
    }

    casualties_by_accident = {
        key: to_records(group)
        for key, group in casualties.groupby("accident_id")
    }

    for accident in to_records(accidents):
        accident_id = accident["accident_id"]

        yield build_event(
            accident,
            vehicles_by_accident.get(accident_id, []),
            casualties_by_accident.get(accident_id, [])
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("--folder", default="data/sample_7000")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--delay", type=float, default=0.0)

    args = parser.parse_args()

    for number, event in enumerate(
        iter_events(args.folder, args.delay),
        start=1
    ):
        print(json.dumps(event, indent=2, default=str))

        if number >= args.count:
            break
