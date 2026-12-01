#!/usr/bin/env python3
import csv
from datetime import datetime, timedelta, timezone

departments = [
    "Computer Science",
    "Mathematics",
    "Physics",
]

base_time = datetime(2026, 11, 10, 7, 0, 0, tzinfo=timezone.utc)

with open("data/campus_events_10000.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "event_id",
        "student_id",
        "event_type",
        "department",
        "event_time",
    ])

    for i in range(10000):
        department = departments[i % 3]
        event_time = base_time + timedelta(minutes=i % 180)
        writer.writerow([
            i + 1,
            f"S{i + 1000:05d}",
            "check-in",
            department,
            event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        ])

print("Generated data/campus_events_10000.csv with 10000 records")
