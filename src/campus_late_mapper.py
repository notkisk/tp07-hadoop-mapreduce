#!/usr/bin/env python3
import sys
import csv
from datetime import datetime, time

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or row[0].strip() == "event_id":
        continue
    if len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row

    if event_type.strip() != "check-in":
        continue

    ts = datetime.fromisoformat(event_time.replace("Z", "+00:00"))

    if ts.time().replace(tzinfo=None) > time(8, 15):
        print(f"{student_id}\t{department}\t{event_time}")
