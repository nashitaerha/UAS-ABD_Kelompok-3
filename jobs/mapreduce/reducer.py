
#!/usr/bin/env python
from __future__ import print_function

import sys

current_key = None
total_trips = 0
total_amount = 0.0


def emit_result(key, trips, amount):
    if key is None:
        return

    parts = key.split("|")

    if parts[0] == "LOCATION":
        location_id = parts[1]

        print(
            "LOCATION\t{}\t{}\t{:.2f}".format(
                location_id, trips, amount
            )
        )

    elif parts[0] == "PAYMENT":
        location_id = parts[1]
        payment_type = parts[2]

        print(
            "PAYMENT\t{}\t{}\t{}\t{:.2f}".format(
                location_id, payment_type, trips, amount
            )
        )


for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    key, values = line.split("\t", 1)
    count, amount = values.split("\t")

    count = int(count)
    amount = float(amount)

    if key == current_key:
        total_trips += count
        total_amount += amount

    else:
        emit_result(
            current_key, total_trips, total_amount
        )

        current_key = key
        total_trips = count
        total_amount = amount

emit_result(current_key, total_trips, total_amount)
