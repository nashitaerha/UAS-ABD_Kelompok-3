
#!/usr/bin/env python
from __future__ import print_function

import sys

for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    parts = line.split("\t")

    if len(parts) != 3:
        continue

    location_id, payment_type, total_amount = parts

    try:
        amount = float(total_amount)
    except ValueError:
        amount = 0.0

    # Aggregation 1: total trips per pickup location
    print(
        "LOCATION|{}\t1\t{}".format(
            location_id, amount
        )
    )

    # Aggregation 2: trips and amount per location/payment
    print(
        "PAYMENT|{}|{}\t1\t{}".format(
            location_id, payment_type, amount
        )
    )
