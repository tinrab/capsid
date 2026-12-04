"""Count the primes below several bounds, each count in its own sandbox.

Run it from a checkout against the local daemon:

    PYTHONPATH=sdk/python python3 examples/functions/primes.py
"""

import capsid

app = capsid.App("primes")


@app.function(memory_mib=256)
def count(bound):
    sieve = bytearray([1]) * bound
    sieve[:2] = b"\0\0"
    for number in range(2, int(bound**0.5) + 1):
        if sieve[number]:
            sieve[number * number :: number] = bytes(
                len(range(number * number, bound, number))
            )
    return sum(sieve)


if __name__ == "__main__":
    bounds = [10**power for power in range(2, 8)]
    with app.run():
        for bound, primes in zip(bounds, count.map(bounds, concurrency=4)):
            print(f"{primes} primes below {bound}")
