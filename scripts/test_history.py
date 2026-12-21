#!/usr/bin/env python3
"""Check the linearizability checker against hand-made histories."""

import random
import unittest

from history import Operation, check, linearizable


def write(value, start, end, key="k"):
    return Operation(key, "write", value, start, end)


def read(value, start, end, key="k"):
    return Operation(key, "read", value, start, end)


class HistoryTest(unittest.TestCase):
    def test_sequential_reads_see_the_writes_before_them(self):
        history = [write(1, 0, 1), read(1, 2, 3), write(2, 4, 5), read(2, 6, 7)]
        self.assertTrue(linearizable(history))

    def test_a_stale_read_after_a_finished_write_is_caught(self):
        history = [write(1, 0, 1), write(2, 2, 3), read(1, 4, 5)]
        self.assertFalse(linearizable(history))

    def test_a_lost_write_is_caught(self):
        # The write of 2 was acknowledged, but a later read sees nothing.
        history = [write(1, 0, 1), write(2, 2, 3), read(None, 4, 5)]
        self.assertFalse(linearizable(history))

    def test_a_read_that_overlaps_a_write_may_see_either_value(self):
        for seen in (1, 2):
            history = [write(1, 0, 1), write(2, 2, 6), read(seen, 3, 4)]
            self.assertTrue(linearizable(history), seen)

    def test_reads_that_disagree_on_the_order_of_overlapping_writes_are_caught(self):
        # Two reads after both writes ended can't see different last values.
        history = [write(1, 0, 5), write(2, 0, 5), read(1, 6, 7), read(2, 8, 9)]
        self.assertFalse(linearizable(history))

    def test_a_write_with_an_unknown_outcome_may_land_or_not(self):
        landed = [write(1, 0, 1), write(2, 2, None), read(1, 3, 4), read(2, 5, 6)]
        self.assertTrue(linearizable(landed))
        missing = [write(1, 0, 1), write(2, 2, None), read(1, 3, 4)]
        self.assertTrue(linearizable(missing))
        # Once a read saw it, a later read can't go back.
        back = [write(1, 0, 1), write(2, 2, None), read(2, 3, 4), read(1, 5, 6)]
        self.assertFalse(linearizable(back))

    def test_keys_are_checked_apart(self):
        history = [
            write(1, 0, 1, key="a"),
            read(1, 2, 3, key="a"),
            write(1, 0, 1, key="b"),
            write(2, 2, 3, key="b"),
            read(1, 4, 5, key="b"),
        ]
        self.assertEqual(check(history), {"a": True, "b": False})

    def test_histories_of_a_real_register_are_linearizable(self):
        chance = random.Random(7)
        for _ in range(50):
            history, value, clock = [], None, 0.0
            for _ in range(60):
                start = clock + chance.random()
                # Each operation takes effect at one instant inside its span.
                effect = start + chance.random()
                end = effect + chance.random()
                if chance.random() < 0.5:
                    value = chance.randrange(5)
                    history.append(write(value, start, end))
                else:
                    history.append(read(value, start, end))
                clock = effect
            self.assertTrue(linearizable(history))


if __name__ == "__main__":
    unittest.main()
