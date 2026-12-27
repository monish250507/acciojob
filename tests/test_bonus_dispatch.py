from app.modules.dispatch import BATCH_BONUS_KM, batch_bonus, rank_score, surge_factor

P, D = (19.07, 72.87), (19.10, 72.90)


def test_surge_factor_guards_zero_supply():
    assert surge_factor(6, 0) == 6
    assert surge_factor(3, 3) == 1


def test_batch_bonus_same_route_only():
    same = {"pickup_lat": 19.071, "pickup_lng": 72.871, "drop_lat": 19.105, "drop_lng": 72.905}
    far_drop = {**same, "drop_lat": 19.30, "drop_lng": 73.10}
    far_pickup = {**same, "pickup_lat": 19.20, "pickup_lng": 72.99}
    assert batch_bonus([same], P, D) == BATCH_BONUS_KM
    assert batch_bonus([far_drop], P, D) == 0
    assert batch_bonus([far_pickup], P, D) == 0
    assert batch_bonus([], P, D) == 0


def test_surge_removes_load_penalty_but_normal_keeps_it():
    assert rank_score(1.0, 1, surge=0.5, bonus=0) > rank_score(1.0, 0, surge=0.5, bonus=0)
    assert rank_score(1.0, 1, surge=3.0, bonus=0) == rank_score(1.0, 0, surge=3.0, bonus=0)


def test_batching_can_beat_a_slightly_closer_idle_rider():
    busy_on_route = rank_score(1.5, 1, 0.5, BATCH_BONUS_KM)
    idle_closer = rank_score(1.0, 0, 0.5, 0)
    assert busy_on_route < idle_closer
