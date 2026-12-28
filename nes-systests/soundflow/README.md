# SoundFlow running example on plain NES windows

`Example.test` runs the running example of the thesis *SoundFlow: Integrity-Driven Windows in NebulaStream* on unmodified NES sliding windows. It shows that fixed windows let integrity violations into query results, and that they turn those violations into wrong business decisions.

Run it inside the dev container:
```
./build-docker/nes-systests/systest/systest -t nes-systests/soundflow/Example.test
```

## Scenario: cyberattack alarms

There are two teams and two streams.

- **attacks**: written by the attack team when an attack is detected.
  - Schema: `attack_id, source_ip, country, w_exp, ts`
  - Each attack has a weight, `2^w_exp`.
- **damage**: written by the report team. It holds one damage report per attack and arrives some time after the attack.
  - Schema: `d_attack_id, d_amount, d_ts`

Integrity constraints:

| | constraint | violation means |
|---|---|---|
| C1 | PK `attacks.attack_id` | the same attack is reported twice |
| C2 | PK `damage.d_attack_id` (one report per attack) | the same damage report arrives twice |
| C3 | FK `damage.d_attack_id → attacks.attack_id` | a report whose attack is not in its window |
| C4 | FD `attacks.source_ip → country` | one IP is attributed to two countries |

An attack without a report is **not** an FK violation, because the FK goes from report to attack. It only means the alarm cannot be raised yet.

The business query raises an alarm per country and window:

```
alert = Σ damage / Π attack_weight        alarm if alert > 100
```

NES has no `PRODUCT` aggregate and no `LN`/`LOG`, so `Π weight` is computed as `POW(2, SUM(w_exp))`.

## Windows

All queries use sliding windows of 10 s that advance every 5 s, except C2, which uses 20 s / 5 s. Windows include their start and exclude their end:

- W0 = [0, 10000)
- W1 = [5000, 15000)
- W2 = [10000, 20000)

## Injected violations

| record | violation | effect in W0 |
|---|---|---|
| attack 1 twice (ts 1000, 3000), weight 4 | C1 PK | weight counted twice, FR alert 62.5 instead of 120: **missed alarm** |
| report 2 twice (ts 2500, 3500) | C2 PK | DE damage 120 instead of 60: **false alarm** |
| report 3 at ts 11000, attack 3 at ts 4000 | C3 FK (in W1, W2) | ES has no damage in W0: **missed alarm**. Report 3 has no attack in W1/W2: **undefined alert** |
| attack 5: IP 10.0.0.7 as FR, earlier as IT | C4 FD | a5's damage goes to FR, IT 70 instead of 110: **missed alarm** (W0 and W1) |

## Queries

**Integrity checks.** Each one returns its violations, with its own window.
- **C1, C2:** `GROUP BY` key, `COUNT(*)`, `WHERE n > 1`.
- **C3:** `attacks RIGHT OUTER JOIN damage`, `WHERE attack_id IS NULL`.
- **C4:** self-join of attacks on the same `source_ip` with a different `country`.

**Business queries.**
- **QA (analytical):** the alert per country, on `attacks LEFT OUTER JOIN damage`.
- **QB (business logic):** QA filtered on `alert > 100`.
- **QC (business logic):** the same, on a FULL OUTER JOIN, filtered on `alert IS NULL`. It shows alerts that cannot be computed. QB silently ignores them, because `NULL > 100` is not true.

**Ground truth.** `attacks_clean` and `damage_clean` hold the same data with the violations repaired:
- duplicates removed
- a5 attributed to IT
- report 3 at ts 4500

QA_clean and QB_clean run the same queries on them.

The aggregation over the join uses `TUMBLING(w_start, 5 s)` on the join window's start. It only regroups the sliding-join output per join window, because NES needs a window to aggregate. The tumbling size must equal the join's advance.

## Result (Objective 1)

| window | country | NES (QB) | correct (QB_clean) | cause |
|---|---|---|---|---|
| W0 | DE | alarm (120) | no alarm (60) | duplicate report (C2) |
| W0 | FR | no alarm (62.5) | alarm (120) | duplicate attack (C1) |
| W0 | ES | no alarm (NULL) | alarm (150) | report arrives after the window |
| W0 | IT | no alarm (70) | alarm (110) | FD violation (C4) |
| W1 | IT | no alarm (70) | alarm (110) | FD violation (C4) |
| W1, W2 | unknown | undefined (QC) | part of ES | report without its attack (C3) |

Out of 4 real alarms, plain windows raise none, add one false alarm, and produce two undefined results.

## NES issues found on the way

Both fixes are on this branch.

1. **Predicate pushdown through outer joins.** A `WHERE` on the NULL-supplying side was pushed below the join, which turned every row into a NULL row. This is fixed upstream in `8766e97b2c` and cherry-picked here.
2. **`POW` ignores NULL.** `POW(2, NULL)` returned 1, so an undefined alert became a number. It is fixed here in `PowPhysicalFunction.cpp` by reattaching the null state, as Ceil, Floor and Round already do. This is a candidate upstream PR.

## Assumptions

- Sources are in event-time order. NES does not support out-of-order input.
- Each attack has at most one report, so `d_attack_id` serves as the report key.
