"""How many slots start in one year and hold a test in the next: the look-ahead the split accepts.

Rows go to training or test by the year of the target slot's first test, so a slot starting late in
a year can hold a retest from the first weeks of the next. For the fold of test year Y, such a slot
starting in Y - 1 is a training label holding a test of Y. This groups the tests that staging keeps
into slots as the build does (a gap of more than 20 weeks starts a new slot) and prints, for each
year a slot starts in, how many slots run into the next year, how many of those start in December,
and the same counts over the slots that are not a vehicle's first, the possible training rows.

To fit in a laptop's memory it takes the vehicles whose `hash(vehicle_id) % 20` is 0, about 5% of
them, chosen by their identifier alone, so the shares stand for every vehicle; the filters are those
of evidence 14. Reads the local Parquet copy in data/parquet/ and the bounds staging applies. Run
from the repository root:

    python evidence/23_slots_across_new_year.py
"""

import duckdb
import yaml

SLOT_GAP_DAYS = 20 * 7


def main() -> None:
    bounds = yaml.safe_load(open("transform/dbt_project.yml"))["vars"]
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    con.execute(
        """CREATE TABLE engine AS
           SELECT * FROM read_csv('transform/seeds/engine_size_bounds.csv', header = true)"""
    )
    con.execute(
        f"""CREATE TABLE kept AS
            SELECT r.vehicle_id::BIGINT AS vehicle_id, r.test_id::BIGINT AS test_id,
                   r.test_date::DATE AS d
            FROM read_parquet('data/parquet/dft_test_result_*/*.parquet', union_by_name = true) r
            LEFT JOIN engine e ON e.test_class_id = r.test_class_id::INT
            WHERE hash(r.vehicle_id::BIGINT) % 20 = 0
              AND r.test_date >= '2018-05-20'
              AND r.test_result NOT IN ('ABR', 'ABA', 'ABRVE')
              AND coalesce(r.test_mileage::INT, 0) <= {bounds["mileage_max"]}
              AND NOT coalesce(r.cylinder_capacity::INT > 0
                  AND r.cylinder_capacity::INT NOT BETWEEN e.lowest AND e.highest, false)
              AND NOT coalesce(r.first_use_date <> '1971-01-01'
                  AND r.first_use_date::DATE <= r.test_date::DATE
                  AND r.first_use_date::DATE
                      < r.test_date::DATE - INTERVAL {bounds["age_max_years"]} YEAR, false)"""
    )
    # A test starts a slot when it is a vehicle's first or comes more than 20 weeks after the
    # test before it; the running count of starts numbers the slots.
    con.execute(
        f"""CREATE TABLE numbered AS
            SELECT vehicle_id, d,
                   sum(CASE WHEN d - prev_d <= {SLOT_GAP_DAYS} THEN 0 ELSE 1 END)
                       OVER (PARTITION BY vehicle_id ORDER BY d, test_id) AS slot_number
            FROM (SELECT vehicle_id, test_id, d,
                         lag(d) OVER (PARTITION BY vehicle_id ORDER BY d, test_id) AS prev_d
                  FROM kept)"""
    )
    con.execute(
        """CREATE TABLE slots AS
           SELECT vehicle_id, slot_number, min(d) AS slot_start, max(d) AS slot_end
           FROM numbered GROUP BY vehicle_id, slot_number"""
    )
    [(vehicles, slots)] = con.execute(
        "SELECT count(DISTINCT vehicle_id), count(*) FROM slots"
    ).fetchall()
    print(f"sample: {vehicles:,} vehicles, {slots:,} slots")
    for label, where in [("all slots", "true"), ("possible rows", "slot_number > 1")]:
        print(f"\n{label}: by the year the slot starts")
        rows = con.execute(
            f"""SELECT year(slot_start) AS y, count(*) AS n,
                       count(*) FILTER (WHERE year(slot_end) > year(slot_start)) AS across,
                       count(*) FILTER (WHERE year(slot_end) > year(slot_start)
                                          AND month(slot_start) = 12) AS across_dec,
                       count(*) FILTER (WHERE month(slot_start) = 12) AS dec
                FROM slots WHERE {where} GROUP BY y ORDER BY y"""
        ).fetchall()
        tot_n = tot_across = 0
        for y, n, across, across_dec, dec in rows:
            print(
                f"  {y}: {n:>10,} slots, {across:>7,} hold a test of {y + 1} ({across / n:.3%}), "
                f"{across_dec:>7,} of them start in December, "
                f"{across_dec / dec:.2%} of the {dec:,} December slots"
            )
            if y < 2025:
                tot_n += n
                tot_across += across
        print(
            f"  2018 to 2024: {tot_across:,} of {tot_n:,} slots run into the next year "
            f"({tot_across / tot_n:.3%})"
        )
    [(max_days,)] = con.execute(
        "SELECT max(slot_end - make_date(year(slot_start) + 1, 1, 1)) FROM slots "
        "WHERE year(slot_end) > year(slot_start)"
    ).fetchall()
    print(f"\nlatest test past 1 January in such a slot: day {max_days + 1} of the new year")


if __name__ == "__main__":
    main()
