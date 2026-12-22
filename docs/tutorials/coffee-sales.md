# Which coffee shop sold more?

Two shops send you five sales records. One is missing a quantity. In about
five minutes, you’ll calculate the revenue you can confirm, find the
incomplete record and see whether correcting it changes the answer.

[Install Serif](../../README.md#installation), then run the Python blocks in order
in one session. The CSV is included below. Prices are in whole cents.

## 1. Read the sales

`StringIO` lets you read the example as a file. For a CSV on disk, use
`read_csv("sales.csv")` instead.

```python
from io import StringIO
from serif import read_csv

sales = read_csv(StringIO("""Shop,Item,Units,Unit price (cents)
North,Tea,2,350
South,Coffee,3,400
North,Coffee,,400
South,Tea,1,350
North,Coffee,2,400
"""))

print(sales._)
```

```text
.shop               str
.item               str
.units              int?
.unit_price_cents   int    'Unit price (cents)'
```

The `?` tells you that the integer column can contain missing values.
Serif read the blank quantity as `None`. You can use either
`sales.unit_price_cents` or `sales["Unit price (cents)"]` to read the price.

## 2. Set aside the record to check

```python
missing = sales.units.is_na()
print(sales[missing])
```

```text
Shop     Item      Units   'Unit price (cents)'
.shop    .item     .units     .unit_price_cents
[str]    [str]     [int?]                 [int]
'North'  'Coffee'  None                     400

# 1×4 table <str, int*>
```

`missing` is a Boolean vector with one answer per row. Using it inside
brackets keeps the rows where the answer is true. North has one coffee
sale to check. Keep it in the original table so it appears in the record count.

## 3. Compare confirmed revenue

Multiplying by an unknown quantity gives an unknown line total. The
`>>` operator adds a column to a new table. We’ll keep the calculation
in a function so we can rerun it after checking the receipt.

```python
def summarize(records):
    priced = records >> {"cents": records.units * records.unit_price_cents}
    return priced.aggregate(
        groupby=priced.shop,
        aggregations={
            "records": len,
            "priced_records": priced.cents.count,
            "confirmed_cents": priced.cents.sum,
        },
    )

print(summarize(sales))
```

```text
Shop     records  priced_records  confirmed_cents
[str]      [int]           [int]            [int]
'North'        3               2             1500
'South'        2               2             1550

# 2×4 table <int, str>
```

Pass `sum` and `count` without parentheses so Serif can call them for
each shop. `len` counts every record. `count` counts known totals and
`sum` adds them.

South leads by 50 cents in confirmed sales. Only two of North’s three
records contributed to its $15.00 total. Even one more coffee at $4.00
would change the lead.

## 4. Correct the quantity and rerun

The receipt confirms one coffee. Write through the table using the same
mask and the original column name. The mask still lines up because we
haven’t reordered or removed any rows.

```python
sales[missing, "Units"] = 1
result = summarize(sales)
print(result)
```

```text
Shop     records  priced_records  confirmed_cents
[str]      [int]           [int]            [int]
'North'        3               3             1900
'South'        2               2             1550

# 2×4 table <int, str>
```

**North sold $19.00 and South sold $15.50.** All five records now
contribute. The correction moved North ahead by $3.50.

Try changing `groupby=priced.shop` to `groupby=priced.item` in the function
and running it again. You should find $24.00 in coffee sales and $10.50
in tea sales.

## Where to go next

- [Missing values](../null-semantics.md) explains how filters and reductions handle `None`.
- [Mutation](../mutation.md) explains why the correction goes through the table.
- [Joins and aggregations](../joins-aggregations.md) shows how to group by more than one column.
