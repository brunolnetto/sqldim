# DGM Analytical Benchmark: data contract

This page says what the data of the [DGM Analytical Benchmark](dgm-benchmark.md)
must satisfy (issue #203). The columns and their types are in the
[reference model](dgm-benchmark-model.md#relations). Here are the rules for the
rows, a small shop that shows the difficult situations, and data that must be
refused.

The shop is written by hand and has 8 order lines. The dataset of the benchmark
is another one, made by a [simulation](#the-simulated-dataset), and must satisfy
the same contract.

| Part | File |
|---|---|
| The contract | `tests/dgm_ab/contract.py` |
| The shop, the edge cases and the invalid data | `tests/dgm_ab/edge_data.py` |
| The checks | `tests/dgm_ab/test_contract.py` |
| The simulated shop: its configuration | `tests/dgm_ab/sose/commerce.toml` |
| From the simulation to the tables | `tests/dgm_ab/projection.py` |
| Which edge cases a database has | `tests/dgm_ab/situations.py` |
| The simulated data | `tests/dgm_ab/data/`, read by `tests/dgm_ab/dataset.py` |

Tables marked *generated* come from those files. Regenerate them with
`PYTHONPATH=. python -m tests.dgm_ab.data_page --write`; a test fails when they
are stale.

## How it is checked

`contract.violations(connection)` returns the rules that a database breaks, with
the rows that break them. An empty answer means that the data is valid. Every rule
is one SQL query, and none of them uses the runtime that the benchmark evaluates.

The check starts with the schema. A missing column, or money stored as `DOUBLE`,
is reported before any rule runs. The tables themselves declare no constraint, so
a file loaded from outside is checked in the same way.

## Grain

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py grains -->

| Table | What identifies a row |
|---|---|
| `dim_customer` | `customer_version_id` |
| `dim_product` | `product_id` |
| `dim_category` | `category_id` |
| `dim_date` | `date_id` |
| `dim_carrier` | `carrier_id` |
| `dim_warehouse` | `warehouse_id` |
| `dim_supplier` | `supplier_id` |
| `dim_campaign` | `campaign_id` |
| `fact_order_line` | `order_line_id` |
| `fact_shipment_line` | `shipment_line_id` |
| `fact_return_line` | `return_line_id` |
| `fact_delivery_event` | `event_id` |
| `fact_inventory_snapshot` | `snapshot_date`, `warehouse_id`, `product_id` |
| `bridge_product_supplier` | `product_id`, `supplier_id`, `valid_from` |
| `bridge_order_campaign` | `order_line_id`, `campaign_id` |
| `bridge_warehouse_route` | `from_id`, `to_id` |
| `bridge_event_cause` | `cause_id`, `effect_id` |

<!-- END GENERATED -->

A column that refers to another table must find its row there. The references are
in the [reference model](dgm-benchmark-model.md#relations).

## NULL

These columns can be NULL. No other column can.

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py nulls -->

| Column | What NULL means |
|---|---|
| `dim_customer.birth_year` | the customer did not say |
| `dim_customer.valid_to` | the version is still in force |
| `dim_product.category_id` | the product is not filed under any category |
| `dim_category.parent_id` | the category is at the top |
| `dim_warehouse.backup_id` | no warehouse takes over |
| `fact_order_line.promised_on` | no day was promised |
| `fact_shipment_line.delivered_at` | the parcel has not arrived |
| `fact_shipment_line.freight_cost` | the carrier has not sent the invoice; it is not a cost of 0 |
| `fact_return_line.reason` | the customer gave no reason |
| `fact_delivery_event.next_event_id` | it is the last scan so far |
| `bridge_product_supplier.valid_from` | the contract is older than the records |
| `bridge_product_supplier.valid_to` | the contract has no end |

<!-- END GENERATED -->

## Time

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py times -->

| Kind | What it says | Columns |
|---|---|---|
| event | when something happened in the shop | `fact_order_line.ordered_at`, `fact_order_line.ordered_on`, `fact_shipment_line.shipped_at`, `fact_shipment_line.shipped_on`, `fact_shipment_line.delivered_at`, `fact_return_line.returned_at`, `fact_return_line.returned_on`, `fact_delivery_event.occurred_at`, `fact_inventory_snapshot.snapshot_date` |
| validity | from when, and until when, a row is true: the start is included and the end is not | `dim_customer.valid_from`, `dim_customer.valid_to`, `bridge_product_supplier.valid_from`, `bridge_product_supplier.valid_to` |
| load | when the row reached the database. It says nothing about the shop | `fact_delivery_event.loaded_at` |
| plan | when something is expected to happen | `fact_order_line.promised_on`, `fact_shipment_line.due_at` |
| day | a day of the calendar | `dim_date.date_id` |

<!-- END GENERATED -->

Timestamps have no time zone in the tables and are in UTC, as §2.4 asks of a
source at ingestion.

**The load time is not a second validity.** `loaded_at` says when a scan reached
the database. The data keeps no earlier state of any row, so nobody can ask what
the database said on a past day. The model is therefore not bitemporal, and the
specification queries valid time only. The column is there because sorting by it
is a mistake that the benchmark must notice.

## Rules

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py rules -->

| Rule | What must hold |
|---|---|
| `version-interval` | A version of a customer starts before it ends. |
| `version-chain` | A version of a customer ends at the instant the next one starts: no overlap and no gap. |
| `version-changes` | Two versions in a row differ in region or segment, and in nothing else. |
| `current-flag` | `is_current` is true exactly when `valid_to` is NULL. |
| `calendar-attributes` | Month, quarter and year are those of the day. |
| `calendar-complete` | The calendar has every day between its first and its last. |
| `category-tree` | No category is above itself. |
| `backup-is-another` | A warehouse is not its own backup. Two can back each other up. |
| `contract-interval` | A supply contract starts before it ends. |
| `contract-overlap` | Two contracts of one product with one supplier do not overlap. |
| `credit-adds-up` | The campaign weights of a line are positive and add up to 1. |
| `route-leg` | A leg joins two different warehouses and takes time. |
| `order-line-grain` | A product appears once in an order. |
| `one-purchase` | The lines of an order have one customer and one instant. |
| `revenue` | `revenue` is `quantity` × `unit_price`, to the cent. |
| `known-customer` | A customer has a version in force when ordering. |
| `promise` | The day promised is not before the order. |
| `same-day` | The day of an order, a parcel or a return is the day, in UTC, of its instant. |
| `amounts` | Quantities are positive. Prices, costs, refunds and stock are not negative. |
| `shipped-units` | The parcels of a line carry no more units than were ordered. |
| `parcel-times` | A parcel leaves after the order. It is due, and arrives, after it leaves. |
| `returned-units` | At every return, the units returned so far do not exceed the units that had arrived. |
| `refund-limit` | A refund is not more than the price of the units. |
| `return-line` | A return has the product and the customer of its line. |
| `return-version` | A return stores the version in force when it happened. |
| `status` | The status of a scan is one that the model declares. |
| `scan-times` | Two scans of a parcel have different instants, and none is before the parcel leaves. |
| `next-scan` | `next_event_id` is the next scan of the same parcel by event time, never by load time. |
| `arrival` | A parcel has `delivered_at` exactly when it has one DELIVERED scan, at the same instant, and no scan after it. |
| `on-time` | A scan is on time when it is not after the deadline of the parcel. |
| `load-after-event` | A scan is loaded after it happens. |
| `cause-first` | A cause is not after its effect. |
| `causal-order` | No scan is, through any chain, a cause of itself. |
| `network-figure` | `network_on_order` is the same on every row of one product and day. |

<!-- END GENERATED -->

## Edge cases

Each case has rows in the shop, a question, and an answer worked out by hand. It
also has a query with a plausible mistake, and a test checks that its answer is
different: the data would show the mistake. The queries are in `edge_data.py`.
They are plain SQL. The cases of the benchmark are #206.

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py edge_cases -->

| Case | Situation | Rows | Rule | Question | Serves |
|---|---|---|---|---|---|
| `several-lines` | An order with several lines | `L1`, `L2` | The grain is the line. The order number groups lines, it does not count them. (§2.4) | How many orders are there? | DIS-RULES `degenerate` |
| `split-line` | A line split into two parcels | `L1`, `S1`, `S2` | A line reached through two parcels counts once. (§5.2.2) | What is the revenue of the lines that were shipped? | SEM-FANOUT `sum-entities`; SEM-FANOUT `count-entities`; SEM-DRILL-ACROSS `two-grains` |
| `never-shipped` | A line that was never shipped | `L4` | The line stays in the answer, with no parcel. (§4.1) | Which lines have no parcel? | SEM-NULL `is-null` |
| `shipped-in-part` | A line of which only some units were shipped | `L8`, `S8` | Units ordered and units shipped are two measures at two grains. (§5.2.2) | Which lines still have units to ship, and how many? | SEM-DRILL-ACROSS `two-grains` |
| `partial-return` | A line returned in part, and in two steps | `L1`, `R1`, `R2` | A return takes back some units. The refund is not the revenue of the line. (§5.2.2) | How much was refunded, by product? | SEM-DRILL-ACROSS `aligned` |
| `no-return-in-period` | Customers with no return in the period | `5`, `8`, `R4` | Someone whose return is outside the period counts as having none in it, like someone who never returned anything. (§4.1) | Which customers returned nothing in the second quarter of 2024? | SEM-PATHPRED `not-exists` |
| `return-without-sale` | A customer with a return and no sale in the period | `7`, `L5`, `R3` | The customer stays in the answer: the count of sales is 0 and their sum is NULL (DA4). (§5.2.2) | What did each customer buy and return in the second quarter of 2024? | SEM-DRILL-ACROSS `absent-branch`; SEM-DRILL-ACROSS `ratio-by-zero` |
| `region-change` | A customer who moved to another region | `1`, `2`, `L1`, `L7` | AS_WAS reads the version in force at the order, not the current one. (§2.4) | What is the revenue by the region of the customer at the time? | SEM-SCD `as-was-entity-key`; SEM-SCD `as-is-entity-key` |
| `segment-change` | An order at the instant a customer changes segment | `3`, `4`, `L3` | The start of a version is included and its end is not, so the order belongs to the new version, and to one only. (§2.4) | In which segment was customer C2 when ordering? | SEM-VALIDITY `start-inclusive` |
| `customer-left` | A customer with no current version | `8`, `L6` | At an instant after the end there is no version to read. What happens to the row is a policy that the question states (LAX or STRICT). (§2.4) | Which lines have a customer without a version on 2024-06-30? | SEM-VALIDITY `missing-lax`; SEM-VALIDITY `missing-strict`; SEM-VALIDITY `missing-unstated` |
| `customer-without-orders` | A customer who never ordered | `6` | FORALL needs a witness: “every order is large” is false for someone with no order. (§4.1) | Which customers have only lines of 60.00 or more? | SEM-PATHPRED `no-witness`; SEM-PATHPRED `forall` |
| `ragged-hierarchy` | Categories of different depths | `K1`, `K4`, `K5`, `P1`, `P2` | A sale counts once under each ancestor of its category, at any depth. (§3.2) | What is the revenue of each category, with those below it? | SEM-REPEAT `ancestors`; SEM-REPEAT `roll-up` |
| `late-event` | A scan that is loaded after later scans | `E5`, `E6`, `E7` | The order of events is that of `occurred_at`. `loaded_at` only says when the row arrived. (§2.4, §3.2) | In which order was parcel S2 scanned? | SEM-TEMPORAL-MODE `next`; SEM-TEMPORAL-MODE `previously` |
| `exception-before-arrival` | A parcel with an exception that still arrived | `S2`, `S4`, `S7` | “Before the arrival” needs an arrival. A parcel that is still on its way does not qualify. (§3.2) | Which parcels had an exception before they arrived? | SEM-ORDERING `event-before-event`; SEM-TEMPORAL-MODE `exists-eventually` |
| `not-arrived` | A parcel past its deadline that has not arrived | `S7`, `S8` | NULL is “not yet”. A comparison with it is unknown, so the instant of the question decides whether the parcel is late. (§4.1) | Which parcels were late on 2024-06-05? | SEM-NULL `comparison-unknown`; SEM-MONITOR `deadline-expired` |
| `unknown-freight` | A cost that is not known yet | `S2` | An unknown cost is not 0. An average leaves it out. (§4.1) | What is the average freight of the parcels of order O1? | SEM-NULL `comparison-unknown` |
| `stock-dates` | Warehouses counted on different days | `2024-05-15/W2/P1`, `2024-05-31/W1/P1` | The closing stock is the last count of each warehouse, and a level is never summed over days. (§2.4, §4.2) | What is the closing stock of each product in May 2024? | SEM-CLOSING-VALUE `latest`; SEM-ADDITIVITY `sum-across-time` |
| `network-stock` | A figure of the network repeated on each warehouse | `2024-04-30/W1/P1`, `2024-04-30/W2/P1` | `network_on_order` is one number per product and day. (§2.4) | How many units of P1 were on order on 2024-04-30? | SEM-ADDITIVITY `sum-across-entity` |
| `shared-credit` | A line whose credit two campaigns share | `L1/G1`, `L1/G2` | The weights of a line add up to 1, so the credit adds up to the revenue. (§2.4) | What revenue does each campaign get? | SEM-ALLOCATION `weighted-sum` |
| `open-contract` | Supply contracts that meet, and one with no bounds | `P1/F1/2023-01-01`, `P1/F2/2024-04-01`, `P2/F1` | A NULL bound is open. A contract is not valid at the instant it ends. (§2.6) | Who supplies each product on 2024-04-01? | SEM-VALIDITY `open-bound`; SEM-VALIDITY `end-exclusive` |
| `mutual-backup` | Two warehouses that back each other up | `W1`, `W2` | The cycle is valid data. A path under SIMPLE ends before it comes back to a warehouse. (§3.2) | Which warehouses can take over from W1, directly or not? | SEM-REPEAT `cycle-simple` |
| `cause-across-parcels` | An exception that led to one in another parcel | `E18/E11`, `E11/E12` | A cause is declared. What came before in the same parcel is not a cause. (§2.4) | What led to the arrival E12, directly or not? | SEM-SIGNATURE `prefix`; SEM-INVARIANTS `causal-cycle` |
| `tied-revenue` | Two lines with the same revenue | `L3`, `L5` | Tied rows share a rank, and RANK leaves a gap after them. (§5.2.3) | How do the lines of 60.00 or more rank by revenue? | SEM-RANKING `rank-ties` |
| `exact-money` | An amount that binary numbers cannot hold | `L2` | Money is exact: 3 × 0.10 is 0.30. In binary floating point it is not. (§4.2) | Which lines have a revenue of quantity × price? | SEM-AGGREGATE `sum-by-attribute` |

<!-- END GENERATED -->

## Data that must be refused

Each fixture is one change to a private copy of the shop. A test checks that it
breaks exactly the rules listed, and that the valid shop is untouched. Every rule
above is broken by at least one of them.

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py invalid -->

| Fixture | What is wrong | Rules it breaks | Serves |
|---|---|---|---|
| `money-as-double` | Revenue stored in binary floating point | `schema` | — |
| `missing-column` | Scans without their load time | `schema` | — |
| `empty-version` | A last version that ends when it starts | `version-interval` | — |
| `version-overlap` | Two versions of one customer in force at once | `version-chain` | SEM-INVARIANTS `version-overlap` |
| `version-gap` | A customer with no version for two weeks | `version-chain` | — |
| `version-without-change` | A new version that changes nothing | `version-changes` | — |
| `renamed-version` | A name that changes between versions | `version-changes` | — |
| `shared-surrogate` | One version key for two customers | `unique:dim_customer` | SEM-INVARIANTS `dangling-surrogate` |
| `wrong-current-flag` | A closed version marked as current | `current-flag` | — |
| `wrong-quarter` | A day in the wrong quarter | `calendar-attributes` | — |
| `missing-day` | A calendar without one day, on which nothing happened | `calendar-complete` | — |
| `category-cycle` | A category under one of its own descendants | `category-tree` | — |
| `own-backup` | A warehouse that is its own backup | `backup-is-another` | — |
| `backwards-contract` | A contract that ends before it starts | `contract-interval` | — |
| `contract-twice` | Two contracts at once with one supplier | `contract-overlap` | — |
| `credit-over-one` | Campaign weights that add up to 1.1 | `credit-adds-up` | — |
| `negative-credit` | Weights that add up to 1 with a negative one | `credit-adds-up` | — |
| `leg-to-itself` | A route from a warehouse to itself | `route-leg` | — |
| `product-twice` | One product on two lines of an order | `order-line-grain` | — |
| `order-of-two-customers` | An order whose lines have two customers | `one-purchase` | — |
| `wrong-revenue` | A revenue that is one cent off | `revenue` | — |
| `order-after-leaving` | An order by a customer who had left | `known-customer` | — |
| `early-promise` | A delivery promised for the day before the order | `promise` | — |
| `another-day` | A return filed under the next day | `same-day` | — |
| `negative-stock` | A negative count | `amounts` | — |
| `too-many-shipped` | More units shipped than ordered | `shipped-units` | — |
| `due-before-dispatch` | A parcel that is due before it leaves | `on-time`, `parcel-times` | — |
| `too-many-returned` | More units returned than had arrived | `returned-units` | — |
| `return-before-arrival` | A return of a parcel that is still on its way | `returned-units` | — |
| `refund-over-price` | A refund larger than the price | `refund-limit` | — |
| `return-of-another-product` | A return whose product is not that of its line | `return-line` | — |
| `outdated-version` | A return that stores a version no longer in force | `return-version` | — |
| `unknown-status` | A status that the model does not declare | `status` | SEM-INVARIANTS `bad-value` |
| `scan-before-dispatch` | A scan before the parcel leaves | `scan-times` | — |
| `sequence-by-load` | A sequence that follows the load time | `next-scan` | — |
| `arrival-without-scan` | A parcel marked as delivered with no such scan | `arrival` | — |
| `wrong-on-time` | A late arrival marked as on time | `on-time` | — |
| `loaded-before-event` | A scan loaded before it happened | `load-after-event` | — |
| `late-cause` | A cause that happens after its effect | `cause-first` | — |
| `causal-cycle` | Two scans at one instant that cause each other | `causal-order` | SEM-INVARIANTS `causal-cycle` |
| `two-network-figures` | Two values of a figure that belongs to the network | `network-figure` | — |

<!-- END GENERATED -->

## The simulated dataset

The rows come from [SOSE](https://github.com/brunolnetto/sose), which simulates an
online shop, its warehouses, carriers and suppliers. SOSE exports what happened.
`projection.py` turns that into the tables of the model:

```bash
sose commerce-export --config tests/dgm_ab/sose/commerce.toml --output DIR
PYTHONPATH=. python -m tests.dgm_ab.projection DIR
PYTHONPATH=. python -m tests.dgm_ab.dataset DIR
```

The second command prints the rows of each table, the rules that they break, and
the edge cases that they do not have. The third one writes the
[files of the benchmark](#the-frozen-data). It refuses an export that breaks a rule,
lacks an edge case or was made with another configuration.

The projection adds no row that the simulation did not produce, except the
calendar. These choices are its own:

- **Parcels.** A parcel is one row for each item in it, and so is each of its
  scans. A parcel with two items gives each scan twice.
- **Freight.** The carrier sends one bill for a parcel. The items share it in
  proportion to their units, in whole cents that add up to the bill.
- **Campaigns.** Every contact before an order has the same credit.
- **Returns.** A return is a row when the units are back, not when they are asked
  for.
- **Stock.** A row is a count, and each warehouse has its own days to count. A
  count at midnight is of the day that ends. Units on order are those asked of the
  suppliers and not received, over all warehouses.
- **Causes.** The scan of an item is caused by the scan before it of the same item.
  A problem that comes from another parcel comes from all of its items, and reaches
  every item of this one.
- **Warehouse.** The warehouse of a parcel is the one that sent it, also when
  another one supplied some of the units.
- **Names.** SOSE names no person, product or carrier. The name of a customer is a
  number, and the others repeat the key.

### Records that are refused

The model has no place for these records. An export that has one is refused, so
nothing is left out in silence. The configuration is chosen so that they do not
happen.

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py refused -->

| Record | Why |
|---|---|
| `order-without-account` | An order of a visitor who did not sign in has no customer. |
| `cancelled-order` | The model has no status of an order, so a cancelled one would count as a sale. |
| `short-pick` | The carrier delivered units that the warehouse did not have. |
| `several-currencies` | The model has no currency, so all amounts must share one. |
| `cancelled-reorder-without-date` | Until when a cancelled reorder was on order is not known. |
| `unknown-reading` | A kind of reading that the projection does not know. |
| `unknown-cause` | Only the first reading of a parcel may have a cause that is not a reading: the hand-over. |

<!-- END GENERATED -->

### The frozen data

The benchmark reads the files of `tests/dgm_ab/data/` and never runs the simulation.
The manifest there says the version and commit of SOSE, the seed, the hash of the
configuration, and the rows and hash of each file. `dataset.load()` checks every
hash and gives a database with these tables:

<!-- BEGIN GENERATED: tests/dgm_ab/data_page.py simulated -->

| Table | Rows |
|---|---|
| `dim_customer` | 137 |
| `dim_product` | 4 |
| `dim_category` | 5 |
| `dim_date` | 121 |
| `dim_carrier` | 2 |
| `dim_warehouse` | 4 |
| `dim_supplier` | 3 |
| `dim_campaign` | 2 |
| `fact_order_line` | 294 |
| `fact_shipment_line` | 325 |
| `fact_return_line` | 68 |
| `fact_delivery_event` | 1888 |
| `fact_inventory_snapshot` | 492 |
| `bridge_product_supplier` | 6 |
| `bridge_order_campaign` | 438 |
| `bridge_warehouse_route` | 4 |
| `bridge_event_cause` | 1570 |

<!-- END GENERATED -->

The data satisfies the whole contract and has every edge case of the list above.
Tests check both, and that the configuration and the projection are still those that
made the data. After a change in one of them, make the data again and raise
`dataset.VERSION`.

## Limits

- The contract says what is valid in this shop. Some rules are choices of the
  reference model, not of the DGM specification: for example, that a customer has
  no gap between two versions.
- The shop shows each situation once or twice. It says nothing about volume,
  skew or performance.
- A valid dataset can still lack a situation. The contract finds wrong rows, and
  `situations.py` finds missing cases.
