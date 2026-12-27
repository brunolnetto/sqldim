# DGM Analytical Benchmark: reference model

This is the model that the cases of the
[DGM Analytical Benchmark](dgm-benchmark.md) ask about (issue #202): an online
shop, from the order to the return, with its stock. It is small on purpose. It
holds what the capability matrix needs and nothing else.

What the rows must satisfy is in the [data contract](dgm-benchmark-data.md), with a
small set of rows written by hand. The dataset is #204. Tables marked *generated* come from `tests/dgm_ab/model.py`. Regenerate them with
`PYTHONPATH=. python -m tests.dgm_ab.model_page --write`; a test fails when they
are stale.

| Question | Where |
|---|---|
| What are the entities and events? | [Types](#types) |
| How are they related, and why? | [Relationships](#relationships) |
| Which measures can be summed? | [Annotations](#annotations) |
| Which columns hold what? | [Relations](#relations) |
| Why is a type in the model? | [Use by the matrix](#use-by-the-matrix) |

## Diagram

Each line is an edge type of the DGM model.

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py erd -->

```mermaid
erDiagram
    Customer {
        Key customer_id
        String name
        String region
        String segment
        Integer birth_year
    }
    Product {
        Key product_id
        String name
        String brand
    }
    Category {
        Key category_id
        String name
    }
    Date {
        Key date_id
        String month
        String quarter
        Integer year
    }
    Carrier {
        Key carrier_id
        String name
    }
    Warehouse {
        Key warehouse_id
        String name
        String country
    }
    Supplier {
        Key supplier_id
        String name
    }
    Campaign {
        Key campaign_id
        String name
        String channel
    }
    OrderLine {
        Key order_line_id
        String order_number
        Timestamp ordered_at
        Integer quantity
        Real unit_price
        Real revenue
    }
    ShipmentLine {
        Key shipment_line_id
        Timestamp shipped_at
        Timestamp due_at
        Timestamp delivered_at
        Integer quantity
        Real freight_cost
    }
    ReturnLine {
        Key return_line_id
        Timestamp returned_at
        Integer quantity
        Real refund
        String reason
    }
    DeliveryEvent {
        Key event_id
        Enum status
        Boolean on_time
        Timestamp occurred_at
        Timestamp loaded_at
    }
    InventorySnapshot {
        Key snapshot_date
        Key warehouse_id
        Key product_id
        Integer on_hand
        Integer network_on_order
    }
    Customer |o--o{ OrderLine : placed
    Customer |o--o{ ReturnLine : returned
    Product |o--o{ OrderLine : ordered_in
    Product |o--o{ ReturnLine : returned_in
    Product |o--o{ InventorySnapshot : held_in
    Warehouse |o--o{ InventorySnapshot : stocks
    Warehouse |o--o{ ShipmentLine : ships
    Carrier |o--o{ ShipmentLine : carries
    Carrier |o--o{ DeliveryEvent : reports
    Date |o--o{ OrderLine : ordered_on
    Date |o--o{ OrderLine : promised_on
    Date |o--o{ ShipmentLine : shipped_on
    Date |o--o{ ReturnLine : returned_on
    Date |o--o{ InventorySnapshot : counted_on
    Product }o--o| Category : classified_in
    Category }o--o| Category : child_of
    Product }o--o{ Supplier : supplied_by
    OrderLine }o--o{ Campaign : attributed_to
    Warehouse }o--o| Warehouse : backed_up_by
    Warehouse }o--o{ Warehouse : route_to
    OrderLine |o--o{ ShipmentLine : fulfilled_by
    OrderLine |o--o{ ReturnLine : returned_as
    ShipmentLine |o--o{ DeliveryEvent : tracked_by
    DeliveryEvent }o--o| DeliveryEvent : followed_by
    DeliveryEvent }o--o{ DeliveryEvent : caused
```

<!-- END GENERATED -->

## Types

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py nodes -->

| Type | Kind | One row is | Key | Relation |
|---|---|---|---|---|
| `Customer` | dimension | one version of one customer | `customer_id` | `dim_customer` |
| `Product` | dimension | one product | `product_id` | `dim_product` |
| `Category` | dimension | one category, at any level | `category_id` | `dim_category` |
| `Date` | dimension | one day | `date_id` | `dim_date` |
| `Carrier` | dimension | one carrier | `carrier_id` | `dim_carrier` |
| `Warehouse` | dimension | one warehouse | `warehouse_id` | `dim_warehouse` |
| `Supplier` | dimension | one supplier, as its file states it (raw) | `supplier_id` | `dim_supplier` |
| `Campaign` | dimension | one marketing campaign | `campaign_id` | `dim_campaign` |
| `OrderLine` | fact, EVENT | one product in one order | `order_line_id` | `fact_order_line` |
| `ShipmentLine` | fact, EVENT | one parcel with units of one order line | `shipment_line_id` | `fact_shipment_line` |
| `ReturnLine` | fact, EVENT | one return of units of one order line | `return_line_id` | `fact_return_line` |
| `DeliveryEvent` | fact, EVENT | one scan of one parcel by a carrier | `event_id` | `fact_delivery_event` |
| `InventorySnapshot` | fact, PERIOD | one product in one warehouse at the end of one day | `snapshot_date`, `warehouse_id`, `product_id` | `fact_inventory_snapshot` |

<!-- END GENERATED -->

A parcel carries units of one order line only. This keeps the scans of a parcel
attached to one line, so a trace of scans belongs to one purchase.

`Customer` is the only versioned type (SCD2, on `region` and `segment`). Orders
hold the durable key and returns hold the version key, so both ways of finding a
version occur.

## Relationships

A foreign key says how a relationship is stored. An edge type says what it
means, and each one below has a reason of its own. Two foreign keys that lead to
the same place are two edge types when they answer different questions: a return
reaches its product directly and also through its order line.

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py edges -->

| Label | From → to | Kind | Cardinality | Stored in | Why it exists |
|---|---|---|---|---|---|
| `placed` | `Customer` → `OrderLine` | verb | 1:N | column `OrderLine.customer_id` | Who ordered. The line holds the durable key, so the version is found by the time of the order. |
| `returned` | `Customer` → `ReturnLine` | verb | 1:N | column `ReturnLine.customer_version_id` | Who returned. The line holds the version key, so the version is stored and not looked up. |
| `ordered_in` | `Product` → `OrderLine` | verb | 1:N | column `OrderLine.product_id` | What was ordered. |
| `returned_in` | `Product` → `ReturnLine` | verb | 1:N | column `ReturnLine.product_id` | What was returned. A return is counted by product without passing through its order. |
| `held_in` | `Product` → `InventorySnapshot` | verb | 1:N | column `InventorySnapshot.product_id` | What is in stock. |
| `stocks` | `Warehouse` → `InventorySnapshot` | verb | 1:N | column `InventorySnapshot.warehouse_id` | Where it is in stock. |
| `ships` | `Warehouse` → `ShipmentLine` | verb | 1:N | column `ShipmentLine.warehouse_id` | Where a parcel leaves from. |
| `carries` | `Carrier` → `ShipmentLine` | verb | 1:N | column `ShipmentLine.carrier_id` | Who took the parcel on. |
| `reports` | `Carrier` → `DeliveryEvent` | verb | 1:N | column `DeliveryEvent.carrier_id` | Who scanned it, which can be another carrier. The codes come from the scanning system, so Carrier is not conformed. Also said “scan”. |
| `ordered_on` | `Date` → `OrderLine` | verb | 1:N | column `OrderLine.ordered_on` | The day of the order. |
| `promised_on` | `Date` → `OrderLine` | verb | 1:N | column `OrderLine.promised_on` | The day promised to the customer: the same Date type in a second role. |
| `shipped_on` | `Date` → `ShipmentLine` | verb | 1:N | column `ShipmentLine.shipped_on` | The day of dispatch, which lets orders and parcels be compared by month. |
| `returned_on` | `Date` → `ReturnLine` | verb | 1:N | column `ReturnLine.returned_on` | The day of the return. |
| `counted_on` | `Date` → `InventorySnapshot` | verb | 1:N | column `InventorySnapshot.snapshot_date` | The day of the count, which is the period of the snapshot. |
| `classified_in` | `Product` → `Category` | bridge, STRUCTURAL | N:1 | column `Product.category_id` | The category a product is filed under, at any level. |
| `child_of` | `Category` → `Category` | bridge, STRUCTURAL | N:1 | column `Category.parent_id` | The parent of a category today. The depth is not fixed. |
| `supplied_by` | `Product` → `Supplier` | bridge, STRUCTURAL, dated | N:N | table `bridge_product_supplier` | The supply contracts of a product: several suppliers, each for a period. |
| `attributed_to` | `OrderLine` → `Campaign` | bridge, STRUCTURAL, weighted (ALLOCATIVE) | N:N | table `bridge_order_campaign` | The campaigns that share the credit for a line. The weights of one line add up to 1. |
| `backed_up_by` | `Warehouse` → `Warehouse` | bridge, STRUCTURAL | N:1 | column `Warehouse.backup_id` | The warehouse that takes over when this one stops. Two warehouses can back each other up, so it has cycles. |
| `route_to` | `Warehouse` → `Warehouse` | bridge, STRUCTURAL, weighted (UNCONSTRAINED) | N:N | table `bridge_warehouse_route` | A leg between warehouses, weighted by hours. |
| `fulfilled_by` | `OrderLine` → `ShipmentLine` | bridge, TEMPORAL | 1:N | column `ShipmentLine.order_line_id` | The parcels that carry a line. One line can be split. |
| `returned_as` | `OrderLine` → `ReturnLine` | bridge, TEMPORAL | 1:N | column `ReturnLine.order_line_id` | The returns of a line. One line can be returned in parts. |
| `tracked_by` | `ShipmentLine` → `DeliveryEvent` | bridge, TEMPORAL | 1:N | column `DeliveryEvent.shipment_line_id` | Every scan of a parcel. |
| `followed_by` | `DeliveryEvent` → `DeliveryEvent` | bridge, TEMPORAL | N:1 | column `DeliveryEvent.next_event_id` | The next scan of the same parcel. It says what came after, not why. |
| `caused` | `DeliveryEvent` → `DeliveryEvent` | bridge, CAUSAL | N:N | table `bridge_event_cause` | A scan that led to another, possibly of another parcel. It says why, and it must have no cycle. |

<!-- END GENERATED -->

Cardinality reads from → to: `1:N` means one source with several targets.

**Where paths fan out.** One order line can have several parcels
(`fulfilled_by`), several returns (`returned_as`) and several campaigns
(`attributed_to`), and one parcel has several scans (`tracked_by`). A measure of
the line reached through any of them is repeated.

**Time and cause.** `followed_by` says which scan came next. `caused` says which
scan led to another. They are kept apart so that a sequence is never read as a
cause.

## Annotations

Σ is declared complete: a type without an annotation does not have it.

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py measures -->

| Measure | Additivity | Can it be summed? |
|---|---|---|
| `OrderLine.quantity` | ADDITIVE | always |
| `OrderLine.revenue` | ADDITIVE | always |
| `ShipmentLine.quantity` | ADDITIVE | always |
| `ShipmentLine.freight_cost` | ADDITIVE | always |
| `ReturnLine.quantity` | ADDITIVE | always |
| `ReturnLine.refund` | ADDITIVE | always |
| `OrderLine.unit_price` | NON_ADDITIVE | never |
| `InventorySnapshot.on_hand` | SEMI_ADDITIVE | not across time |
| `InventorySnapshot.network_on_order` | SEMI_ADDITIVE | not across `Warehouse` or time |

<!-- END GENERATED -->

`on_hand` adds up across warehouses on one day, and not across days.
`network_on_order` is the quantity on order for the whole network, repeated on
the row of every warehouse, so it does not add up across warehouses either.

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py shared -->

| Conformed dimension | Facts it connects |
|---|---|
| `Customer` | `OrderLine`, `ReturnLine` |
| `Product` | `InventorySnapshot`, `OrderLine`, `ReturnLine` |
| `Date` | `InventorySnapshot`, `OrderLine`, `ReturnLine`, `ShipmentLine` |
| `Warehouse` | `InventorySnapshot`, `ShipmentLine` |

<!-- END GENERATED -->

`Carrier` reaches two facts and is not conformed: the scans use the codes of the
scanning system. A comparison of the two facts by carrier must be rejected.

`Category` is a ragged hierarchy: a product can be filed at any level. `Date`
plays two roles for an order, `ordered_on` and `promised_on`. `OrderLine` carries
`order_number` with no order type behind it. `DeliveryEvent` has no measure.
`Supplier` is raw data (BRONZE), so it must not be offered as a key.

### Annotations not used

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py omitted -->

| Annotation | Why it is not used |
|---|---|
| `Grain(ACCUMULATING)` | no matrix row asks for it |
| `SCDType` SCD3 and SCD6 | out of scope (SEM-SCD-3-6) |
| `ProjectsFrom`, `DerivedFact` | no matrix row asks for them |
| `PipelineArtifact` | pipeline runs are outside the shop |
| `BridgeSemantics(SUPERSESSION)` | no matrix row asks for it |
| `Provenance` | §2.4 defines it, but the runtime has no such annotation. `DeliveryEvent.loaded_at` holds the load time as plain data |

<!-- END GENERATED -->

## Relations

The types are those of DuckDB. Money is `DECIMAL(12,2)` in the tables and `Real`
in the model, because the model has no decimal type. Which columns can be NULL,
and what NULL means there, is in the [data contract](dgm-benchmark-data.md#null).

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py relations -->

**`dim_customer`**

| Column | Type | Role |
|---|---|---|
| `customer_version_id` | INTEGER | version key |
| `customer_id` | VARCHAR | key |
| `name` | VARCHAR |  |
| `region` | VARCHAR |  |
| `segment` | VARCHAR |  |
| `birth_year` | INTEGER |  |
| `valid_from` | TIMESTAMP |  |
| `valid_to` | TIMESTAMP |  |
| `is_current` | BOOLEAN | derived: valid_to IS NULL |

**`dim_product`**

| Column | Type | Role |
|---|---|---|
| `product_id` | VARCHAR | key |
| `name` | VARCHAR |  |
| `brand` | VARCHAR |  |
| `category_id` | VARCHAR | → dim_category.category_id |

**`dim_category`**

| Column | Type | Role |
|---|---|---|
| `category_id` | VARCHAR | key |
| `name` | VARCHAR |  |
| `parent_id` | VARCHAR | → dim_category.category_id |

**`dim_date`**

| Column | Type | Role |
|---|---|---|
| `date_id` | DATE | key |
| `month` | VARCHAR |  |
| `quarter` | VARCHAR |  |
| `year` | INTEGER |  |

**`dim_carrier`**

| Column | Type | Role |
|---|---|---|
| `carrier_id` | VARCHAR | key |
| `name` | VARCHAR |  |

**`dim_warehouse`**

| Column | Type | Role |
|---|---|---|
| `warehouse_id` | VARCHAR | key |
| `name` | VARCHAR |  |
| `country` | VARCHAR |  |
| `backup_id` | VARCHAR | → dim_warehouse.warehouse_id |

**`dim_supplier`**

| Column | Type | Role |
|---|---|---|
| `supplier_id` | VARCHAR | key |
| `name` | VARCHAR |  |

**`dim_campaign`**

| Column | Type | Role |
|---|---|---|
| `campaign_id` | VARCHAR | key |
| `name` | VARCHAR |  |
| `channel` | VARCHAR |  |

**`fact_order_line`**

| Column | Type | Role |
|---|---|---|
| `order_line_id` | VARCHAR | key |
| `order_number` | VARCHAR |  |
| `customer_id` | VARCHAR | → dim_customer.customer_id |
| `product_id` | VARCHAR | → dim_product.product_id |
| `ordered_on` | DATE | → dim_date.date_id |
| `promised_on` | DATE | → dim_date.date_id |
| `ordered_at` | TIMESTAMP |  |
| `quantity` | INTEGER |  |
| `unit_price` | DECIMAL(12,2) |  |
| `revenue` | DECIMAL(12,2) |  |

**`fact_shipment_line`**

| Column | Type | Role |
|---|---|---|
| `shipment_line_id` | VARCHAR | key |
| `order_line_id` | VARCHAR | → fact_order_line.order_line_id |
| `warehouse_id` | VARCHAR | → dim_warehouse.warehouse_id |
| `carrier_id` | VARCHAR | → dim_carrier.carrier_id |
| `shipped_on` | DATE | → dim_date.date_id |
| `shipped_at` | TIMESTAMP |  |
| `due_at` | TIMESTAMP |  |
| `delivered_at` | TIMESTAMP |  |
| `quantity` | INTEGER |  |
| `freight_cost` | DECIMAL(12,2) |  |

**`fact_return_line`**

| Column | Type | Role |
|---|---|---|
| `return_line_id` | VARCHAR | key |
| `order_line_id` | VARCHAR | → fact_order_line.order_line_id |
| `customer_version_id` | INTEGER | → dim_customer.customer_version_id |
| `product_id` | VARCHAR | → dim_product.product_id |
| `returned_on` | DATE | → dim_date.date_id |
| `returned_at` | TIMESTAMP |  |
| `quantity` | INTEGER |  |
| `refund` | DECIMAL(12,2) |  |
| `reason` | VARCHAR |  |

**`fact_delivery_event`**

| Column | Type | Role |
|---|---|---|
| `event_id` | VARCHAR | key |
| `shipment_line_id` | VARCHAR | → fact_shipment_line.shipment_line_id |
| `next_event_id` | VARCHAR | → fact_delivery_event.event_id |
| `carrier_id` | VARCHAR | → dim_carrier.carrier_id |
| `status` | VARCHAR |  |
| `on_time` | BOOLEAN |  |
| `occurred_at` | TIMESTAMP |  |
| `loaded_at` | TIMESTAMP |  |

**`fact_inventory_snapshot`**

| Column | Type | Role |
|---|---|---|
| `snapshot_date` | DATE | key → dim_date.date_id |
| `warehouse_id` | VARCHAR | key → dim_warehouse.warehouse_id |
| `product_id` | VARCHAR | key → dim_product.product_id |
| `on_hand` | INTEGER |  |
| `network_on_order` | INTEGER |  |

**`bridge_product_supplier`**

| Column | Type | Role |
|---|---|---|
| `product_id` | VARCHAR | → dim_product.product_id |
| `supplier_id` | VARCHAR | → dim_supplier.supplier_id |
| `valid_from` | TIMESTAMP |  |
| `valid_to` | TIMESTAMP |  |

**`bridge_order_campaign`**

| Column | Type | Role |
|---|---|---|
| `order_line_id` | VARCHAR | → fact_order_line.order_line_id |
| `campaign_id` | VARCHAR | → dim_campaign.campaign_id |
| `weight` | DOUBLE |  |

**`bridge_warehouse_route`**

| Column | Type | Role |
|---|---|---|
| `from_id` | VARCHAR | → dim_warehouse.warehouse_id |
| `to_id` | VARCHAR | → dim_warehouse.warehouse_id |
| `hours` | DOUBLE |  |

**`bridge_event_cause`**

| Column | Type | Role |
|---|---|---|
| `cause_id` | VARCHAR | → fact_delivery_event.event_id |
| `effect_id` | VARCHAR | → fact_delivery_event.event_id |

<!-- END GENERATED -->

## Use by the matrix

A test checks that every evaluated row of the SEM and DIS tracks is here, and
that every type and edge type is needed by at least one row.

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py coverage -->

| Type or edge type | Matrix rows that need it |
|---|---|
| `Customer` | SEM-INVARIANTS, SEM-SCHEMA, SEM-FANOUT, SEM-ADDITIVITY, SEM-SCD, SEM-VALIDITY, SEM-DELTA, SEM-DRILL-ACROSS, SEM-PATHPRED, SEM-BANDS, SEM-RANKING, SEM-ALGEBRA, DIS-ANCHORS, DIS-VOCABULARY, DIS-ENUMERATION, DIS-ADDITIVITY, DIS-RUN-QUESTION, DIS-SWEEP |
| `Product` | SEM-AGGREGATE, SEM-CLOSING-VALUE, SEM-VALIDITY, SEM-ORDERING, SEM-DRILL-ACROSS, SEM-REPEAT, SEM-GRAPH-ALGORITHM, DIS-ANCHORS, DIS-VOCABULARY, DIS-ENUMERATION, DIS-ADDITIVITY, DIS-RUN-QUESTION |
| `Category` | SEM-REPEAT, SEM-GRAPH-ALGORITHM, DIS-ENUMERATION, DIS-RULES |
| `Date` | SEM-AGGREGATE, SEM-TIME-WINDOW, SEM-DRILL-ACROSS, SEM-RANKING, DIS-ANCHORS, DIS-ENUMERATION |
| `Carrier` | SEM-DRILL-ACROSS, SEM-PROMOTE, DIS-ANCHORS, DIS-ADDITIVITY, DIS-RUN-QUESTION, DIS-EXPLORE, DIS-SWEEP, DIS-RELATED |
| `Warehouse` | SEM-ADDITIVITY, SEM-CLOSING-VALUE, SEM-REPEAT, SEM-STRATEGY, SEM-PROMOTE |
| `Supplier` | SEM-VALIDITY, SEM-ORDERING, SEM-GRAPH-ALGORITHM, DIS-ANCHORS, DIS-ADDITIVITY |
| `Campaign` | SEM-ALLOCATION |
| `OrderLine` | SEM-SCHEMA, SEM-AGGREGATE, SEM-FANOUT, SEM-ADDITIVITY, SEM-ALLOCATION, SEM-SCD, SEM-VALIDITY, SEM-TIME-WINDOW, SEM-DRILL-ACROSS, SEM-PATHPRED, SEM-NULL, SEM-REPEAT, SEM-STRATEGY, SEM-BANDS, SEM-RANKING, SEM-ALGEBRA, DIS-ANCHORS, DIS-VOCABULARY, DIS-ENUMERATION, DIS-ADDITIVITY, DIS-RUN-QUESTION, DIS-RULES, DIS-SWEEP |
| `ShipmentLine` | SEM-FANOUT, SEM-ORDERING, SEM-DRILL-ACROSS, SEM-NULL, SEM-TEMPORAL-MODE, SEM-MONITOR, SEM-STRATEGY, SEM-PROMOTE, DIS-RUN-QUESTION, DIS-EXPLORE, DIS-SWEEP, DIS-RELATED |
| `ReturnLine` | SEM-SCD, SEM-DRILL-ACROSS, SEM-PATHPRED, SEM-ALGEBRA, DIS-ADDITIVITY, DIS-RUN-QUESTION |
| `DeliveryEvent` | SEM-INVARIANTS, SEM-ORDERING, SEM-DRILL-ACROSS, SEM-TEMPORAL-MODE, SEM-MONITOR, SEM-SIGNATURE, DIS-ADDITIVITY |
| `InventorySnapshot` | SEM-AGGREGATE, SEM-ADDITIVITY, SEM-CLOSING-VALUE, DIS-ENUMERATION, DIS-ADDITIVITY, DIS-RULES |
| `placed` | SEM-SCHEMA, SEM-FANOUT, SEM-SCD, SEM-VALIDITY, SEM-DRILL-ACROSS, SEM-PATHPRED, SEM-BANDS, SEM-RANKING, SEM-ALGEBRA, DIS-VOCABULARY, DIS-ENUMERATION, DIS-ADDITIVITY, DIS-RUN-QUESTION, DIS-SWEEP |
| `returned` | SEM-SCD, SEM-DRILL-ACROSS, SEM-PATHPRED, SEM-ALGEBRA, DIS-ADDITIVITY |
| `ordered_in` | SEM-AGGREGATE, SEM-DRILL-ACROSS, SEM-REPEAT, DIS-ENUMERATION, DIS-ADDITIVITY, DIS-RUN-QUESTION |
| `returned_in` | SEM-DRILL-ACROSS, DIS-RUN-QUESTION |
| `held_in` | SEM-CLOSING-VALUE, DIS-ADDITIVITY |
| `stocks` | SEM-ADDITIVITY, SEM-CLOSING-VALUE |
| `ships` | SEM-PROMOTE |
| `carries` | SEM-DRILL-ACROSS, SEM-PROMOTE, DIS-RUN-QUESTION, DIS-EXPLORE, DIS-SWEEP, DIS-RELATED |
| `reports` | SEM-DRILL-ACROSS, DIS-ADDITIVITY |
| `ordered_on` | SEM-TIME-WINDOW, SEM-DRILL-ACROSS, SEM-RANKING, DIS-ANCHORS |
| `promised_on` | DIS-ANCHORS |
| `shipped_on` | SEM-DRILL-ACROSS |
| `returned_on` | SEM-DRILL-ACROSS |
| `counted_on` | SEM-AGGREGATE, DIS-ENUMERATION |
| `classified_in` | SEM-REPEAT, DIS-ENUMERATION |
| `child_of` | SEM-REPEAT, SEM-GRAPH-ALGORITHM, DIS-RULES |
| `supplied_by` | SEM-VALIDITY, SEM-ORDERING, SEM-GRAPH-ALGORITHM, DIS-ADDITIVITY |
| `attributed_to` | SEM-ALLOCATION |
| `backed_up_by` | SEM-REPEAT |
| `route_to` | SEM-STRATEGY, SEM-PROMOTE |
| `fulfilled_by` | SEM-FANOUT, SEM-NULL, SEM-STRATEGY, DIS-RUN-QUESTION |
| `returned_as` | SEM-ALGEBRA |
| `tracked_by` | SEM-ORDERING, SEM-TEMPORAL-MODE, SEM-MONITOR |
| `followed_by` | SEM-ORDERING, SEM-TEMPORAL-MODE, SEM-MONITOR, SEM-SIGNATURE |
| `caused` | SEM-INVARIANTS, SEM-SIGNATURE |

<!-- END GENERATED -->

### Variants

Some situations ask what happens under another declaration. Each variant changes
one thing in this model, and its data never enters the reference dataset.

<!-- BEGIN GENERATED: tests/dgm_ab/model_page.py variants -->

| Situation | What the variant changes |
|---|---|
| SEM-SCD: AS_WAS over a durable key without an event time | `OrderLine` declared without its event time |
| SEM-REPEAT: the hierarchy as it stood at τ | `child_of` held in a dated table instead of a column |
| DIS-ANCHORS: a type nothing connects to the others | one more dimension without any edge |
| DIS-VOCABULARY: a model without edges: vocabularies, and no anchor set | the same types without any edge type |
| DIS-ENUMERATION: a bounded domain listed whole, with `complete = true` | `Product` and `Category` without properties |

<!-- END GENERATED -->

## What the runtime imposed

Two choices follow from the runtime, not from the specification:

- **The parent of a category and the backup of a warehouse are columns.** The
  runtime repeats a hop only when the relationship is a column of the table. A
  relationship held in a table of its own takes two hops, and a repeated pattern
  of two hops is refused. `route_to` is held in its own table, so the cases that
  need it are declared gaps.
- **Validity columns are named `valid_from`, `valid_to` and `is_current`.** The
  model can name them freely, but the planner reads these names.
