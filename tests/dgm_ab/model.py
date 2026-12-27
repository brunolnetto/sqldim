"""The reference model of DGM-AB: an online shop and its fulfilment (AB-02, #202).

The model is data, in three parts that a test compares with each other:

* :data:`TABLES`: the logical schema of every relation, column by column;
* :func:`build_model`: the declared DGM model (§2.6) over those relations;
* :data:`WHY` and :data:`EXERCISES`: the reason for each type, and the rows of
  the capability matrix that need it.  A type no row needs is not in the model.

It holds no rows.  ``contract.py`` says what the rows must satisfy and
``edge_data.py`` has a small shop (AB-03, #203); the dataset is AB-04 (#204).
"""

from __future__ import annotations

from dataclasses import dataclass

from sqldim.core.query.dgm.annotations import (
    RAGGED,
    TIME,
    Additivity,
    AdditivityKind,
    BridgeSemantics,
    BridgeSemanticsKind,
    Conformed,
    Degenerate,
    FactlessFact,
    Grain,
    GrainKind,
    Hierarchy,
    MedallionLayer,
    MedallionLayerKind,
    RolePlaying,
    SCDKind,
    SCDType,
    SchemaAnnotation,
    WeightConstraint,
    WeightConstraintKind,
)
from sqldim.core.query.dgm.model import (
    ANNOTATION_KINDS,
    DGMModel,
    EdgeKind,
    EdgeMapping,
    EdgeType,
    ForeignKey,
    Holder,
    NodeKind,
    NodeTable,
    NodeType,
    PropType,
    Reference,
    RelationTable,
)

# --------------------------------------------------------------------------
# Logical schema
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    role: str = ""
    """``key``, ``version key``, ``→ relation.column`` for a reference."""


def _t(*columns: str) -> tuple[Column, ...]:
    """Columns from ``name TYPE [role]`` lines."""
    return tuple(Column(*c.split(" ", 2)) for c in columns)


TABLES: dict[str, tuple[Column, ...]] = {
    "dim_customer": _t(
        "customer_version_id INTEGER version key",
        "customer_id VARCHAR key",
        "name VARCHAR",
        "region VARCHAR",
        "segment VARCHAR",
        "birth_year INTEGER",
        "valid_from TIMESTAMP",
        "valid_to TIMESTAMP",
        "is_current BOOLEAN derived: valid_to IS NULL",
    ),
    "dim_product": _t(
        "product_id VARCHAR key",
        "name VARCHAR",
        "brand VARCHAR",
        "category_id VARCHAR → dim_category.category_id",
    ),
    "dim_category": _t(
        "category_id VARCHAR key",
        "name VARCHAR",
        "parent_id VARCHAR → dim_category.category_id",
    ),
    "dim_date": _t(
        "date_id DATE key",
        "month VARCHAR",
        "quarter VARCHAR",
        "year INTEGER",
    ),
    "dim_carrier": _t("carrier_id VARCHAR key", "name VARCHAR"),
    "dim_warehouse": _t(
        "warehouse_id VARCHAR key",
        "name VARCHAR",
        "country VARCHAR",
        "backup_id VARCHAR → dim_warehouse.warehouse_id",
    ),
    "dim_supplier": _t("supplier_id VARCHAR key", "name VARCHAR"),
    "dim_campaign": _t("campaign_id VARCHAR key", "name VARCHAR", "channel VARCHAR"),
    "fact_order_line": _t(
        "order_line_id VARCHAR key",
        "order_number VARCHAR",
        "customer_id VARCHAR → dim_customer.customer_id",
        "product_id VARCHAR → dim_product.product_id",
        "ordered_on DATE → dim_date.date_id",
        "promised_on DATE → dim_date.date_id",
        "ordered_at TIMESTAMP",
        "quantity INTEGER",
        "unit_price DECIMAL(12,2)",
        "revenue DECIMAL(12,2)",
    ),
    "fact_shipment_line": _t(
        "shipment_line_id VARCHAR key",
        "order_line_id VARCHAR → fact_order_line.order_line_id",
        "warehouse_id VARCHAR → dim_warehouse.warehouse_id",
        "carrier_id VARCHAR → dim_carrier.carrier_id",
        "shipped_on DATE → dim_date.date_id",
        "shipped_at TIMESTAMP",
        "due_at TIMESTAMP",
        "delivered_at TIMESTAMP",
        "quantity INTEGER",
        "freight_cost DECIMAL(12,2)",
    ),
    "fact_return_line": _t(
        "return_line_id VARCHAR key",
        "order_line_id VARCHAR → fact_order_line.order_line_id",
        "customer_version_id INTEGER → dim_customer.customer_version_id",
        "product_id VARCHAR → dim_product.product_id",
        "returned_on DATE → dim_date.date_id",
        "returned_at TIMESTAMP",
        "quantity INTEGER",
        "refund DECIMAL(12,2)",
        "reason VARCHAR",
    ),
    "fact_delivery_event": _t(
        "event_id VARCHAR key",
        "shipment_line_id VARCHAR → fact_shipment_line.shipment_line_id",
        "next_event_id VARCHAR → fact_delivery_event.event_id",
        "carrier_id VARCHAR → dim_carrier.carrier_id",
        "status VARCHAR",
        "on_time BOOLEAN",
        "occurred_at TIMESTAMP",
        "loaded_at TIMESTAMP",
    ),
    "fact_inventory_snapshot": _t(
        "snapshot_date DATE key → dim_date.date_id",
        "warehouse_id VARCHAR key → dim_warehouse.warehouse_id",
        "product_id VARCHAR key → dim_product.product_id",
        "on_hand INTEGER",
        "network_on_order INTEGER",
    ),
    "bridge_product_supplier": _t(
        "product_id VARCHAR → dim_product.product_id",
        "supplier_id VARCHAR → dim_supplier.supplier_id",
        "valid_from TIMESTAMP",
        "valid_to TIMESTAMP",
    ),
    "bridge_order_campaign": _t(
        "order_line_id VARCHAR → fact_order_line.order_line_id",
        "campaign_id VARCHAR → dim_campaign.campaign_id",
        "weight DOUBLE",
    ),
    "bridge_warehouse_route": _t(
        "from_id VARCHAR → dim_warehouse.warehouse_id",
        "to_id VARCHAR → dim_warehouse.warehouse_id",
        "hours DOUBLE",
    ),
    "bridge_event_cause": _t(
        "cause_id VARCHAR → fact_delivery_event.event_id",
        "effect_id VARCHAR → fact_delivery_event.event_id",
    ),
}


def ddl() -> list[str]:
    """``CREATE TABLE`` statements for DuckDB, in the order of :data:`TABLES`."""
    return [
        f"CREATE TABLE {name} ({', '.join(f'{c.name} {c.type}' for c in cols)})"
        for name, cols in TABLES.items()
    ]


# --------------------------------------------------------------------------
# The declared model
# --------------------------------------------------------------------------

_KS = {
    "VARCHAR": PropType("String"),
    "INTEGER": PropType("Integer"),
    "DOUBLE": PropType("Real"),
    "DECIMAL(12,2)": PropType("Real"),
    "BOOLEAN": PropType("Boolean"),
    "DATE": PropType("Date"),
    "TIMESTAMP": PropType("Timestamp"),
}
STATUSES = ("PICKED_UP", "IN_TRANSIT", "EXCEPTION", "DELIVERED")
_ENUMS = {("fact_delivery_event", "status"): PropType.enum(*STATUSES)}


def _node(
    name: str,
    kind: NodeKind,
    relation: str,
    key: str,
    props: str,
    *,
    event_time: str | None = None,
    versioned: bool = False,
) -> NodeType:
    types = {c.name: c.type for c in TABLES[relation]}
    keys = props.split()
    table = NodeTable(
        relation,
        tuple(key.split()),
        {k: k for k in keys},
        version_key="customer_version_id" if versioned else None,
        effective_from="valid_from" if versioned else None,
        effective_to="valid_to" if versioned else None,
        event_time=event_time,
    )
    signature = {k: _ENUMS.get((relation, k), _KS[types[k]]) for k in keys}
    return NodeType(name, kind, signature, table)


_D, _F = NodeKind.DIM, NodeKind.FACT

NODES: tuple[NodeType, ...] = (
    _node("Customer", _D, "dim_customer", "customer_id",
          "name region segment birth_year", versioned=True),
    _node("Product", _D, "dim_product", "product_id", "name brand"),
    _node("Category", _D, "dim_category", "category_id", "name"),
    _node("Date", _D, "dim_date", "date_id", "month quarter year"),
    _node("Carrier", _D, "dim_carrier", "carrier_id", "name"),
    _node("Warehouse", _D, "dim_warehouse", "warehouse_id", "name country"),
    _node("Supplier", _D, "dim_supplier", "supplier_id", "name"),
    _node("Campaign", _D, "dim_campaign", "campaign_id", "name channel"),
    _node("OrderLine", _F, "fact_order_line", "order_line_id",
          "order_number ordered_at quantity unit_price revenue",
          event_time="ordered_at"),
    _node("ShipmentLine", _F, "fact_shipment_line", "shipment_line_id",
          "shipped_at due_at delivered_at quantity freight_cost",
          event_time="shipped_at"),
    _node("ReturnLine", _F, "fact_return_line", "return_line_id",
          "returned_at quantity refund reason", event_time="returned_at"),
    _node("DeliveryEvent", _F, "fact_delivery_event", "event_id",
          "status on_time occurred_at loaded_at", event_time="occurred_at"),
    _node("InventorySnapshot", _F, "fact_inventory_snapshot",
          "snapshot_date warehouse_id product_id",
          "snapshot_date on_hand network_on_order", event_time="snapshot_date"),
)  # fmt: skip


def _verb(
    dim: str, label: str, fact: str, column: str, ref: Reference = Reference.ENTITY_KEY,
    words: tuple[str, ...] = (),
) -> EdgeType:  # fmt: skip
    mapping = ForeignKey(Holder.TARGET, (column,), ref)
    return EdgeType(dim, fact, label, EdgeKind.VERB, mapping=mapping, words=words)


def _bridge(
    source: str,
    label: str,
    target: str,
    mapping: EdgeMapping,
    *,
    weighted: bool = False,
    validity: bool = False,
) -> EdgeType:
    table = isinstance(mapping, RelationTable)
    props = {"weight": PropType("Real")} if weighted else {}
    return EdgeType(source, target, label, EdgeKind.BRIDGE, props, weighted,
                    validity, table, mapping)  # fmt: skip


def _fk(holder: Holder, column: str) -> ForeignKey:
    return ForeignKey(holder, (column,), Reference.ENTITY_KEY)


def _table(relation: str, source: str, target: str, **more: object) -> RelationTable:
    return RelationTable(relation, (source,), (target,), Reference.ENTITY_KEY, **more)  # type: ignore[arg-type]


EDGES: tuple[EdgeType, ...] = (
    _verb("Customer", "placed", "OrderLine", "customer_id"),
    _verb("Customer", "returned", "ReturnLine", "customer_version_id",
          Reference.VERSION_KEY),
    _verb("Product", "ordered_in", "OrderLine", "product_id"),
    _verb("Product", "returned_in", "ReturnLine", "product_id"),
    _verb("Product", "held_in", "InventorySnapshot", "product_id"),
    _verb("Warehouse", "stocks", "InventorySnapshot", "warehouse_id"),
    _verb("Warehouse", "ships", "ShipmentLine", "warehouse_id"),
    _verb("Carrier", "carries", "ShipmentLine", "carrier_id"),
    _verb("Carrier", "reports", "DeliveryEvent", "carrier_id", words=("scan",)),
    _verb("Date", "ordered_on", "OrderLine", "ordered_on"),
    _verb("Date", "promised_on", "OrderLine", "promised_on"),
    _verb("Date", "shipped_on", "ShipmentLine", "shipped_on"),
    _verb("Date", "returned_on", "ReturnLine", "returned_on"),
    _verb("Date", "counted_on", "InventorySnapshot", "snapshot_date"),
    _bridge("Product", "classified_in", "Category",
            _fk(Holder.SOURCE, "category_id")),
    _bridge("Category", "child_of", "Category",
            _fk(Holder.SOURCE, "parent_id")),
    _bridge("Product", "supplied_by", "Supplier",
            _table("bridge_product_supplier", "product_id", "supplier_id",
                   valid_from="valid_from", valid_to="valid_to"), validity=True),
    _bridge("OrderLine", "attributed_to", "Campaign",
            _table("bridge_order_campaign", "order_line_id", "campaign_id",
                   props={"weight": "weight"}), weighted=True),
    _bridge("Warehouse", "backed_up_by", "Warehouse",
            _fk(Holder.SOURCE, "backup_id")),
    _bridge("Warehouse", "route_to", "Warehouse",
            _table("bridge_warehouse_route", "from_id", "to_id",
                   props={"weight": "hours"}), weighted=True),
    _bridge("OrderLine", "fulfilled_by", "ShipmentLine",
            _fk(Holder.TARGET, "order_line_id")),
    _bridge("OrderLine", "returned_as", "ReturnLine",
            _fk(Holder.TARGET, "order_line_id")),
    _bridge("ShipmentLine", "tracked_by", "DeliveryEvent",
            _fk(Holder.TARGET, "shipment_line_id")),
    _bridge("DeliveryEvent", "followed_by", "DeliveryEvent",
            _fk(Holder.SOURCE, "next_event_id")),
    _bridge("DeliveryEvent", "caused", "DeliveryEvent",
            _table("bridge_event_cause", "cause_id", "effect_id")),
)  # fmt: skip


def _additivity() -> list[SchemaAnnotation]:
    kinds = {
        AdditivityKind.ADDITIVE: (
            ("OrderLine", "quantity"),
            ("OrderLine", "revenue"),
            ("ShipmentLine", "quantity"),
            ("ShipmentLine", "freight_cost"),
            ("ReturnLine", "quantity"),
            ("ReturnLine", "refund"),
        ),
        AdditivityKind.NON_ADDITIVE: (("OrderLine", "unit_price"),),
    }
    out: list[SchemaAnnotation] = [
        Additivity(f, k, kind) for kind, of in kinds.items() for f, k in of
    ]
    semi, stock = AdditivityKind.SEMI_ADDITIVE, "InventorySnapshot"
    out.append(Additivity(stock, "on_hand", semi, frozenset({TIME})))
    over = frozenset({TIME, "Warehouse"})
    return [*out, Additivity(stock, "network_on_order", semi, over)]


_SEMANTICS = {
    BridgeSemanticsKind.STRUCTURAL: (
        "classified_in", "child_of", "supplied_by", "attributed_to",
        "backed_up_by", "route_to",
    ),
    BridgeSemanticsKind.TEMPORAL: (
        "fulfilled_by", "returned_as", "tracked_by", "followed_by",
    ),
    BridgeSemanticsKind.CAUSAL: ("caused",),
}  # fmt: skip

SIGMA: tuple[SchemaAnnotation, ...] = (
    Grain("OrderLine", GrainKind.EVENT),
    Grain("ShipmentLine", GrainKind.EVENT),
    Grain("ReturnLine", GrainKind.EVENT),
    Grain("DeliveryEvent", GrainKind.EVENT),
    Grain("InventorySnapshot", GrainKind.PERIOD),
    FactlessFact("DeliveryEvent"),
    *_additivity(),
    Degenerate("order_number", fact="OrderLine"),
    SCDType("Customer", SCDKind.SCD2, versioned_attrs=frozenset({"region", "segment"})),
    Conformed("Customer", frozenset({"OrderLine", "ReturnLine"})),
    Conformed("Product", frozenset({"OrderLine", "ReturnLine", "InventorySnapshot"})),
    Conformed(
        "Date",
        frozenset({"OrderLine", "ShipmentLine", "ReturnLine", "InventorySnapshot"}),
    ),
    Conformed("Warehouse", frozenset({"ShipmentLine", "InventorySnapshot"})),
    RolePlaying("Date", ["ordered_on", "promised_on"]),
    Hierarchy("Category", RAGGED),
    WeightConstraint("attributed_to", WeightConstraintKind.ALLOCATIVE),
    WeightConstraint("route_to", WeightConstraintKind.UNCONSTRAINED),
    *(BridgeSemantics(b, sem) for sem, of in _SEMANTICS.items() for b in of),
    *(
        MedallionLayer(
            n.name,
            MedallionLayerKind.BRONZE
            if n.name == "Supplier"
            else MedallionLayerKind.SILVER,
        )
        for n in NODES
    ),
)


def build_model() -> DGMModel:
    """The declared model.  Σ is complete for every kind the runtime knows."""
    return DGMModel(NODES, EDGES, SIGMA, ANNOTATION_KINDS)


# --------------------------------------------------------------------------
# Why each element is there
# --------------------------------------------------------------------------

GRAIN = {
    "OrderLine": "one product in one order",
    "ShipmentLine": "one parcel with units of one order line",
    "ReturnLine": "one return of units of one order line",
    "DeliveryEvent": "one scan of one parcel by a carrier",
    "InventorySnapshot": "one product in one warehouse at the end of one day",
}
"""What one row of each fact is."""

ENTITY = {
    "Customer": "one version of one customer",
    "Product": "one product",
    "Category": "one category, at any level",
    "Date": "one day",
    "Carrier": "one carrier",
    "Warehouse": "one warehouse",
    "Supplier": "one supplier, as its file states it (raw)",
    "Campaign": "one marketing campaign",
}
"""What one row of each dimension is."""

WHY = {
    "placed": "Who ordered. The line holds the durable key, so the version is "
    "found by the time of the order.",
    "returned": "Who returned. The line holds the version key, so the version is "
    "stored and not looked up.",
    "ordered_in": "What was ordered.",
    "returned_in": "What was returned. A return is counted by product without "
    "passing through its order.",
    "held_in": "What is in stock.",
    "stocks": "Where it is in stock.",
    "ships": "Where a parcel leaves from.",
    "carries": "Who took the parcel on.",
    "reports": "Who scanned it, which can be another carrier. The codes come from "
    "the scanning system, so Carrier is not conformed.",
    "ordered_on": "The day of the order.",
    "promised_on": "The day promised to the customer: the same Date type in a "
    "second role.",
    "shipped_on": "The day of dispatch, which lets orders and parcels be compared "
    "by month.",
    "returned_on": "The day of the return.",
    "counted_on": "The day of the count, which is the period of the snapshot.",
    "classified_in": "The category a product is filed under, at any level.",
    "child_of": "The parent of a category today. The depth is not fixed.",
    "supplied_by": "The supply contracts of a product: several suppliers, each for "
    "a period.",
    "attributed_to": "The campaigns that share the credit for a line. The weights "
    "of one line add up to 1.",
    "backed_up_by": "The warehouse that takes over when this one stops. Two "
    "warehouses can back each other up, so it has cycles.",
    "route_to": "A leg between warehouses, weighted by hours.",
    "fulfilled_by": "The parcels that carry a line. One line can be split.",
    "returned_as": "The returns of a line. One line can be returned in parts.",
    "tracked_by": "Every scan of a parcel.",
    "followed_by": "The next scan of the same parcel. It says what came after, "
    "not why.",
    "caused": "A scan that led to another, possibly of another parcel. It says "
    "why, and it must have no cycle.",
}
"""Why each relationship is an edge type; a foreign key alone is no reason."""

EXERCISES: dict[str, str] = {
    "SEM-INVARIANTS": "Customer DeliveryEvent caused",
    "SEM-SCHEMA": "OrderLine Customer placed",
    "SEM-AGGREGATE": "OrderLine InventorySnapshot Product ordered_in Date counted_on",
    "SEM-FANOUT": "OrderLine ShipmentLine fulfilled_by Customer placed",
    "SEM-ADDITIVITY": "OrderLine InventorySnapshot Warehouse stocks Customer",
    "SEM-CLOSING-VALUE": "InventorySnapshot Warehouse stocks Product held_in",
    "SEM-ALLOCATION": "OrderLine Campaign attributed_to",
    "SEM-SCD": "Customer OrderLine placed ReturnLine returned",
    "SEM-VALIDITY": "Customer Product Supplier supplied_by OrderLine placed",
    "SEM-ORDERING": "ShipmentLine DeliveryEvent tracked_by followed_by Product "
    "Supplier supplied_by",
    "SEM-TIME-WINDOW": "OrderLine Date ordered_on",
    "SEM-DELTA": "Customer",
    "SEM-DRILL-ACROSS": "Customer OrderLine ReturnLine ShipmentLine placed returned "
    "Date ordered_on shipped_on returned_on Product ordered_in returned_in "
    "Carrier carries DeliveryEvent reports",
    "SEM-PATHPRED": "Customer OrderLine placed ReturnLine returned",
    "SEM-NULL": "OrderLine ShipmentLine fulfilled_by",
    "SEM-TEMPORAL-MODE": "ShipmentLine DeliveryEvent tracked_by followed_by",
    "SEM-MONITOR": "ShipmentLine DeliveryEvent tracked_by followed_by",
    "SEM-REPEAT": "Category child_of Product classified_in OrderLine ordered_in "
    "Warehouse backed_up_by",
    "SEM-STRATEGY": "Warehouse route_to OrderLine ShipmentLine fulfilled_by",
    "SEM-PROMOTE": "Warehouse route_to ShipmentLine ships Carrier carries",
    "SEM-SIGNATURE": "DeliveryEvent followed_by caused",
    "SEM-GRAPH-ALGORITHM": "Product Supplier supplied_by Category child_of",
    "SEM-BANDS": "OrderLine Customer placed",
    "SEM-RANKING": "OrderLine Customer placed Date ordered_on",
    "SEM-ALGEBRA": "Customer OrderLine ReturnLine placed returned returned_as",
    "DIS-ANCHORS": "Customer Product OrderLine Date ordered_on promised_on Supplier "
    "Carrier",
    "DIS-VOCABULARY": "Customer OrderLine placed Product",
    "DIS-ENUMERATION": "OrderLine InventorySnapshot Date counted_on Customer placed "
    "Product ordered_in Category classified_in",
    "DIS-ADDITIVITY": "OrderLine InventorySnapshot DeliveryEvent Supplier Customer "
    "ReturnLine placed returned Product ordered_in held_in supplied_by Carrier reports",
    "DIS-RUN-QUESTION": "Customer OrderLine placed ShipmentLine fulfilled_by Carrier "
    "carries ReturnLine Product ordered_in returned_in",
    "DIS-RULES": "InventorySnapshot Category child_of OrderLine",
    "DIS-EXPLORE": "ShipmentLine Carrier carries",
    "DIS-SWEEP": "ShipmentLine Carrier carries OrderLine Customer placed",
    "DIS-RELATED": "ShipmentLine Carrier carries",
}
"""The types and edge types each evaluated row needs, by name and label."""

VARIANTS: dict[tuple[str, str], str] = {
    ("SEM-SCD", "no-event-time"): "`OrderLine` declared without its event time",
    ("SEM-REPEAT", "hierarchy-at-instant"): "`child_of` held in a dated table "
    "instead of a column",
    ("DIS-ANCHORS", "unconnected"): "one more dimension without any edge",
    ("DIS-VOCABULARY", "no-edges"): "the same types without any edge type",
    ("DIS-ENUMERATION", "exhausted"): "`Product` and `Category` without properties",
}
"""Situations that need another declaration.  Each changes one thing in this
model and never enters the reference dataset."""

NOT_EXERCISED = {
    "`Grain(ACCUMULATING)`": "no matrix row asks for it",
    "`SCDType` SCD3 and SCD6": "out of scope (SEM-SCD-3-6)",
    "`ProjectsFrom`, `DerivedFact`": "no matrix row asks for them",
    "`PipelineArtifact`": "pipeline runs are outside the shop",
    "`BridgeSemantics(SUPERSESSION)`": "no matrix row asks for it",
    "`Provenance`": "§2.4 defines it, but the runtime has no such annotation. "
    "`DeliveryEvent.loaded_at` holds the load time as plain data",
}
"""Annotations the model leaves out, with the reason."""
