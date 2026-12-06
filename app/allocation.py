"""Plan an order allocation using stock locked by the reservation transaction."""


def plan(warehouses, demand, stock, allow_split, max_legs):
    for warehouse in warehouses:
        if all(stock.get((warehouse, sku), 0) >= qty for sku, qty in demand.items()):
            return [(warehouse, demand)]
    if not allow_split:
        return []
    remaining = dict(demand)
    legs = []
    for warehouse in warehouses:
        take = {sku: min(qty, stock.get((warehouse, sku), 0)) for sku, qty in remaining.items()}
        take = {sku: qty for sku, qty in take.items() if qty}
        if not take:
            continue
        legs.append((warehouse, take))
        for sku, qty in take.items():
            remaining[sku] -= qty
        if not any(remaining.values()):
            return legs
        if len(legs) == max_legs:
            break
    return []


async def plan_order(db, org, region, order_id):
    rules = await (await db.execute("""SELECT allow_split,max_legs,region_fallback
        FROM fulfillment.organizations WHERE id=%s FOR SHARE""", (org,))).fetchone()
    allow_split, max_legs, fallback = rules
    rows = await (await db.execute("""SELECT id,status,priority,%s=ANY(regions)
        FROM fulfillment.warehouses WHERE organization_id=%s ORDER BY id FOR SHARE""",
                                   (region, org))).fetchall()
    ranked = sorted(rows, key=lambda row: (row[2], row[0]))
    regional = [warehouse for warehouse, status, _, matches in ranked if matches and status == "active"]
    remote = [warehouse for warehouse, status, _, matches in ranked if fallback and not matches and status == "active"]
    eligible = regional + remote
    lines = await (await db.execute("""SELECT sku_id,quantity,unit_price_minor
        FROM fulfillment.order_lines WHERE organization_id=%s AND order_id=%s ORDER BY sku_id""",
                                    (org, order_id))).fetchall()
    prices = {sku: price for sku, _, price in lines}
    if not eligible:
        region_known = any(row[3] for row in rows)
        return [], prices, "no_active_warehouse" if region_known or fallback else "unsupported_region"
    locked = await (await db.execute("""SELECT i.warehouse_id,i.sku_id,i.available
        FROM fulfillment.inventory i JOIN fulfillment.order_lines l
          ON l.organization_id=i.organization_id AND l.sku_id=i.sku_id
        WHERE i.organization_id=%s AND i.warehouse_id=ANY(%s) AND l.order_id=%s
        ORDER BY i.warehouse_id,i.sku_id FOR UPDATE OF i""", (org, eligible, order_id))).fetchall()
    demand = {sku: qty for sku, qty, _ in lines}
    stock = {(warehouse, sku): available for warehouse, sku, available in locked}
    legs = plan(regional, demand, stock, allow_split, max_legs) if demand else []
    if not legs and remote and demand:
        legs = plan(eligible, demand, stock, allow_split, max_legs)
    return legs, prices, "insufficient_stock"
