"""Tiny in-memory stand-in for the supabase-py query builder, covering only
the calls flows.py / mls.py make. Upsert merges columns like PostgREST does."""
from datetime import datetime

PKS = {
    "properties": ("radar_id",),
    "processed_radar_ids": ("radar_id",),
    "processed_pending_radar_ids": ("radar_id",),
    "mls_listings": ("radar_id", "listing_key"),
    "webhook_events": ("id",),
}


class Result:
    def __init__(self, data):
        self.data = data


class Query:
    def __init__(self, db, table):
        self.db, self.table, self.filters, self.op, self.payload = db, table, [], "select", None
        self.rng = None

    # --- verbs
    def select(self, cols="*"):
        self.op = "select"; return self
    def upsert(self, data):
        self.op, self.payload = "upsert", data; return self
    def insert(self, data):
        self.op, self.payload = "insert", data; return self
    def update(self, data):
        self.op, self.payload = "update", data; return self
    def delete(self):
        self.op = "delete"; return self

    # --- filters
    def eq(self, c, v):
        self.filters.append(lambda r: r.get(c) == v); return self
    def in_(self, c, vs):
        self.filters.append(lambda r: r.get(c) in vs); return self
    def is_(self, c, v):
        assert v == "null"
        self.filters.append(lambda r: r.get(c) is None); return self
    def lt(self, c, v):
        self.filters.append(lambda r: r.get(c) is not None and str(r.get(c)) < str(v)); return self
    def gte(self, c, v):
        self.filters.append(lambda r: r.get(c) is not None and str(r.get(c)) >= str(v)); return self
    def order(self, c):
        return self
    def range(self, a, b):
        self.rng = (a, b); return self

    def _match(self):
        return [r for r in self.db.tables[self.table].values() if all(f(r) for f in self.filters)]

    def execute(self):
        t = self.db.tables[self.table]
        pk = PKS[self.table]
        if self.op == "select":
            rows = [dict(r) for r in self._match()]
            if self.rng:
                rows = rows[self.rng[0]: self.rng[1] + 1]
            return Result(rows)
        if self.op in ("upsert", "insert"):
            items = self.payload if isinstance(self.payload, list) else [self.payload]
            for it in items:
                it = dict(it)
                if self.table == "webhook_events":
                    self.db.seq += 1
                    it.setdefault("id", self.db.seq)
                    it.setdefault("received_at", datetime.utcnow().isoformat())
                key = tuple(it[k] for k in pk)
                if key in t:
                    t[key].update(it)
                else:
                    if self.table == "properties":
                        it.setdefault("created_at", datetime.utcnow().isoformat())
                    t[key] = it
            return Result(items)
        if self.op == "update":
            rows = self._match()
            for r in rows:
                r.update(self.payload)
            return Result(rows)
        if self.op == "delete":
            rows = self._match()
            for r in rows:
                del t[tuple(r[k] for k in pk)]
            return Result(rows)


class FakeSupabase:
    def __init__(self):
        self.tables = {name: {} for name in PKS}
        self.seq = 0

    def table(self, name):
        return Query(self, name)

    def row(self, radar_id):
        return self.tables["properties"].get((radar_id,))


class FakePR:
    """Counts paid calls. transfers[radar_id] = list of PropertyRadar transactions."""
    def __init__(self, transfers=None, specs=None):
        import propertyradar
        self.top_two_transfers = propertyradar.top_two_transfers
        self.transfers = transfers or {}
        self.specs = specs or {}
        self.calls = []

    def fetch_transactions(self, radar_id):
        self.calls.append(("transactions", radar_id))
        return self.transfers.get(radar_id, [])

    def fetch_property_specs(self, radar_id):
        self.calls.append(("specs", radar_id))
        return self.specs.get(radar_id, {"property_type": "SFR", "apn": "157-791-64-00", "pool": "No",
                                         "lot_sqft": 6000.0, "garage": 2.0, "stories": 1.0})


def deed(date, amount, grantor="SELLER", grantee="BUYER"):
    return {"DocTypeUI": "Grant Deed", "Purpose": "", "Amount": amount, "RecDate": date,
            "Grantor": grantor, "Grantee": grantee}


class FakeMLS:
    configured = True

    def __init__(self, by_apn):
        self.by_apn = by_apn

    def listings_for_apn(self, apn):
        return self.by_apn.get(apn, [])
