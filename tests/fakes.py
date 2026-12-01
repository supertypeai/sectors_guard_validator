from types import SimpleNamespace


class FakeParams:
    def __init__(self, ops):
        self.ops = ops

    def add(self, key, value):
        self.ops.append((key, (value,), {}))
        return self


class FakeQuery:
    def __init__(self, db, table):
        self.db, self.table, self.ops = db, table, []
        self.params = FakeParams(self.ops)

    @property
    def not_(self):
        self.ops.append(("not_", (), {}))
        return self

    def __getattr__(self, name):
        def call(*args, **kwargs):
            self.ops.append((name, args, kwargs))
            return self
        return call

    def execute(self):
        self.db.calls.append((self.table, self.ops))
        if self.db.fail:
            raise RuntimeError("db down")
        first = self.ops[0][0] if self.ops else None
        if self.table == "guard_run" and first == "insert":
            return SimpleNamespace(data=[{"id": 7}], count=1)
        data = self.db.rows.get(self.table, [])
        for name, args, _ in self.ops:
            if name == "range":
                data = data[args[0]:args[1]]
        return SimpleNamespace(data=data, count=len(data))


class FakeDB:
    def __init__(self, rows=None, fail=False):
        self.calls, self.rows, self.fail = [], rows or {}, fail

    def table(self, name):
        return FakeQuery(self, name)

    def rpc(self, name, params=None):
        return FakeQuery(self, name)

    def ops_for(self, table, op):
        return [a[0] for t, ops in self.calls if t == table for (n, a, _) in ops if n == op]
