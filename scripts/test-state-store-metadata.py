import base64, json, os, sys, time, urllib.error, urllib.request, uuid

# Live proof for optional StateStore row Metadata + per-row update times:
# manual puts carry metadata_base64 through the RF3 mutation journal onto
# every read surface (lookup / get-by / iterate), a rewrite without metadata
# replaces it wholesale, oversized metadata is refused, and a Feed-derived
# store's replay propagates the source record's Metadata onto its rows.
BASE_PORT = int(os.environ.get("WHITEWATER_TEST_BASE_PORT", "7071"))
ENDPOINTS = [f"http://localhost:{BASE_PORT + offset}" for offset in range(3)]
KEY = "whitewater-local-development-admin-key"

def b64(value):
    return base64.b64encode(value if isinstance(value, bytes) else value.encode()).decode()

def unb64(value):
    return base64.b64decode(value).decode()

def _retried(operation):
    def wrapped(*args, **kwargs):
        last = None
        for _ in range(60):
            try:
                return operation(*args, **kwargs)
            except urllib.error.HTTPError:
                raise
            except (ConnectionError, urllib.error.URLError, TimeoutError) as error:
                last = error
                time.sleep(0.5)
        raise last

    return wrapped

@_retried
def post(endpoint, path, body):
    for _ in range(120):
        status, result = _post_once(endpoint, path, body)
        if status == 0 or status >= 500:
            time.sleep(0.5)
            continue
        return status, result
    return status, result

def _post_once(endpoint, path, body):
    request = urllib.request.Request(endpoint + path, data=json.dumps(body).encode(), headers={"authorization": f"Bearer {KEY}", "content-type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"{}")
    except OSError:
        return 0, {}

def wcl(node, script):
    status, response = post(node, "/v1/admin/wcl", {"request_id": str(uuid.uuid4()), "script": script})
    if status != 200:
        raise AssertionError({"script": script, "response": response})
    return [result["data"] for result in response["results"]]

def mutate(node, store, key, payload, metadata=None, named=None):
    op = {"kind": "put_row", "key_base64": b64(key), "payload_base64": b64(payload)}
    if metadata is not None:
        op["metadata_base64"] = {name: b64(value) for name, value in metadata.items()}
    if named is not None:
        op["named"] = named
    status, result = post(node, "/v1/state-stores/mutate", {"store": store, "mutation_id": str(uuid.uuid4()), "op": op})
    if status != 200:
        raise AssertionError({"mutate": result})
    return result

def lookup(node, store, key):
    status, result = post(node, "/v1/state-stores/lookup", {"store": store, "key_base64": b64(key)})
    if status != 200:
        raise AssertionError({"lookup": result})
    return result

def wait_row(node, store, key, deadline=30):
    end = time.time() + deadline
    while time.time() < end:
        row = lookup(node, store, key)
        if row.get("found"):
            return row
        time.sleep(0.5)
    raise AssertionError(f"row {key} never applied in {store}")

def main():
    suffix = f"{int(time.time())}{uuid.uuid4().hex[:6]}"
    domain = f"meta{suffix}"
    store = f"{domain}.profiles"
    feed = f"{domain}.events"
    derived = f"{domain}.tail"

    wcl(ENDPOINTS[0], f"CREATE DOMAIN {domain}; DEFINE STATESTORE {store} KEYS dept; CREATE FEED {feed}; DEFINE STATESTORE {derived} FROM FEED {feed};")

    # 1. A manual put with metadata surfaces it on lookup with the write time.
    mutate(ENDPOINTS[0], store, "user-1", '{"tier":"gold"}', metadata={"trace": "t-1", "tenant": "acme"},
           named=[{"name": "dept", "values": [{"kind": "text", "value": "eng"}]}])
    row = wait_row(ENDPOINTS[1], store, "user-1")
    meta = row.get("metadata_base64")
    if meta is None or unb64(meta.get("trace", "")) != "t-1" or unb64(meta.get("tenant", "")) != "acme":
        raise AssertionError({"lookup metadata": row})
    created = row.get("created_at_ns")
    updated = row.get("updated_at_ns")
    if not created or not created.isdigit() or int(created) <= 0:
        raise AssertionError({"lookup created_at_ns": row})
    if not updated or not updated.isdigit() or int(updated) != int(created):
        raise AssertionError({"lookup updated_at_ns": row})
    if row.get("update_count") != 1:
        raise AssertionError({"lookup update_count": row})

    # 2. get-by over the named key carries the same metadata envelope.
    status, by = post(ENDPOINTS[2], "/v1/state-stores/get-by", {"store": store, "named_key": "dept", "values": [{"kind": "text", "value": "eng"}]})
    if status != 200 or len(by.get("rows", [])) != 1:
        raise AssertionError({"get-by": by})
    grow = by["rows"][0]
    if unb64(grow.get("metadata_base64", {}).get("trace", "")) != "t-1" or not grow.get("updated_at_ns", "0").isdigit() or grow.get("created_at_ns") != created or grow.get("update_count") != 1:
        raise AssertionError({"get-by row": grow})

    # 3. iterate surfaces the metadata + update time in key order.
    status, page = post(ENDPOINTS[0], "/v1/state-stores/iterate", {"store": store})
    if status != 200 or len(page.get("rows", [])) != 1:
        raise AssertionError({"iterate": page})
    irow = page["rows"][0]
    if unb64(irow.get("metadata_base64", {}).get("tenant", "")) != "acme" or int(irow.get("updated_at_ns", "0")) <= 0 or irow.get("created_at_ns") != created or irow.get("update_count") != 1:
        raise AssertionError({"iterate row": irow})

    # 4. A rewrite without metadata replaces the row wholesale.
    mutate(ENDPOINTS[0], store, "user-1", '{"tier":"platinum"}')
    deadline = time.time() + 30
    while True:
        row = lookup(ENDPOINTS[1], store, "user-1")
        if row.get("found") and unb64(row["payload_base64"]) == '{"tier":"platinum"}':
            break
        if time.time() > deadline:
            raise AssertionError({"rewrite never applied": row})
        time.sleep(0.5)
    if row.get("metadata_base64"):
        raise AssertionError({"metadata must clear on rewrite": row})
    if row.get("created_at_ns") != created or int(row.get("updated_at_ns", "0")) < int(created) or row.get("update_count") != 2:
        raise AssertionError({"rewrite must preserve created_at_ns and increment update_count": row})

    # 5. Oversized metadata is refused as a bad request, not journaled.
    status, refusal = post(
        ENDPOINTS[0],
        "/v1/state-stores/mutate",
        {
            "store": store,
            "mutation_id": str(uuid.uuid4()),
            "op": {
                "kind": "put_row",
                "key_base64": b64("user-2"),
                "payload_base64": b64("x"),
                "metadata_base64": {f"pad-{index}": b64(b"v" * 1024) for index in range(65)},
            },
        },
    )
    if status == 200:
        raise AssertionError("65-entry metadata must be refused")
    if status not in (400, 409, 413, 422):
        raise AssertionError({"oversized metadata refusal status": status, "body": refusal})

    # 6. A Feed-derived store's replay propagates the record Metadata.
    epoch = wcl(ENDPOINTS[0], f"CREATE WRITER wr{suffix} TO {feed}; OPEN WRITER SESSION wr{suffix};")[1]["session_epoch"]
    events = []
    for index in range(3):
        events.append({
            "request_id": str(uuid.uuid4()),
            "writer": f"wr{suffix}",
            "session_epoch": epoch,
            "event_time_ns": str(1_700_000_000_000_000_000 + index),
            "key_base64": b64(f"order-{index}"),
            "payload_base64": b64(f'{{"n":{index}}}'),
            "metadata_base64": {"trace": b64(f"feed-trace-{index}")},
        })
    status, _ = post(ENDPOINTS[0], "/v1/writers/append-batch", {"records": events})
    if status != 200:
        raise AssertionError("source append failed")
    end = time.time() + 45
    seen = {}
    while time.time() < end:
        post(ENDPOINTS[0], "/v1/state-stores/sync", {"store": derived})
        status, page = post(ENDPOINTS[1], "/v1/state-stores/iterate", {"store": derived})
        if status == 200:
            seen = {unb64(row["key_base64"]): row for row in page.get("rows", [])}
            if len(seen) >= 3:
                break
        time.sleep(1)
    if len(seen) < 3:
        raise AssertionError({"derived rows": list(seen)})
    for index in range(3):
        row = seen[f"order-{index}"]
        if unb64(row.get("metadata_base64", {}).get("trace", "")) != f"feed-trace-{index}":
            raise AssertionError({"feed-derived metadata missing": row})
        if int(row.get("created_at_ns", "0")) <= 0 or int(row.get("updated_at_ns", "0")) <= 0 or row.get("update_count") != 1:
            raise AssertionError({"feed-derived lifecycle fields missing": row})

    print(json.dumps({
        "status": "ok",
        "manual_metadata": "lookup/get-by/iterate carry metadata_base64 + updated_at_ns",
        "replace_semantics": "rewrite without metadata clears it",
        "oversized_refused": True,
        "feed_derived_rows": len(seen),
    }))

if __name__ == "__main__":
    main()
