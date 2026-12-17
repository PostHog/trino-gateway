"""Pooled member lifecycle across two real Gateway processes sharing one PostgreSQL instance.

Black box: every assertion is made through the HTTP protocol of two independently started Gateway
JVMs against synthetic coordinators. Nothing here starts Kubernetes, a real coordinator or a real
credential store, so this proves the Gateway's own multi-process serialization and routing, not
backend authentication or any timing property.
"""

import base64
import hashlib
import json
import selectors
import subprocess
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from protocol import finish, request, through_gateway
from gateway_fixture import local_gateways

# The pool identity is the routing group the Gateway backends are registered in.
POOL = "cell"
MEMBERS = ("m0", "m1", "m2", "m3", "m4")
POOL_CONFIG = {"enabled": True}
CREDENTIAL = [("Authorization", "Basic " + base64.b64encode(b"warehouse:disposable").decode())]
SPOOFED_PLACEMENT = [("X-Trino-Routing-Group", "unmapped-pool"),
                    ("X-Forwarded-Host", "unmapped.invalid")]


class PoolLifecycleContract(unittest.TestCase):
    OWNER = "controller-a"

    def setUp(self):
        self.admissions = {}

    def pool_api(self, gateways, token):
        def api(path, method="GET", body=None, replica=0):
            return request(
                gateways[replica] + "/gateway/v1/pools/" + POOL + path,
                method,
                json.dumps(body) if body is not None else None,
                [("Authorization", "Bearer " + token), ("Content-Type", "application/json")])
        return api

    @staticmethod
    def identity(backend):
        return {"url": f"http://127.0.0.1:{backend.server_port}",
                "nodeId": backend.state.node_id,
                "coordinatorId": backend.state.coordinator_id,
                "instanceId": backend.state.identity}

    def successful(self, response):
        self.assertEqual(response.status, 200, response.body)
        return response.json()

    def refused(self, response, code):
        self.assertIn(response.status, (409, 503), response.body)
        self.assertEqual(response.values("X-Trino-Gateway-Error"), [code], response.body)

    def configure(self, api, epoch, step, owner="controller-a", replica=0, **overrides):
        body = {"operationId": "op-configure", "stepId": step, "controllerEpoch": epoch,
                "ownerIdentity": owner, "apiMode": "POOLED", "minServing": 2, "desiredMembers": 3,
                "maxSurge": 1, "maxRepair": 1, "desiredRevision": "r-1", "tenantAdmissionEnabled": False}
        body.update(overrides)
        return api("", "PUT", body, replica=replica)

    def bootstrap(self, api, backend, epoch, operation, replica=0):
        """Registers and certifies one member, returning its ACTIVE member record."""
        member = self.identity(backend)
        registered = self.successful(api("/members", "POST", {
            "operationId": operation, "stepId": "register", "controllerEpoch": epoch, "ownerIdentity": self.OWNER,
            "instanceId": member["instanceId"], "backendName": member["instanceId"],
            "url": member["url"], "externalUrl": member["url"],
            "podUid": "pod-" + member["instanceId"], "bootId": "boot-" + member["instanceId"],
            "configRevision": "r-1"}, replica=replica))
        self.assertEqual(registered["phase"], "PREPARING")
        self.assertFalse(registered["eligible"])
        # The admission body is kept so a lost response can be resolved by resending it verbatim.
        body = self.admission(member, epoch, registered["generation"], operation)
        self.admissions[member["instanceId"]] = body
        return self.successful(api("/members/" + member["instanceId"] + "/admit", "POST", body, replica=replica))

    @staticmethod
    def admission(member, epoch, generation, operation):
        return {"operationId": operation, "stepId": "admit", "controllerEpoch": epoch,
                "ownerIdentity": PoolLifecycleContract.OWNER,
                "expectedGeneration": generation,
                "receipt": {"certificateHash": "a" * 64, "configRevision": "r-1", "authRevision": "auth-1",
                            "podUid": "pod-" + member["instanceId"], "bootId": "boot-" + member["instanceId"],
                            "nodeId": member["nodeId"], "coordinatorId": member["coordinatorId"],
                            "readyWorkers": 3,
                            "checks": ["image", "workers", "catalog-revision", "auth-revision"]}}

    def served_by(self, gateways, statement="SELECT 1", replica=0, extra=()):
        """Runs an independent statement to completion and returns the member identity that served it."""
        submitted = request(gateways[replica] + "/v1/statement", "POST", statement, CREDENTIAL + list(extra))
        self.assertEqual(submitted.status, 200, submitted.body)
        pages = finish(submitted, gateways[replica])
        for page in pages:
            self.assertEqual(page.status, 200, page.body)
            self.assertNotIn("error", page.json())
        data = [page.json()["data"] for page in pages if page.json().get("data")]
        self.assertTrue(data, "A completed statement returned no data")
        return data[-1][0][0]

    @staticmethod
    def statement_dispatches(backends):
        count = 0
        for backend in backends:
            with backend.state.lock:
                count += sum(item["method"] == "POST" and item["path"] == "/v1/statement"
                             for item in backend.state.requests)
        return count

    def test_spoofed_placement_headers_cannot_override_the_host_pool(self):
        with local_gateways(backend_names=MEMBERS[:3]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            self.successful(self.configure(api, 3, "configure"))
            for backend in backends:
                self.bootstrap(api, backend, 3, "boot-" + backend.state.identity)
            for replica in (0, 1):
                # Each independent input and the combination must be harmless. A nonexistent
                # routing group cannot pass accidentally by selecting another member of cell.
                for headers in ([("X-Trino-Routing-Group", "unmapped-pool")],
                                [("X-Forwarded-Host", "unmapped.invalid")],
                                [("X-Trino-Routing-Group", "unmapped-pool"),
                                 ("X-Forwarded-Host", "unmapped.invalid")]):
                    self.assertIn(self.served_by(gateways, replica=replica, extra=headers), MEMBERS[:3])

    def test_unknown_host_rejects_even_with_mapped_spoofed_headers(self):
        with local_gateways(backend_names=MEMBERS[:3]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            self.successful(self.configure(api, 3, "configure"))
            for backend in backends:
                self.bootstrap(api, backend, 3, "boot-" + backend.state.identity)
            for replica in (0, 1):
                self.assertIn(self.served_by(gateways, replica=replica), MEMBERS[:3])
                dispatched = self.statement_dispatches(backends)
                refused = request(gateways[replica] + "/v1/statement", "POST", "SELECT 1",
                                  CREDENTIAL + [("Host", "unmapped.invalid:8080"),
                                                ("X-Forwarded-Host", "localhost"),
                                                ("X-Trino-Routing-Group", POOL)])
                self.assertEqual(refused.status, 421, refused.body)
                self.assertEqual(self.statement_dispatches(backends), dispatched,
                                 "Unknown Host reached a coordinator")

    def test_active_registry_entries_never_supply_a_nonpooled_fallback(self):
        with local_gateways(backend_names=MEMBERS[:3]) as (gateways, backends, token):
            # local_gateways registers all backends active in cell, but does not admit them.
            registered = self.successful(request(gateways[0] + "/entity/GATEWAY_BACKEND"))
            self.assertEqual({backend["name"] for backend in registered}, set(MEMBERS[:3]))
            self.assertTrue(all(backend["active"] for backend in registered))
            for replica in (0, 1):
                dispatched = self.statement_dispatches(backends)
                rejected = request(gateways[replica] + "/v1/statement", "POST", "SELECT 1", CREDENTIAL)
                self.assertEqual(rejected.status, 503, rejected.body)
                self.assertEqual(self.statement_dispatches(backends), dispatched)
            api = self.pool_api(gateways, token)
            self.successful(self.configure(api, 3, "configure"))
            # A configured but empty pool is equally fail-closed.
            for replica in (0, 1):
                dispatched = self.statement_dispatches(backends)
                rejected = request(gateways[replica] + "/v1/statement", "POST", "SELECT 1", CREDENTIAL)
                self.assertEqual(rejected.status, 503, rejected.body)
                self.assertEqual(self.statement_dispatches(backends), dispatched)
            admitted = self.bootstrap(api, backends[0], 3, "boot-admitted")
            for replica in (0, 1):
                self.assertEqual(self.served_by(gateways, replica=replica), admitted["instanceId"])

    def test_poll_completion_does_not_wait_for_lifecycle_row_lock(self):
        database = {}
        with local_gateways(pool=POOL_CONFIG, backend_names=MEMBERS[:3], database=database) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 3
            self.successful(self.configure(api, epoch, "configure"))
            members = {backend.state.identity: self.bootstrap(api, backend, epoch, "boot-" + backend.state.identity)
                       for backend in backends}
            initial = request(gateways[0] + "/v1/statement", "POST", "SELECT 1", CREDENTIAL)
            self.assertEqual(initial.status, 200, initial.body)
            query_id = initial.json()["id"]
            backend = next(item for item in backends if query_id.endswith("_" + item.state.coordinator_id))
            member = members[backend.state.identity]
            backend.state.poll_release.clear()
            with backend.state.lock:
                backend.state.config["hold_poll"] = True
            with ThreadPoolExecutor(max_workers=1) as executor:
                pending = executor.submit(request, through_gateway(initial.json()["nextUri"], gateways[1]))
                try:
                    self.assertTrue(backend.state.poll_entered.wait(5), "Poll did not reach the coordinator")
                    # Hold the lifecycle row lock after the other process committed its admission.
                    locker = subprocess.Popen(database["psql"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                              stderr=subprocess.PIPE, text=True)
                    try:
                        locker.stdin.write("BEGIN;\nSELECT incarnation FROM transaction_backend WHERE incarnation = '" +
                                           member["incarnation"] + "' FOR NO KEY UPDATE;\n")
                        locker.stdin.flush()
                        with selectors.DefaultSelector() as ready:
                            ready.register(locker.stdout, selectors.EVENT_READ)
                            self.assertTrue(ready.select(10), "Lifecycle lock was not acquired")
                            self.assertEqual(locker.stdout.readline().strip(), member["incarnation"])
                        backend.state.poll_release.set()
                        response = pending.result(timeout=10)
                        self.assertEqual(response.status, 200, response.body)
                        self.assertEqual(self.successful(api("/members/" + backend.state.identity +
                                                             "/obligations"))["pendingRequests"], 0)
                    finally:
                        try:
                            locker.communicate("ROLLBACK;\n", timeout=10)
                        finally:
                            if locker.poll() is None:
                                locker.kill()
                                locker.wait(timeout=5)
                    for page in finish(response, gateways[0]):
                        self.assertEqual(page.status, 200, page.body)
                        self.assertNotIn("error", page.json())
                finally:
                    backend.state.poll_release.set()

    def test_forgotten_executing_query_releases_pool_drain_across_replicas(self):
        with local_gateways(pool=POOL_CONFIG, backend_names=MEMBERS[:3]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 3
            self.successful(self.configure(api, epoch, "configure"))
            members = {}
            for backend in backends:
                member = self.bootstrap(api, backend, epoch, "op-boot-" + backend.state.identity)
                members[member["instanceId"]] = member
            initial = request(gateways[0] + "/v1/statement", "POST", "SELECT 1", CREDENTIAL)
            self.assertEqual(initial.status, 200, initial.body)
            query_id = initial.json()["id"]
            backend = next(item for item in backends if query_id.endswith("_" + item.state.coordinator_id))
            name = backend.state.identity
            path = "/members/" + name
            drained = self.successful(api(path + "/drain", "POST", {
                "operationId": "op-drain", "stepId": "drain", "controllerEpoch": epoch,
                "ownerIdentity": self.OWNER, "expectedGeneration": members[name]["generation"]}, replica=1))
            self.assertEqual(drained["phase"], "DRAINING")
            continuation = through_gateway(initial.json()["nextUri"], gateways[1])
            seal_body = {
                "operationId": "op-drain", "stepId": "seal", "controllerEpoch": epoch,
                "ownerIdentity": self.OWNER, "expectedGeneration": drained["generation"]}
            backend.state.poll_release.clear()
            with backend.state.lock:
                backend.state.config["hold_poll"] = True
            with ThreadPoolExecutor(max_workers=1) as executor:
                pending = executor.submit(request, through_gateway(continuation, gateways[0]))
                try:
                    self.assertTrue(backend.state.poll_entered.wait(5), "Concurrent poll did not capture its response")
                    self.assertEqual(self.successful(api(path + "/obligations"))["pendingRequests"], 1)
                    with backend.state.lock:
                        del backend.state.queries[urlsplit(continuation).path]
                    self.assertEqual(request(continuation).status, 404)
                    self.assertEqual(self.successful(api(path + "/obligations"))["activeQueries"], 1)
                    deadline = time.monotonic() + 5
                    while self.successful(api(path + "/obligations"))["activeQueries"]:
                        self.assertLess(time.monotonic(), deadline, "Forgotten query still blocks pool drain")
                        time.sleep(0.05)
                    self.assertEqual(self.successful(api(path + "/obligations"))["pendingRequests"], 1)
                    self.assertEqual(api(path + "/seal", "POST", seal_body).status, 409)
                finally:
                    backend.state.poll_release.set()
                self.assertEqual(pending.result(timeout=10).status, 200)
            deadline = time.monotonic() + 5
            while self.successful(api(path + "/obligations"))["activeQueries"]:
                self.assertLess(time.monotonic(), deadline, "Late poll retention did not expire")
                time.sleep(0.05)
            sealed = self.successful(api(path + "/seal", "POST", seal_body, replica=0))
            self.assertEqual(sealed["phase"], "SEALED")

    def test_absence_receipt_reconciles_an_unpolled_query_across_replicas(self):
        with local_gateways(pool=POOL_CONFIG, backend_names=MEMBERS[:3]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 3
            self.successful(self.configure(api, epoch, "configure"))
            members = {}
            for backend in backends:
                member = self.bootstrap(api, backend, epoch, "op-boot-" + backend.state.identity)
                members[member["instanceId"]] = member
            initial = request(gateways[0] + "/v1/statement", "POST", "SELECT 1", CREDENTIAL)
            self.assertEqual(initial.status, 200, initial.body)
            query_id = initial.json()["id"]
            backend = next(item for item in backends if query_id.endswith("_" + item.state.coordinator_id))
            name = backend.state.identity
            path = "/members/" + name
            drained = self.successful(api(path + "/drain", "POST", {
                "operationId": "op-drain", "stepId": "drain", "controllerEpoch": epoch,
                "ownerIdentity": self.OWNER, "expectedGeneration": members[name]["generation"]}))
            candidates = self.successful(api(path + "/drain-candidates", replica=1))
            self.assertEqual(candidates, [{"queryId": query_id, "admissionCount": 1}])
            with backend.state.lock:
                del backend.state.queries[urlsplit(initial.json()["nextUri"]).path]
            receipt = {"operationId": "op-reconcile", "stepId": "absent", "controllerEpoch": epoch,
                       "ownerIdentity": self.OWNER, "expectedGeneration": drained["generation"],
                       "nodeId": backend.state.node_id, "coordinatorId": backend.state.coordinator_id,
                       "queries": candidates}
            self.assertEqual(request(gateways[0] + "/gateway/v1/pools/" + POOL + path +
                                     "/reconcile-queries", "POST", json.dumps(receipt),
                                     [("Content-Type", "application/json")]).status, 403)
            wrong_process = dict(receipt, coordinatorId="other")
            self.refused(api(path + "/reconcile-queries", "POST", wrong_process), "POOL_IDENTITY_CONFLICT")
            result = self.successful(api(path + "/reconcile-queries", "POST", receipt, replica=1))
            self.assertEqual(result, {"reconciled": 1})
            self.assertEqual(self.successful(api(path + "/reconcile-queries", "POST", receipt)), result)
            seal_body = {"operationId": "op-drain", "stepId": "seal", "controllerEpoch": epoch,
                         "ownerIdentity": self.OWNER, "expectedGeneration": drained["generation"]}
            self.assertEqual(api(path + "/seal", "POST", seal_body).status, 409)
            deadline = time.monotonic() + 5
            while self.successful(api(path + "/obligations"))["activeQueries"]:
                self.assertLess(time.monotonic(), deadline, "Reconciled query retention did not expire")
                time.sleep(0.05)
            self.assertEqual(self.successful(api(path + "/seal", "POST", seal_body))["phase"], "SEALED")

    def test_bootstrap_surge_floor_and_leader_takeover_across_replicas(self):
        with local_gateways(pool=POOL_CONFIG, backend_names=MEMBERS) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 7
            state = self.successful(self.configure(api, epoch, "configure"))
            self.assertEqual(state["apiMode"], "POOLED")
            self.assertEqual(state["controllerEpoch"], epoch)
            self.assertEqual(state["minServing"], 2)

            # Bootstrap is not deadlocked by the serving floor: three members join from both replicas.
            active = {}
            for index, backend in enumerate(backends[:3]):
                member = self.bootstrap(api, backend, epoch, "op-boot-" + backend.state.identity, replica=index % 2)
                self.assertEqual(member["phase"], "ACTIVE")
                self.assertTrue(member["eligible"])
                active[member["instanceId"]] = member
            observed = self.successful(api("", replica=1))
            self.assertEqual(observed["servingMembers"], 3)
            self.assertEqual(observed["liveMembers"], 3)

            # One surge replacement is allowed above the desired count; a second is not.
            surge = self.bootstrap(api, backends[3], epoch, "op-boot-surge", replica=1)
            self.assertEqual(surge["phase"], "ACTIVE")
            self.assertEqual(self.successful(api(""))["surgeInUse"], 1)
            over = self.identity(backends[4])
            self.refused(api("/members", "POST", {
                "operationId": "op-boot-over", "stepId": "register", "controllerEpoch": epoch, "ownerIdentity": self.OWNER,
                "instanceId": over["instanceId"], "backendName": over["instanceId"],
                "url": over["url"], "externalUrl": over["url"],
                "podUid": "pod-over", "bootId": "boot-over", "configRevision": "r-1"}), "POOL_SURGE_BUDGET")

            # A lost admission response is resolvable from the other replica by resending the body.
            first = backends[0].state.identity
            replayed = self.successful(api("/members/" + first + "/admit", "POST", self.admissions[first], replica=1))
            self.assertTrue(replayed["replayed"])
            self.assertEqual(replayed["incarnation"], active[first]["incarnation"])
            self.assertEqual(replayed["generation"], active[first]["generation"])

            # Competing planned drains cannot spend the same capacity. Four are ACTIVE and the floor is
            # two, so at most two of three concurrent drains may be granted.
            members = {member["instanceId"]: member for member in self.successful(api("/members", replica=1))}
            requested = [name for name in (backends[index].state.identity for index in range(3))]
            with ThreadPoolExecutor(max_workers=3) as executor:
                futures = [executor.submit(api, "/members/" + name + "/drain", "POST",
                                           {"operationId": "op-drain-" + name, "stepId": "drain",
                                            "controllerEpoch": epoch, "ownerIdentity": self.OWNER,
                                            "expectedGeneration": members[name]["generation"]},
                                           index % 2)
                           for index, name in enumerate(requested)]
                results = [future.result() for future in futures]
            self.assertEqual(sorted(result.status for result in results), [200, 200, 409])
            for result in results:
                if result.status == 409:
                    self.assertEqual(result.values("X-Trino-Gateway-Error"), ["POOL_SERVING_FLOOR"], result.body)
            after = self.successful(api("", replica=1))
            self.assertEqual(after["servingMembers"], 2)
            self.assertEqual(after["counts"]["DRAINING"], 2)

            # Only serving members are dispatched, and both replicas agree on that set.
            serving = {name for name, member in
                       {member["instanceId"]: member for member in self.successful(api("/members"))}.items()
                       if member["phase"] == "ACTIVE"}
            self.assertEqual(len(serving), 2)
            for replica in (0, 1):
                for _ in range(4):
                    self.assertIn(self.served_by(gateways, replica=replica), serving)

            # A new leader configures with its own step identity, and the epoch it reports is real.
            taken = self.successful(self.configure(api, epoch + 1, "configure-takeover", owner="controller-b", replica=1))
            self.assertEqual(taken["controllerEpoch"], epoch + 1)
            self.assertFalse(taken["replayed"])
            resent = self.successful(self.configure(api, epoch + 1, "configure-takeover", owner="controller-b"))
            self.assertTrue(resent["replayed"])
            self.assertEqual(resent["controllerEpoch"], epoch + 1)
            # The predecessor's epoch cannot mutate the pool any more.
            self.refused(self.configure(api, epoch, "configure-stale"), "POOL_STALE_EPOCH")
            self.assertEqual(self.successful(api("", replica=1))["controllerEpoch"], epoch + 1)

    def test_unbound_bearer_routing_keeps_transaction_ownership_across_replicas(self):
        pool = {**POOL_CONFIG, "tenantIdentitySource": "TRINO_BASIC_PRINCIPAL"}
        routing = {"orgAffinityPooledRoutingEnabled": True}
        with local_gateways(pool=pool, routing=routing, backend_names=MEMBERS[:2]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 3
            self.successful(self.configure(api, epoch, "ungated"))
            for backend in backends:
                self.bootstrap(api, backend, epoch, "boot-" + backend.state.identity)

            auth = [("Authorization", "Bearer disposable-token")]
            started = request(gateways[0] + "/v1/statement", "POST", "START TRANSACTION", auth)
            self.assertEqual(started.status, 200, started.body)
            transaction, = started.values("X-Trino-Started-Transaction-Id")
            self.assertTrue(all(page.status == 200 for page in finish(started, gateways[0])))
            transaction_header = [("X-Trino-Transaction-Id", transaction)]
            denied = request(gateways[1] + "/v1/statement", "POST", "SELECT 1",
                             [("Authorization", "Bearer different-token")] + transaction_header)
            self.assertEqual(denied.status, 403, denied.body)
            committed = request(gateways[1] + "/v1/statement", "POST", "COMMIT", auth + transaction_header)
            self.assertEqual(committed.status, 200, committed.body)
            self.assertEqual(committed.json()["id"].rsplit("_", 1)[1], started.json()["id"].rsplit("_", 1)[1])
            self.assertTrue(any(page.values("X-Trino-Clear-Transaction-Id") for page in finish(committed, gateways[1])))

            self.successful(self.configure(api, epoch, "gated", tenantAdmissionEnabled=True))
            gated = request(gateways[0] + "/v1/statement", "POST", "SELECT 1", auth)
            self.assertEqual(gated.status, 401, gated.body)

    def test_tenant_affinity_agrees_across_replicas_and_keeps_durable_pins(self):
        tenant = "tenant-42"
        pool = {**POOL_CONFIG, "tenantIdentitySource": "TRINO_BASIC_PRINCIPAL",
                "hostQualificationDomains": ["example.test"], "excludedHostLabels": ["trino"]}
        routing = {"orgAffinityPooledRoutingEnabled": True,
                   "hostnameToPool": {host: POOL for host in ("localhost", "acme.example.test", "trino.example.test")}}
        database = {}
        with local_gateways(pool=pool, routing=routing, backend_names=MEMBERS[:3], database=database) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 3
            self.successful(self.configure(api, epoch, "configure", tenantAdmissionEnabled=True))
            members = {backend.state.identity: self.bootstrap(api, backend, epoch, "boot-" + backend.state.identity)
                       for backend in backends}
            self.successful(api(f"/tenants/{tenant}/principals", "PUT", {
                "operationId": "publish-principals", "stepId": "principals", "controllerEpoch": epoch,
                "ownerIdentity": self.OWNER, "revision": "r-1", "principals": ["acme", "acme.root", "acme.analyst"]}))
            subprocess.run(database["psql"] + ["-c", """
                UPDATE pool_tenant_admission
                SET state = 'ADMITTED', admitted_revision = 'r-1', publication_id = 'fixture-publication'
                WHERE pool_id = 'cell' AND tenant = 'tenant-42'
            """], check=True)
            ranked = sorted(members, key=lambda member: hashlib.sha256(
                f"trino-pool-affinity:v1:{tenant}:{member}".encode()).digest()[:8], reverse=True)
            by_coordinator = {backend.state.coordinator_id: backend.state.identity for backend in backends}

            def credential(user, host):
                auth = base64.b64encode(f"{user}:disposable".encode()).decode()
                return [("Authorization", "Basic " + auth), ("Host", host)]

            def submit(replica, sql, headers, expected):
                response = request(gateways[replica] + "/v1/statement", "POST", sql, headers)
                self.assertEqual(response.status, 200, response.body)
                self.assertEqual(by_coordinator[response.json()["id"].rsplit("_", 1)[1]], expected)
                return response

            def wait_for_active_clusters(expected):
                deadline = time.monotonic() + 10
                while True:
                    gauges = []
                    for gateway in gateways:
                        metrics = request(gateway + "/metrics")
                        self.assertEqual(metrics.status, 200, metrics.body)
                        gauges.append([float(line.split()[-1]) for line in metrics.body.decode().splitlines()
                                       if not line.startswith("#") and "TenantAffinityActiveClusters" in line])
                    if gauges == [expected, expected]:
                        return
                    self.assertLess(time.monotonic(), deadline, gauges)
                    time.sleep(0.1)

            for replica in (0, 1):
                for user, host in (("root", "acme.example.test"), ("acme.analyst", "trino.example.test"),
                                   ("svc_" + "a" * 24, "acme.example.test")):
                    pages = finish(submit(replica, "SELECT 1", credential(user, host), ranked[0]), gateways[replica])
                    self.assertTrue(all(page.status == 200 for page in pages))

            auth = credential("root", "acme.example.test")
            started = submit(0, "START TRANSACTION", auth, ranked[0])
            transaction, = started.values("X-Trino-Started-Transaction-Id")
            self.assertTrue(all(page.status == 200 for page in finish(started, gateways[0])))
            inside = auth + [("X-Trino-Transaction-Id", transaction)]
            pending = submit(0, "SELECT 2", inside, ranked[0])
            self.successful(api("/members/" + ranked[0] + "/drain", "POST", {
                "operationId": "drain-home", "stepId": "drain", "controllerEpoch": epoch, "ownerIdentity": self.OWNER,
                "expectedGeneration": members[ranked[0]]["generation"]}, replica=1))

            independent = submit(1, "SELECT 3", auth, ranked[1])
            wait_for_active_clusters([2])
            self.assertTrue(all(page.status == 200 for page in finish(independent, gateways[1])))
            wait_for_active_clusters([1])

            continuation = request(through_gateway(pending.json()["nextUri"], gateways[1]))
            self.assertEqual(continuation.status, 200, continuation.body)
            self.assertEqual(continuation.json()["id"], pending.json()["id"])
            self.assertTrue(all(page.status == 200 for page in finish(continuation, gateways[1])))
            self.assertTrue(all(page.status == 200 for page in finish(submit(1, "COMMIT", inside, ranked[0]), gateways[1])))
            wait_for_active_clusters([])

            metrics = request(gateways[1] + "/metrics")
            self.assertEqual(metrics.status, 200, metrics.body)
            samples = [line for line in metrics.body.decode().splitlines() if not line.startswith("#")]
            for metric, expected in (("AffinityHomeHits", 3), ("AffinityUnavailablePrimarySpillovers", 1)):
                counts = [float(line.split()[-1]) for line in samples if "TransactionLifecycleStats" in line and metric in line]
                self.assertEqual(counts, [expected])
            self.assertFalse(any("TenantAffinitySpilloverStats" in line for line in samples))

    def test_transactions_and_continuations_stay_pinned_while_a_member_drains(self):
        with local_gateways(pool=POOL_CONFIG, backend_names=MEMBERS[:3]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 3
            self.successful(self.configure(api, epoch, "configure"))
            members = {}
            for index, backend in enumerate(backends):
                member = self.bootstrap(api, backend, epoch, "op-boot-" + backend.state.identity, replica=index % 2)
                members[member["instanceId"]] = member
            self.assertEqual(self.successful(api(""))["servingMembers"], 3)
            by_coordinator = {backend.state.coordinator_id: backend.state.identity for backend in backends}

            # A transaction opened through one replica binds one member.
            started = request(gateways[0] + "/v1/statement", "POST", "START TRANSACTION",
                              CREDENTIAL + SPOOFED_PLACEMENT)
            self.assertEqual(started.status, 200, started.body)
            transaction = started.values("X-Trino-Started-Transaction-Id")
            self.assertEqual(len(transaction), 1)
            for page in finish(started, gateways[0]):
                self.assertEqual(page.status, 200, page.body)
            owner = by_coordinator[started.json()["id"].rsplit("_", 1)[1]]

            # An independent statement submitted before the drain leaves a continuation behind.
            pending = request(gateways[0] + "/v1/statement", "POST", "SELECT 1",
                              CREDENTIAL + SPOOFED_PLACEMENT + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(pending.status, 200, pending.body)
            self.assertEqual(by_coordinator[pending.json()["id"].rsplit("_", 1)[1]], owner)
            continuation = pending.json()["nextUri"]

            # Draining the owner stops new independent work there without disturbing what it holds.
            drained = self.successful(api("/members/" + owner + "/drain", "POST",
                                          {"operationId": "op-drain", "stepId": "drain", "controllerEpoch": epoch,
                                           "ownerIdentity": self.OWNER,
                                           "expectedGeneration": members[owner]["generation"]}, replica=1))
            self.assertEqual(drained["phase"], "DRAINING")
            self.assertFalse(drained["eligible"])

            # The retained continuation still completes, through the other replica.
            page = request(through_gateway(continuation, gateways[1]), headers=SPOOFED_PLACEMENT)
            self.assertEqual(page.status, 200, page.body)
            self.assertEqual(page.json()["id"], pending.json()["id"])
            self.assertNotIn("error", page.json())
            for page in finish(page, gateways[1]):
                self.assertEqual(page.status, 200, page.body)
                self.assertNotIn("error", page.json())

            # A further statement inside the bound transaction stays on the draining member, from either
            # replica, while new independent work never lands there.
            for replica in (1, 0):
                inside = request(gateways[replica] + "/v1/statement", "POST", "SELECT 2",
                                 CREDENTIAL + SPOOFED_PLACEMENT + [("X-Trino-Transaction-Id", transaction[0])])
                self.assertEqual(inside.status, 200, inside.body)
                self.assertEqual(by_coordinator[inside.json()["id"].rsplit("_", 1)[1]], owner)
                for page in finish(inside, gateways[replica]):
                    self.assertEqual(page.status, 200, page.body)
                    self.assertNotIn("error", page.json())
            for replica in (0, 1):
                for _ in range(4):
                    self.assertNotEqual(self.served_by(gateways, replica=replica), owner)

            # Committing through the other replica releases the binding, and the member then seals.
            committed = request(gateways[1] + "/v1/statement", "POST", "COMMIT",
                                CREDENTIAL + SPOOFED_PLACEMENT + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(committed.status, 200, committed.body)
            pages = finish(committed, gateways[1])
            self.assertTrue(any(page.values("X-Trino-Clear-Transaction-Id") for page in pages))
            deadline = time.monotonic() + 10
            while not self.successful(api("/members/" + owner + "/obligations", replica=1))["readyToSeal"]:
                self.assertLess(time.monotonic(), deadline, "Draining member never became sealable")
                time.sleep(0.1)
            current = self.successful(api("/members/" + owner, replica=1))
            sealed = self.successful(api("/members/" + owner + "/seal", "POST",
                                         {"operationId": "op-seal", "stepId": "seal", "controllerEpoch": epoch,
                                          "ownerIdentity": self.OWNER,
                                          "expectedGeneration": current["generation"]}))
            self.assertEqual(sealed["phase"], "SEALED")
            # A sealed member admits nothing further, including inside a transaction it once held.
            refused = request(gateways[0] + "/v1/statement", "POST", "SELECT 3",
                              CREDENTIAL + SPOOFED_PLACEMENT + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertNotEqual(refused.status, 200)

    def test_repairs_restore_an_all_draining_pool_without_losing_pinned_work(self):
        names = tuple(f"member-{index}" for index in range(7))
        with local_gateways(pool=POOL_CONFIG, backend_names=names) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 5
            self.successful(self.configure(api, epoch, "configure", minServing=3, maxRepair=3))
            members = {}
            for index, backend in enumerate(backends[:4]):
                member = self.bootstrap(api, backend, epoch, "boot-" + backend.state.identity, replica=index % 2)
                members[member["instanceId"]] = member
            by_coordinator = {backend.state.coordinator_id: backend.state.identity for backend in backends}
            started = request(gateways[0] + "/v1/statement", "POST", "START TRANSACTION", CREDENTIAL)
            self.assertEqual(started.status, 200, started.body)
            transaction = started.values("X-Trino-Started-Transaction-Id")
            owner = by_coordinator[started.json()["id"].rsplit("_", 1)[1]]
            for page in finish(started, gateways[0]):
                self.assertEqual(page.status, 200, page.body)
            pending = request(gateways[0] + "/v1/statement", "POST", "SELECT 1",
                              CREDENTIAL + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(pending.status, 200, pending.body)
            continuation = pending.json()["nextUri"]
            for index, (name, member) in enumerate(members.items()):
                body = {"operationId": "depart-" + name, "stepId": "suspect", "controllerEpoch": epoch,
                        "ownerIdentity": self.OWNER, "expectedGeneration": member["generation"],
                        "reason": "coordinator health unavailable"}
                suspected = self.successful(api("/members/" + name + "/suspect", "POST", body, replica=index % 2))
                self.successful(api("/members/" + name + "/drain", "POST", {
                    "operationId": "depart-" + name, "stepId": "drain", "controllerEpoch": epoch,
                    "ownerIdentity": self.OWNER, "expectedGeneration": suspected["generation"]}, replica=1))
            self.assertEqual(self.successful(api(""))["servingMembers"], 0)
            for index, backend in enumerate(backends[4:]):
                member = self.identity(backend)
                name = member["instanceId"]
                body = {"operationId": "replace-" + name, "stepId": "register", "controllerEpoch": epoch,
                        "ownerIdentity": self.OWNER, "instanceId": name, "backendName": name,
                        "podUid": "pod-" + name, "bootId": "boot-" + name,
                        "configRevision": "r-1", "repairFor": names[index]}
                registered = self.successful(api("/members", "POST", body, replica=index % 2))
                self.successful(api("/members/" + name + "/admit", "POST",
                                    self.admission(member, epoch, registered["generation"], "replace-" + name), replica=1))
                replayed = self.successful(api("/members", "POST", body, replica=1))
                self.assertTrue(replayed["replayed"])
            restored = self.successful(api("", replica=1))
            self.assertEqual(restored["servingMembers"], 3)
            self.assertEqual(restored["repairInUse"], 3)
            self.assertEqual(restored["counts"]["DRAINING"], 4)
            self.assertEqual(self.successful(api("/members/" + owner + "/obligations"))["openTransactions"], 1)
            page = request(through_gateway(continuation, gateways[1]))
            self.assertEqual(page.status, 200, page.body)
            self.assertEqual(page.json()["id"], pending.json()["id"])
            for page in finish(page, gateways[1]):
                self.assertEqual(page.status, 200, page.body)
                self.assertNotIn("error", page.json())
            for replica in (0, 1):
                self.assertIn(self.served_by(gateways, replica=replica), names[4:])
            inside = request(gateways[1] + "/v1/statement", "POST", "SELECT 2",
                             CREDENTIAL + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(inside.status, 200, inside.body)
            self.assertEqual(by_coordinator[inside.json()["id"].rsplit("_", 1)[1]], owner)
            for page in finish(inside, gateways[0]):
                self.assertEqual(page.status, 200, page.body)
                self.assertNotIn("error", page.json())

    def test_a_suspected_member_is_replaced_through_the_drain_path(self):
        """A member that never recovered is replaced without claiming its process ended."""
        with local_gateways(pool=POOL_CONFIG, backend_names=MEMBERS[:3]) as (gateways, backends, token):
            api = self.pool_api(gateways, token)
            epoch = 5
            self.successful(self.configure(api, epoch, "configure"))
            members = {}
            for index, backend in enumerate(backends):
                member = self.bootstrap(api, backend, epoch, "op-boot-" + backend.state.identity, replica=index % 2)
                members[member["instanceId"]] = member
            by_coordinator = {backend.state.coordinator_id: backend.state.identity for backend in backends}

            # Pin a transaction and a query continuation to the member that is about to be suspected.
            started = request(gateways[0] + "/v1/statement", "POST", "START TRANSACTION", CREDENTIAL)
            self.assertEqual(started.status, 200, started.body)
            transaction = started.values("X-Trino-Started-Transaction-Id")
            for page in finish(started, gateways[0]):
                self.assertEqual(page.status, 200, page.body)
            owner = by_coordinator[started.json()["id"].rsplit("_", 1)[1]]
            pending = request(gateways[0] + "/v1/statement", "POST", "SELECT 1",
                              CREDENTIAL + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(pending.status, 200, pending.body)
            continuation = pending.json()["nextUri"]

            # A failed probe is not absence: suspecting stops new work and blocks the pool.
            suspected = self.successful(api("/members/" + owner + "/suspect", "POST",
                                            {"operationId": "op-suspect", "stepId": "suspect", "controllerEpoch": epoch,
                                             "ownerIdentity": self.OWNER, "expectedGeneration": members[owner]["generation"],
                                             "reason": "identity probe failed repeatedly"}, replica=1))
            self.assertEqual(suspected["phase"], "SUSPECT")
            self.assertFalse(suspected["eligible"])
            blocked = self.successful(api(""))
            self.assertIn("SUSPECT_MEMBER", blocked["blocked"])
            self.assertEqual(blocked["servingMembers"], 2)

            # The floor is unchanged by the suspicion, so a planned drain of a serving member is refused
            # while the suspect itself drains: it holds no serving capacity to give up.
            other = next(name for name in members if name != owner)
            self.refused(api("/members/" + other + "/drain", "POST",
                             {"operationId": "op-planned-drain", "stepId": "drain", "controllerEpoch": epoch,
                              "ownerIdentity": self.OWNER, "expectedGeneration": members[other]["generation"]}),
                         "POOL_SERVING_FLOOR")
            drain_body = {"operationId": "op-suspect-drain", "stepId": "drain", "controllerEpoch": epoch,
                          "ownerIdentity": self.OWNER, "expectedGeneration": suspected["generation"]}
            draining = self.successful(api("/members/" + owner + "/drain", "POST", drain_body, replica=1))
            self.assertEqual(draining["phase"], "DRAINING")
            self.assertFalse(draining["eligible"])
            after = self.successful(api("", replica=1))
            self.assertEqual(after["servingMembers"], 2)
            self.assertNotIn("SUSPECT_MEMBER", after["blocked"])

            # A lost response is resolvable from either replica and is not a second drain.
            replayed = self.successful(api("/members/" + owner + "/drain", "POST", drain_body))
            self.assertTrue(replayed["replayed"])
            self.assertEqual(replayed["generation"], draining["generation"])

            # Everything pinned to it survives, through either replica.
            page = request(through_gateway(continuation, gateways[1]))
            self.assertEqual(page.status, 200, page.body)
            self.assertEqual(page.json()["id"], pending.json()["id"])
            self.assertNotIn("error", page.json())
            for page in finish(page, gateways[1]):
                self.assertEqual(page.status, 200, page.body)
                self.assertNotIn("error", page.json())
            inside = request(gateways[1] + "/v1/statement", "POST", "SELECT 2",
                             CREDENTIAL + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(inside.status, 200, inside.body)
            self.assertEqual(by_coordinator[inside.json()["id"].rsplit("_", 1)[1]], owner)
            for page in finish(inside, gateways[1]):
                self.assertEqual(page.status, 200, page.body)
                self.assertNotIn("error", page.json())

            # New independent work never lands there, from either replica.
            for replica in (0, 1):
                for _ in range(4):
                    self.assertNotEqual(self.served_by(gateways, replica=replica), owner)

            # There is no way back to service: re-certifying it is refused, and it is already draining.
            self.refused(api("/members/" + owner + "/admit", "POST",
                             dict(self.admissions[owner], operationId="op-readmit",
                                  expectedGeneration=draining["generation"]), replica=1),
                         "POOL_PHASE")
            self.assertEqual(self.successful(api("/members/" + owner, replica=1))["phase"], "DRAINING")

            # It seals only when its obligations really ended, and then retires as drained, not failed.
            committed = request(gateways[0] + "/v1/statement", "POST", "COMMIT",
                                CREDENTIAL + [("X-Trino-Transaction-Id", transaction[0])])
            self.assertEqual(committed.status, 200, committed.body)
            pages = finish(committed, gateways[0])
            self.assertTrue(any(page.values("X-Trino-Clear-Transaction-Id") for page in pages))
            deadline = time.monotonic() + 10
            while not self.successful(api("/members/" + owner + "/obligations"))["readyToSeal"]:
                self.assertLess(time.monotonic(), deadline, "Suspected member never became sealable")
                time.sleep(0.1)
            current = self.successful(api("/members/" + owner, replica=1))
            sealed = self.successful(api("/members/" + owner + "/seal", "POST",
                                        {"operationId": "op-seal", "stepId": "seal", "controllerEpoch": epoch,
                                         "ownerIdentity": self.OWNER, "expectedGeneration": current["generation"]}))
            self.assertEqual(sealed["phase"], "SEALED")
            retiring = self.successful(api("/members/" + owner + "/retire", "POST",
                                           {"operationId": "op-retire", "stepId": "retire", "controllerEpoch": epoch,
                                            "ownerIdentity": self.OWNER, "expectedGeneration": sealed["generation"]}))
            self.assertEqual(retiring["phase"], "RETIRING")
            self.assertEqual(retiring["retirementKind"], "DRAINED")
            # No failure receipt exists, because nothing claimed the process was gone.
            self.assertEqual(api("/members/" + owner + "/failure-receipt", replica=1).status, 404)

            final = self.successful(api("", replica=1))
            self.assertEqual(final["counts"]["RETIRING"], 1)
            self.assertEqual(final["counts"]["SUSPECT"], 0)
            self.assertEqual(final["counts"]["LOST"], 0)
            self.assertEqual(final["servingMembers"], 2)


if __name__ == "__main__":
    unittest.main()
