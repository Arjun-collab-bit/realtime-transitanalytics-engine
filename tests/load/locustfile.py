"""Egress load test: many dashboard clients on WebSockets plus REST queries.

Run (stack must be up; all users share one account and IP, so raise the limit):
    RATE_LIMIT_PER_MIN=1000000 docker compose up -d api
    locust -f tests/load/locustfile.py --host http://localhost:8000 \
        --headless -u 200 -r 20 -t 2m --csv results/load

Two kinds of users, as in the design (topic multiplexing):

* RiderUser (weight 9): a passenger app following ONE route via /ws/live/{route}
* DispatcherUser (weight 1): an operator dashboard on the whole fleet
  (/ws/live/all) that also polls the analytics endpoints

For every WebSocket frame the age of the oldest vehicle in it is recorded
(event time -> received by the client): the end-to-end freshness a user sees,
including the 0.5 s broadcast tick.
"""
import json
import random
import threading
import time

import websocket
from locust import HttpUser, between, events, task

USER, PASSWORD = "dispatcher", "dispatcher123"
ROUTES = None


class _WsUser(HttpUser):
    abstract = True
    stream_path = "/ws/live/all"
    label = "ws"

    def on_start(self):
        global ROUTES
        r = self.client.post("/api/v1/auth/token", data={"username": USER, "password": PASSWORD}, name="login")
        self.token = r.json()["access_token"]
        self.headers = {"Authorization": f"Bearer {self.token}"}
        if ROUTES is None:
            ROUTES = [x["route_id"] for x in self.client.get("/api/v1/routes", headers=self.headers,
                                                             name="/api/v1/routes").json()]
        self._stop = False
        self.ws = None
        url = self.host.replace("http", "ws", 1) + self.path() + f"?token={self.token}"
        start = time.time()
        try:
            self.ws = websocket.create_connection(url, timeout=30)
            exc = None
        except Exception as e:
            exc = e
        events.request.fire(request_type="WS", name=f"connect {self.label}",
                            response_time=(time.time() - start) * 1000, response_length=0, exception=exc, context={})
        if self.ws:
            threading.Thread(target=self._receive, daemon=True).start()

    def path(self) -> str:
        return self.stream_path

    def _receive(self):
        first = True
        while not self._stop:
            try:
                msg = self.ws.recv()
            except Exception as exc:
                if not self._stop:
                    events.request.fire(request_type="WS", name=f"disconnect {self.label}", response_time=0,
                                        response_length=0, exception=exc, context={})
                return
            if first:                                 # snapshot sent on connect
                first = False
                continue
            batch = json.loads(msg)
            if batch:
                age = (time.time() - min(v["ts"] for v in batch)) * 1000
                events.request.fire(request_type="WS", name=f"update age {self.label}", response_time=age,
                                    response_length=len(msg), exception=None, context={})

    def on_stop(self):
        self._stop = True
        if self.ws:
            self.ws.close()


class RiderUser(_WsUser):
    weight = 9
    wait_time = between(10, 20)
    label = "rider (1 route)"

    def path(self) -> str:
        return f"/ws/live/{random.choice(ROUTES)}"

    @task
    def route_performance(self):
        self.client.get(f"/api/v1/routes/{random.choice(ROUTES)}/performance?window_minutes=15",
                        headers=self.headers, name="/api/v1/routes/{id}/performance")


class DispatcherUser(_WsUser):
    weight = 1
    wait_time = between(3, 6)
    label = "dispatcher (fleet)"

    @task(3)
    def network_performance(self):
        self.client.get("/api/v1/network/performance?window_minutes=15", headers=self.headers,
                        name="/api/v1/network/performance")

    @task(2)
    def alerts(self):
        self.client.get("/api/v1/alerts/recent?limit=50", headers=self.headers, name="/api/v1/alerts/recent")

    @task(1)
    def congestion(self):
        self.client.get("/api/v1/segments/congestion?minutes=10", headers=self.headers,
                        name="/api/v1/segments/congestion")
