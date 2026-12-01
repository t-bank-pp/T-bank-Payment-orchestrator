"""One unique virtual checkout per request; the headless driver schedules arrivals."""

from locust import FastHttpUser, task


class Shopper(FastHttpUser):
    host = "http://127.0.0.1:8000"
    network_timeout = 60.0
    connection_timeout = 5.0

    @task
    def checkout(self):
        i = self.sequence
        slot = i % 20
        amount = 10000 if slot < 16 else 20000 if slot < 19 else 30000
        recipient = "demo-decline" if i % 10 == 0 else "demo-success"
        with self.client.post(
            "/payments",
            json={"amount_minor": amount, "currency": "RUB", "recipient": recipient},
            headers={"Idempotency-Key": f"stage4-{i}"},
            context={"sequence": i},
            catch_response=True,
        ) as res:
            try:
                self.payment_id = res.json()["payment_id"]
            except (TypeError, KeyError, ValueError):
                self.payment_id = None
            if res.status_code != 202 or not self.payment_id:
                res.failure(f"HTTP {res.status_code}; no accepted payment")
