import http from "k6/http";
import { check, sleep } from "k6";

export const options = {
  scenarios: {
    steady_1000rps: {
      executor: "constant-arrival-rate",
      rate: 1000,       // 1000 req/s
      timeUnit: "1s",
      duration: "2m",
      preAllocatedVUs: 200,
      maxVUs: 600,
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<200"], // target
  },
};

function rand(min, max) {
  return Math.random() * (max - min) + min;
}

export default function () {
  const url = __ENV.INGEST_URL || "http://iot-analytics.127.0.0.1.nip.io/ingest";
  const payload = JSON.stringify({
    cpu: rand(5, 95),
    rps: rand(600, 1400),
    ts: Math.floor(Date.now() / 1000),
  });

  const res = http.post(url, payload, { headers: { "Content-Type": "application/json" } });
  check(res, {
    "status 202": (r) => r.status === 202,
  });

  sleep(0.001);
}
