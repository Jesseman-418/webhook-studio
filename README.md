# Webhook Studio

A local-first webhook delivery and debugging demo. TypeScript powers the dashboard, and a single Go process queues and signs deliveries, retries transient failures, and records the test inbox. There are no third-party runtime APIs, credentials, database services, or paid dependencies.

## Delivery demo

A local `order.created` event reaches the test inbox. The receiver returns HTTP 503 twice, then HTTP 200 on the third attempt.

![Webhook Studio delivery dashboard showing a delivered order.created event and two HTTP 503 responses followed by HTTP 200](docs/webhook-delivery-demo.webp)

## Run locally

Install Go 1.23+ and Node.js. From this directory:

```sh
npm ci
npm run build
go run .
```

Open http://127.0.0.1:4310. Publish an event with two simulated failures, then expand the delivery to inspect its attempts. Submit again with the same key and input to reuse that event. Choose three failures to try replay after all automatic attempts are used.

Go binds to loopback and sends HTTP requests only to its built-in receiver. The demo stores its queue, attempt history, and inbox in `webhook-state.json`. The worker uses a single delivery loop and at-least-once delivery semantics. After a crash between sending a webhook and storing its result, it may deliver the same event again.

## Vercel dashboard

Vercel hosts the optional static dashboard. Start the Go service on your machine with `DASHBOARD_ORIGIN` set to the exact HTTPS dashboard origin shown on its connection screen. Open the dashboard, allow local-network access if prompted, and select **Reconnect**. If your browser blocks hosted pages from reaching loopback, the local dashboard above works from the same origin as the worker.
