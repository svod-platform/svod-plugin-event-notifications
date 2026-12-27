# SVOD Event Notifications

Let users subscribe to specific versioned events from static modules or dynamic plugin installations and receive matching notifications in their personal SVOD inbox. Subscription conditions can compare a JSON value within the event, without exposing the underlying event body in notification text or SSE.

Built on [SVOD](https://github.com/svod-platform), the plugin works even without a dynamic plugin host.

## Features

- Persistent, per-UID subscriptions to an exact source, instance, topic and version.
- Optional JSON Pointer equality conditions.
- Authorization at rule creation and again at delivery time.
- Deduplication across overlapping rules and retries using the publication ID and recipient UID.
- Delivery to the [Notifications](https://github.com/svod-platform/svod-plugin-notifications) plugin, with its configured channels and authenticated live updates.

## Getting started

Use PostgreSQL and a product that has initialized the Jobs PG, Event Bus, Settings, Authentication, RBAC and Notifications modules. Include this crate in the product and add the following to its plugin registry:

```rust
registry.register(Box::new(svod_plugin_event_notifications::EventNotifications));
```

The plugin ID is `event-notifications`, compatible with kernel 0.4; it declares dependencies on Event Bus 0.4, Notifications 0.4 and RBAC 0.1. Authentication supplies the user and session ports.

To build and test from source, install current stable Rust and the PostgreSQL development library (`libpq-dev` on Debian/Ubuntu). Clone these repositories at compatible revisions into sibling directories:

```sh
mkdir svod && cd svod
for repo in svod-kernel svod-tracing svod-plugin-auth svod-plugin-rbac svod-plugin-notifications svod-plugin-cache-redis svod-plugin-eventbus svod-plugin-event-notifications; do
  git clone "https://github.com/svod-platform/${repo}.git"
done
cd svod-plugin-event-notifications
cargo test --locked
```

## API overview

Under the standard SVOD host base path:

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/api/v1/event-notifications/rules` | List the signed-in user's rules. |
| POST | `/api/v1/event-notifications/rules` | Subscribe to a registered event contract. |
| DELETE | `/api/v1/event-notifications/rules/{id}` | Delete the signed-in user's rule. |

See the [integration guide](docs/guide.md) for a working request body, setup requirements, rule conditions, delivery lifecycle and tests.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
