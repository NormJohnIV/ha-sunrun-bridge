# Sunrun Bridge Home Assistant add-on

Unofficial local bridge for importing delayed MySunrun production and energy-flow data into Home Assistant.

## What it does

- Uses [`sunrun-node` 2.1.0](https://github.com/noelportugal/sunrun-node), pinned at build time.
- Provides an ingress-only authentication page for Sunrun passwordless SMS login.
- Stores the resulting token only in the add-on's persistent `/data` directory.
- Publishes Home Assistant state entities via the Supervisor-provided Home Assistant API token.
- Polls every 12 hours by default; Sunrun's cloud data is usually updated daily.

## Entities

- `sensor.sunrun_solar_energy_today`
- `sensor.sunrun_solar_energy_yesterday`
- `sensor.sunrun_solar_energy_last_30_days`
- `sensor.sunrun_solar_energy_total` (Energy Dashboard eligible)
- `sensor.sunrun_grid_import_today`
- `sensor.sunrun_grid_export_today`
- `sensor.sunrun_self_consumption_today`
- `sensor.sunrun_last_updated`
- `sensor.sunrun_bridge_status`

## Historical import

Use **Import full Sunrun history** in the add-on's ingress page to import all available daily production data as the external statistic `sunrun:solar_energy_total`. The import is idempotent: rerunning it replaces the same daily points. Select that imported statistic as the Energy Dashboard solar-production source after the first successful import.

## Security notes

This is an unofficial client for a private Sunrun API. Sunrun can change or discontinue it at any time. Do not expose the add-on port directly: it is configured for Home Assistant Ingress only. The sign-in text code is submitted directly through the local ingress page and is never emitted to logs or Home Assistant state.
