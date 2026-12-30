# ADR-0005: Provider and channel extension is compile-time modules, not plugins

- Status: accepted
- Date: 2026-12-30
- Deciders: maintainer with the provider/channel module grill session

## Context

ADR-0004 promises "pluggable channel modules provided by third-party developers", and `docs/how-to/customize.md` already points forks at the seams ("new provider transport — behind the provider factory in `internal/smsc/`", "new channel — cascade delivery"). But the seams are not contracts: everything lives under `internal/`, the SMS pipeline is hard-wired to SMPP (a two-way `SenderFactory` dispatching on `SystemType == "SIMULATOR"`), and cascade channels are a closed `ChannelType` enum wired by a hand-built map in `main`. The two sending stacks stay separate: the pipeline submits SMS-family traffic to Providers, the cascade orchestrates multi-channel Deliveries and delegates SMS-family steps back to the pipeline.

## Decision

1. **Two seams, not one.** A **Provider Module** implements the send path of the SMS pipeline (submit → Provider Message ID, plus DLR ingestion); a **Channel Module** implements one cascade Channel adapter. The stacks are not unified.
2. **Compile-time, registry-driven.** Modules are Go packages implementing interfaces in public packages; factories register in a registry at the composition root; a Provider's `transport` field (the pattern HLR already uses with `adapter_type` + config JSONB) selects the implementation from data. No dynamic loading: no go-plugin, no external-process modules, no build-tag variants.
3. **A generic HTTP transport is the quick-integration workhorse.** Most HTTP aggregators differ only in auth style, request shape, response parsing, and DLR-webhook mapping; a declaratively configured generic HTTP Provider Module makes Twilio/Vonage/SMSC.ru/SMS.ru-class integrations configuration, not code.
4. **The Channel set is open.** The cascade `ChannelType` enum becomes a registry key; Channel Modules register new channel types (Telegram, WhatsApp) instead of the enum growing in the core.
5. **Integrations are not modules.** Zabbix/Bitrix24-style consumers extend nothing; they use the platform through its public HTTP API and webhooks.

## Considered Options

- **hashicorp/go-plugin or external gRPC processes** — rejected: language independence and process isolation buy nothing for a Go-embedding audience while adding lifecycle, version-skew, and deployment surface to every install.
- **One unified send SPI across pipeline and cascade** — rejected: unifying the stacks is candidate-7-scale (`SendUseCase`) surgery, tracked separately.
- **Config-only adapters with no code modules** — kept as a special case: the generic HTTP transport *is* the config-only path; anything beyond its mapping vocabulary becomes a module.
- **Closed `ChannelType` enum with core-grown channels** — rejected: every new channel would become a core release.

## Consequences

- The SPI packages become public API: renaming them or changing signatures is a SemVer-breaking event from day one.
- Provider credentials for HTTP transports live in per-provider config (JSONB). Secrets-at-rest encryption is separate work and must not regress; the credentials committed in migration `000076` are tracked for rotation.
- The cascade's context-value Delivery (`WithDelivery`) does not become part of the public SPI: Channel Modules receive the Delivery as an explicit parameter.
- The Go module-path rename is a prerequisite only for splitting the SPI into a separate SDK module, not for in-repo modules.
