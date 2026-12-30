# ADR-0004: Rename the project to msgswitch

The repo said "sms", the Go module said `github.com/smpp-server/smpp-server`, and the ubiquitous language already treats SMS as one channel among many (`sms`, `max`, `viber`, `hlr`, `flash_call`, `reverse_call`, `messenger`). We decided to rename the project to **msgswitch**, unifying the three divergent names into one. "Message switch" is the telecom term for store-and-forward switching of messages — exactly what the platform does — and the name stays true as pluggable channel modules provided by third-party developers arrive.

## Considered Options

- **Keep "sms"** — rejected: the glossary already forbids it as a synonym for Message ("SMS names one channel"), and a channel-module SDK would mislead exactly the audience it is meant to attract.
- **talaria, vestnik** — coined/metaphor alternatives; rejected because the essence (a switch that routes messages over channels) does not read from the name.
- **patchbay** — rejected for search collisions in adjacent spaces (ssbc/patchbay 394★, midi_patchbay 256★).
- **chasqui / chaski** — rejected: same-space collisions (chasquid, an SMTP server, 981★; chaskiq, a live-chat platform, 3589★).

## Consequences

The GitHub repo, Go module path (`github.com/magomed-gadzhiev/msgswitch`, which also stops pointing at a non-existent `smpp-server` org), docs, badges, and service/image names are renamed; GitHub redirects old repo URLs. The rename is executed together with the OSS-friendliness wave.
