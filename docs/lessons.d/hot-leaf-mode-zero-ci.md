# Keep reader evidence independent of writer policy

When a writer default stops producing a still-defined representation, explicitly exercise that
representation at its input boundary and associate those tests with every changed consumer.
Use independent logical results and wire-size limits for packed comparisons, expansion, delta
application and cache ownership. Reuse the bounded reader rather than maintaining a second parser.
See the [CI postmortem](../postmortems/2026-12-01-hot-leaf-mode-zero-ci.md).
