# Change Log

## 2026-12-04

- Added a standalone native QMT overnight sell strategy derived from the overnight limit-up buy workflow.
- Main orders use the current trading day's limit-down price; after all main sell submissions, the model sends one 100-share limit-up sell sentinel per distinct stock.
- Removed position queries and sellable-volume preflight checks so prepared orders proceed to submission without a holdings lookup.
- Scoped startup duplicate-order checks to the planned stock codes; unknown identity on a planned stock remains a stop condition.
- Preserved asynchronous callback handling, duplicate-order startup protection, millisecond submission offsets, and bounded retries for explicit zero-fill main-order rejections.
- Left the overnight limit-up buy strategy unchanged. This new model has not been deployed or live-verified.
- Changed `ORDER_PLAN` from nominal sell amounts to explicit 100-share-lot quantities.
- Changed the per-stock sentinel from a 100-share limit-up sell to a 100-share limit-up buy.
- Updated logs and callback fallback handling for the buy sentinel.
