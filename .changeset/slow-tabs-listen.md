---
'@xstate/store': patch
---

Fix a throttled `persist` write erasing newer data from another tab. A write that is still waiting when the store rehydrates now saves the rehydrated data.
