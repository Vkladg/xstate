---
'@xstate/store': patch
---

With `persist({ strategy: 'event' })`, changes made before `rehydrateStore(store)` finishes are no longer lost on the next load when storage is empty or its data cannot be restored.
