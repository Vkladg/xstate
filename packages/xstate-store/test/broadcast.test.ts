import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createStore } from '../src/index.ts';
import { undoRedo } from '../src/undo.ts';
import {
  createBroadcastStorage,
  persist,
  flushStorage,
  rehydrateStore,
  subscribeToBroadcastStorage,
  type StateStorage
} from '../src/persist.ts';

type Listener = (event: { data: unknown }) => void;

const channels = new Map<string, Set<MockBroadcastChannel>>();

class MockBroadcastChannel {
  public listeners = new Set<Listener>();

  constructor(public name: string) {
    let entries = channels.get(name);
    if (!entries) {
      entries = new Set();
      channels.set(name, entries);
    }
    entries.add(this);
  }

  postMessage(data: unknown) {
    const entries = channels.get(this.name);
    if (!entries) {
      return;
    }

    for (const channel of entries) {
      if (channel === this) {
        continue;
      }

      for (const listener of channel.listeners) {
        listener({ data });
      }
    }
  }

  addEventListener(_type: 'message', listener: Listener) {
    this.listeners.add(listener);
  }

  removeEventListener(_type: 'message', listener: Listener) {
    this.listeners.delete(listener);
  }

  close() {
    channels.get(this.name)?.delete(this);
    this.listeners.clear();
  }
}

function createMemoryStorage(): StateStorage {
  const data: Record<string, string> = {};

  return {
    getItem: (name) => data[name] ?? null,
    setItem: (name, value) => {
      data[name] = value;
    },
    removeItem: (name) => {
      delete data[name];
    }
  };
}

function createCounterStore(storage: StateStorage) {
  return createStore({
    context: { count: 0 },
    on: {
      inc: (context) => ({ count: context.count + 1 })
    }
  }).with(persist({ name: 'counter', storage }));
}

function waitForMicrotask(): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, 0);
  });
}

describe('broadcast storage', () => {
  beforeEach(() => {
    channels.clear();
    (globalThis as any).BroadcastChannel = MockBroadcastChannel;
  });

  afterEach(() => {
    channels.clear();
    delete (globalThis as any).BroadcastChannel;
  });

  it('broadcasts queued persisted writes only after each async write completes', async () => {
    const completions: Array<() => void> = [];
    let saved: string | null = null;
    const baseStorage: StateStorage = {
      getItem: () => saved,
      removeItem: () => {},
      setItem: (_name, value) =>
        new Promise<void>((resolve) => {
          completions.push(() => {
            saved = value;
            resolve();
          });
        })
    };
    const storage = createBroadcastStorage(baseStorage);
    const receiver = new MockBroadcastChannel('xstate-store');
    const counts: number[] = [];
    receiver.addEventListener('message', () => {
      counts.push(JSON.parse(saved!).context.count);
    });
    const store = createCounterStore(storage);
    store.trigger.inc();
    store.trigger.inc();
    expect(completions).toHaveLength(1);
    expect(counts).toEqual([]);
    const flushed = flushStorage(store);
    completions[0]();
    await waitForMicrotask();
    expect(counts).toEqual([1]);
    expect(completions).toHaveLength(2);
    completions[1]();
    await flushed;
    expect(counts).toEqual([1, 2]);
  });

  it('broadcasts writes to other storage adapters on the same channel', () => {
    const baseStorage = createMemoryStorage();
    const storage = createBroadcastStorage(baseStorage);
    const receiver = new MockBroadcastChannel('xstate-store');
    const messages: unknown[] = [];

    receiver.addEventListener('message', (event) => {
      messages.push(event.data);
    });

    storage.setItem('counter', JSON.stringify({ context: { count: 1 } }));

    expect(messages).toEqual([
      { type: 'xstate-store-update', name: 'counter' }
    ]);
  });

  it('rehydrates subscribed stores when another tab writes persisted state', async () => {
    const baseStorage = createMemoryStorage();
    const storage1 = createBroadcastStorage(baseStorage);
    const storage2 = createBroadcastStorage(baseStorage);
    const store1 = createCounterStore(storage1);
    const store2 = createCounterStore(storage2);
    const unsubscribe = subscribeToBroadcastStorage(store2);

    store1.trigger.inc();
    await waitForMicrotask();

    expect(store1.getSnapshot().context.count).toBe(1);
    expect(store2.getSnapshot().context.count).toBe(1);

    unsubscribe();
  });

  describe('with a throttled write pending', () => {
    type Todos = { items: string[] };

    function createTodoStore(
      baseStorage: StateStorage,
      options?: Partial<Parameters<typeof persist<Todos, any, any>>[0]>
    ) {
      const store = createStore({
        context: { items: [] } as Todos,
        on: {
          add: (context, event: { item: string }) => ({
            items: [...context.items, event.item]
          })
        }
      }).with(
        persist({
          name: 'todos',
          storage: createBroadcastStorage(baseStorage),
          throttle: 1000,
          ...options
        } as any)
      );
      subscribeToBroadcastStorage(store);
      return store;
    }

    beforeEach(() => {
      vi.useFakeTimers();
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    it.each(['snapshot', 'event'] as const)(
      'does not overwrite a newer write from another tab (%s strategy)',
      async (strategy) => {
        const baseStorage = createMemoryStorage();
        const store1 = createTodoStore(baseStorage, { strategy });
        const store2 = createTodoStore(baseStorage, { strategy });

        store1.trigger.add({ item: 'old' });
        store2.trigger.add({ item: 'new' });
        await flushStorage(store2);
        await vi.advanceTimersByTimeAsync(1000);

        expect(store1.getSnapshot().context.items).toEqual(['new']);
        expect(store2.getSnapshot().context.items).toEqual(['new']);
        const reloaded = createTodoStore(baseStorage, { strategy });
        expect(reloaded.getSnapshot().context.items).toEqual(['new']);
      }
    );

    it.each(['snapshot', 'event'] as const)(
      'does not write the old change when a subscriber flushes during a rehydration (%s strategy)',
      async (strategy) => {
        const baseStorage = createMemoryStorage();
        const store1 = createTodoStore(baseStorage, { strategy });
        const store2 = createTodoStore(baseStorage, { strategy });

        store1.trigger.add({ item: 'old' });
        store1.subscribe(() => void flushStorage(store1));
        store2.trigger.add({ item: 'new' });
        await flushStorage(store2);
        await vi.advanceTimersByTimeAsync(1000);

        expect(store1.getSnapshot().context.items).toEqual(['new']);
        expect(store2.getSnapshot().context.items).toEqual(['new']);
        const reloaded = createTodoStore(baseStorage, { strategy });
        expect(reloaded.getSnapshot().context.items).toEqual(['new']);
      }
    );

    it('writes the result of a custom merge when a subscriber flushes during a rehydration', async () => {
      const baseStorage = createMemoryStorage();
      const merge = (persisted: Partial<Todos>, current: Todos) => ({
        items: [...new Set([...(persisted.items ?? []), ...current.items])]
      });
      const store1 = createTodoStore(baseStorage, { merge });
      const store2 = createTodoStore(baseStorage, { merge });

      store1.trigger.add({ item: 'a' });
      store1.subscribe(() => void flushStorage(store1));
      store2.trigger.add({ item: 'b' });
      await flushStorage(store2);
      await vi.advanceTimersByTimeAsync(0);

      const reloaded = createTodoStore(baseStorage, { merge });
      expect(reloaded.getSnapshot().context.items).toEqual(['b', 'a']);
    });

    it.each(['snapshot', 'event'] as const)(
      'keeps the pending write when `undoRedo` replays a rehydration (%s strategy)',
      async (strategy) => {
        const baseStorage = createMemoryStorage();
        const store1 = createTodoStore(baseStorage, { strategy });
        const store2 = createTodoStore(baseStorage, { strategy });
        const undoable = store1.with(undoRedo());

        store2.trigger.add({ item: 'saved' });
        await flushStorage(store2);
        await rehydrateStore(undoable);
        undoable.trigger.add({ item: 'edit' });
        expect(undoable.can.undo()).toBe(true);
        await vi.advanceTimersByTimeAsync(1000);

        const reloaded = createTodoStore(baseStorage, { strategy });
        expect(reloaded.getSnapshot().context.items).toEqual(['saved', 'edit']);
      }
    );

    it('writes a change that brings back the context from before a rehydration', async () => {
      const baseStorage = createMemoryStorage();
      const createItemsStore = () => {
        const store = createStore({
          context: { items: [] } as Todos,
          on: { set: (_, event: { context: Todos }) => event.context }
        }).with(
          persist({
            name: 'todos',
            storage: createBroadcastStorage(baseStorage),
            throttle: 1000
          })
        );
        subscribeToBroadcastStorage(store);
        return store;
      };
      const store1 = createItemsStore();
      const store2 = createItemsStore();
      const context = { items: ['old'] };

      store1.trigger.set({ context });
      store2.trigger.set({ context: { items: ['new'] } });
      await flushStorage(store2);
      await vi.advanceTimersByTimeAsync(0);
      store1.trigger.set({ context });
      await flushStorage(store1);

      const reloaded = createItemsStore();
      expect(reloaded.getSnapshot().context.items).toEqual(['old']);
    });

    it.each([true, false])(
      'writes a change that a subscriber makes during a rehydration with the old context (flush: %s)',
      async (flush) => {
        const baseStorage = createMemoryStorage();
        const createItemsStore = () => {
          const store = createStore({
            context: { items: [] } as Todos,
            on: { set: (_, event: { context: Todos }) => event.context }
          }).with(
            persist({
              name: 'todos',
              storage: createBroadcastStorage(baseStorage),
              throttle: 1000
            })
          );
          subscribeToBroadcastStorage(store);
          return store;
        };
        const store1 = createItemsStore();
        const store2 = createItemsStore();
        const context = { items: ['old'] };

        store1.trigger.set({ context });
        let restored = false;
        store1.subscribe((snapshot) => {
          if (restored || snapshot.context.items[0] !== 'new') return;
          restored = true;
          store1.trigger.set({ context });
          if (flush) void flushStorage(store1);
        });
        store2.trigger.set({ context: { items: ['new'] } });
        await flushStorage(store2);
        await vi.advanceTimersByTimeAsync(1000);

        expect(restored).toBe(true);
        expect(store1.getSnapshot().context.items).toEqual(['old']);
        const reloaded = createItemsStore();
        expect(reloaded.getSnapshot().context.items).toEqual(['old']);
      }
    );

    it('does not write received data back over an edit in another tab', async () => {
      const baseStorage = createMemoryStorage();
      const store1 = createTodoStore(baseStorage);
      const store2 = createTodoStore(baseStorage);

      store1.trigger.add({ item: 'old' });
      await vi.advanceTimersByTimeAsync(500);
      store2.trigger.add({ item: 'new' });
      await flushStorage(store2);
      await vi.advanceTimersByTimeAsync(100);
      store2.trigger.add({ item: 'newer' });
      await vi.advanceTimersByTimeAsync(1000);

      expect(store1.getSnapshot().context.items).toEqual(['new', 'newer']);
      expect(store2.getSnapshot().context.items).toEqual(['new', 'newer']);
    });

    it('writes an unsaved change to a key that the stored data does not have', async () => {
      const baseStorage = createMemoryStorage();
      const createNoteStore = () => {
        const store = createStore({
          context: { count: 0, note: undefined as string | undefined },
          on: {
            inc: (context) => ({ ...context, count: context.count + 1 }),
            write: (context, event: { note: string }) => ({
              ...context,
              note: event.note
            })
          }
        }).with(
          persist({
            name: 'notes',
            storage: createBroadcastStorage(baseStorage),
            throttle: 1000
          })
        );
        subscribeToBroadcastStorage(store);
        return store;
      };
      const store1 = createNoteStore();
      const store2 = createNoteStore();

      store1.trigger.write({ note: 'draft' });
      store2.trigger.inc();
      await flushStorage(store2);
      await vi.advanceTimersByTimeAsync(1000);

      expect(createNoteStore().getSnapshot().context).toEqual({
        count: 1,
        note: 'draft'
      });
    });

    it('writes the result of a custom merge', async () => {
      const baseStorage = createMemoryStorage();
      const merge = (persisted: Partial<Todos>, current: Todos) => ({
        items: [...new Set([...(persisted.items ?? []), ...current.items])]
      });
      const store1 = createTodoStore(baseStorage, { merge });
      const store2 = createTodoStore(baseStorage, { merge });

      store1.trigger.add({ item: 'a' });
      store2.trigger.add({ item: 'b' });
      await flushStorage(store2);
      await vi.advanceTimersByTimeAsync(1000);

      const reloaded = createTodoStore(baseStorage, { merge });
      expect(reloaded.getSnapshot().context.items).toEqual(['b', 'a']);
      expect(store2.getSnapshot().context.items).toEqual(['b', 'a']);
    });

    it.each(['snapshot', 'event'] as const)(
      'does not change the pending write when a rehydration is only evaluated (%s strategy)',
      async (strategy) => {
        const baseStorage = createMemoryStorage();
        const store1 = createTodoStore(baseStorage, { strategy });
        store1.trigger.add({ item: 'edit' });

        const [evaluated] = store1.transition(store1.getSnapshot(), {
          type: '__persist.rehydrate',
          state: JSON.stringify(
            strategy === 'event'
              ? { events: [{ type: 'add', item: 'stored' }], version: 0 }
              : { context: { items: ['stored'] }, version: 0 }
          )
        } as any);
        expect(evaluated.context.items).toEqual(['stored']);
        expect(baseStorage.getItem('todos')).toBeNull();

        await vi.advanceTimersByTimeAsync(1000);
        const reloaded = createTodoStore(baseStorage, { strategy });
        expect(reloaded.getSnapshot().context.items).toEqual(['edit']);
      }
    );

    describe('when another event changes nothing that is saved', () => {
      const createPingStore = (
        baseStorage: StateStorage,
        options: { throttle: number; [option: string]: unknown }
      ) => {
        const store = createStore({
          context: { count: 0, hovered: 0 },
          on: {
            set: (context, event: { count: number }) => ({
              ...context,
              count: event.count
            }),
            hover: (context) => ({ ...context, hovered: context.hovered + 1 })
          }
        }).with(
          persist({
            name: 'ping',
            storage: createBroadcastStorage(baseStorage),
            pick: ({ count }: { count: number }) => ({ count }),
            ...options
          } as any)
        );
        subscribeToBroadcastStorage(store);
        return store;
      };

      it('keeps a pending change when another tab saves the same data again', async () => {
        const baseStorage = createMemoryStorage();
        baseStorage.setItem(
          'ping',
          JSON.stringify({ context: { count: 0 }, version: 0 })
        );
        const store1 = createPingStore(baseStorage, { throttle: 1000 });
        const store2 = createPingStore(baseStorage, { throttle: 1000 });
        store2.trigger.hover();
        await vi.advanceTimersByTimeAsync(500);
        store1.trigger.set({ count: 7 });
        await vi.advanceTimersByTimeAsync(3000);

        expect(store1.getSnapshot().context.count).toBe(7);
        expect(store2.getSnapshot().context.count).toBe(7);
        expect(baseStorage.getItem('ping')).toContain('"count":7');
      });

      it('takes a change back to the data from before a pending change', async () => {
        const baseStorage = createMemoryStorage();
        const store1 = createPingStore(baseStorage, { throttle: 1000 });
        const store2 = createPingStore(baseStorage, { throttle: 1000 });
        store1.subscribe(({ context }) => {
          if (context.count === 1 && context.hovered < 2)
            store1.trigger.hover();
        });

        store1.trigger.hover();
        store2.trigger.set({ count: 1 });
        await flushStorage(store2);
        await vi.advanceTimersByTimeAsync(100);
        store2.trigger.set({ count: 0 });
        await flushStorage(store2);
        await vi.advanceTimersByTimeAsync(3000);

        expect(store1.getSnapshot().context.count).toBe(0);
        expect(store2.getSnapshot().context.count).toBe(0);
      });

      it.each([0, 1000])(
        'takes the data that was read when nothing to save changed during the read (throttle %i)',
        async (throttle) => {
          const memoryStorage = createMemoryStorage();
          const baseStorage: StateStorage = {
            ...memoryStorage,
            getItem: async (name) => {
              const value = await memoryStorage.getItem(name);
              await new Promise((resolve) => setTimeout(resolve, 50));
              return value;
            }
          };
          const store1 = createPingStore(baseStorage, { throttle });
          const store2 = createPingStore(baseStorage, { throttle });
          const hydrated = [rehydrateStore(store1), rehydrateStore(store2)];
          await vi.advanceTimersByTimeAsync(50);
          await Promise.all(hydrated);

          store2.trigger.set({ count: 5 });
          await flushStorage(store2);
          await vi.advanceTimersByTimeAsync(20);
          store1.trigger.hover();
          await vi.advanceTimersByTimeAsync(100);
          store1.trigger.hover();
          await vi.advanceTimersByTimeAsync(3000);

          expect(store1.getSnapshot().context.count).toBe(5);
          expect(await memoryStorage.getItem('ping')).toContain('"count":5');
        }
      );
    });
  });

  it('does not rehydrate from unrelated storage names', async () => {
    const baseStorage = createMemoryStorage();
    const storage = createBroadcastStorage(baseStorage);
    const store = createCounterStore(storage);
    const unsubscribe = subscribeToBroadcastStorage(store);
    const sender = new MockBroadcastChannel('xstate-store');

    baseStorage.setItem(
      'other',
      JSON.stringify({ context: { count: 100 }, version: 0 })
    );
    sender.postMessage({ type: 'xstate-store-update', name: 'other' });
    await waitForMicrotask();

    expect(store.getSnapshot().context.count).toBe(0);

    unsubscribe();
    sender.close();
  });

  it('reports a failed rehydrate read through onError', async () => {
    const error = new Error('read failed');
    const onError = vi.fn();
    const baseStorage: StateStorage = {
      ...createMemoryStorage(),
      getItem: () => Promise.reject(error)
    };
    const store = createStore({
      context: { count: 0 },
      on: { inc: (context) => ({ count: context.count + 1 }) }
    }).with(
      persist({
        name: 'counter',
        storage: createBroadcastStorage(baseStorage),
        skipHydration: true,
        onError
      })
    );
    const unsubscribe = subscribeToBroadcastStorage(store);
    const sender = new MockBroadcastChannel('xstate-store');

    sender.postMessage({ type: 'xstate-store-update', name: 'counter' });
    await waitForMicrotask();

    expect(onError).toHaveBeenCalledExactlyOnceWith(error);

    unsubscribe();
    sender.close();
  });

  it('throws when subscribing a store without broadcast storage', () => {
    const store = createCounterStore(createMemoryStorage());

    expect(() => subscribeToBroadcastStorage(store)).toThrow(
      'subscribeToBroadcastStorage: store storage must be wrapped with createBroadcastStorage()'
    );
  });
});
