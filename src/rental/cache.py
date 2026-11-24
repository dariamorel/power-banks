"""Bounded LRU with strict freshness and one in-flight refresh per key."""

import asyncio
from collections import OrderedDict
from time import monotonic
from typing import Awaitable, Callable, Generic, TypeVar
from weakref import WeakValueDictionary

T = TypeVar("T")


class FreshLRU(Generic[T]):
    def __init__(self, capacity: int, clock: Callable[[], float] = monotonic):
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self.capacity, self.clock = capacity, clock
        self.items: OrderedDict[str, tuple[float, T]] = OrderedDict()
        self.locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    async def get(self, key: str, ttl: float, fetch: Callable[[], Awaitable[T]]) -> T:
        item = self.items.get(key)
        if item is not None and self.clock() - item[0] < ttl:
            self.items.move_to_end(key)
            return item[1]
        async with self.locks.setdefault(key, asyncio.Lock()):
            item = self.items.get(key)
            if item is not None and self.clock() - item[0] < ttl:
                self.items.move_to_end(key)
                return item[1]
            value = await fetch()  # A failed refresh never makes an expired value valid.
            self.items[key] = (self.clock(), value)
            self.items.move_to_end(key)
            while len(self.items) > self.capacity:
                self.items.popitem(last=False)
            return value

    async def refresh(self, key: str, fetch: Callable[[str], Awaitable[T]]) -> None:
        async with self.locks.setdefault(key, asyncio.Lock()):
            if key in self.items:
                value = await fetch(key)
                if key in self.items:
                    self.items[key] = (self.clock(), value)
