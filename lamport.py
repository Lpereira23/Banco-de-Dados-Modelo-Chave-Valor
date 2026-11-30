import threading


class LamportClock:
    def __init__(self):
        self._clock = 0
        self._lock = threading.Lock()

    def get(self) -> int:
        with self._lock:
            return self._clock

    def tick(self) -> int:
        with self._lock:
            self._clock += 1
            return self._clock

    def update(self, received_clock: int) -> int:
        with self._lock:
            self._clock = max(self._clock, received_clock) + 1
            return self._clock