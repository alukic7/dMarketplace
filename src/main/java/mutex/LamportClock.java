package mutex;

import java.util.concurrent.atomic.AtomicInteger;

public class LamportClock {
    private final AtomicInteger value = new AtomicInteger();

    public int next() {
        return value.incrementAndGet();
    }

    public void observe(int remoteClock) {
        value.updateAndGet(current -> Math.max(current, remoteClock) + 1);
    }
}
