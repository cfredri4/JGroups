package org.jgroups.util;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.*;

/** Cache which removes its elements after a certain time
 * @param <K> K
 * @author Bela Ban
 */
public class AgeOutCache<K> {
    private final TimeScheduler              timer;
    private volatile long                    timeout;
    private final ConcurrentMap<K,Entry>     map=new ConcurrentHashMap<>();
    private volatile Handler<K>              handler;

    public interface Handler<K> {
        void expired(K key);
    }


    public AgeOutCache(TimeScheduler timer, long timeout) {
        this.timer=timer;
        this.timeout=timeout;
    }

    public AgeOutCache(TimeScheduler timer, long timeout, Handler<K> handler) {
        this(timer, timeout);
        this.handler=handler;
    }

    public long getTimeout() {
        return timeout;
    }

    public void setTimeout(long timeout) {
        this.timeout=timeout;
    }

    public Handler<K> getHandler() {
        return handler;
    }

    public void setHandler(Handler<K> handler) {
        this.handler=handler;
    }

    public void add(final K key) {
        Entry entry=new Entry(key);
        if(map.putIfAbsent(key, entry) != null)
            return;
        try {
            Future<?> future=timer.schedule(entry, timeout, TimeUnit.MILLISECONDS, false);
            entry.future=future;
            if(future == null)
                map.remove(key, entry);
            else if(map.get(key) != entry && !future.isDone())
                future.cancel(true);
        }
        catch(RuntimeException | Error ex) {
            map.remove(key, entry);
            throw ex;
        }
    }

    private class Entry implements Runnable {
        final K key;
        volatile Future<?> future;

        Entry(K key) {this.key=key;}

        public void run() {
            // Claim this specific registration before notifying the handler.
            if(!map.remove(key, this))
                return;
            Handler<K> h=handler;
            if(h != null) {
                try {
                    h.expired(key);
                }
                catch(Throwable t) {
                }
            }
        }

        void cancel() {
            Future<?> f=future;
            if(f != null)
                f.cancel(true);
        }

        public String toString() {
            Handler<K> h=handler;
            return "AgeOutCache (timeout=" + timeout +
              ", handler=" + (h != null? h.getClass().getSimpleName() : null) + ")";
        }
    }

    public boolean contains(K key) {
        return key != null && map.containsKey(key);
    }

    public void remove(K key) {
        Entry entry=map.remove(key);
        if(entry != null)
            entry.cancel();
    }

    public void removeAll(Collection<K> keys) {
        if(keys != null)
            keys.forEach(this::remove);
    }

    public void clear() {
        for(Map.Entry<K,Entry> e: map.entrySet()) {
            if(map.remove(e.getKey(), e.getValue()))
                e.getValue().cancel();
        }
    }

    public int size() {
        return map.size();
    }

    public String toString() {
        StringBuilder sb=new StringBuilder();
        for(Map.Entry<K,Entry> entry: map.entrySet()) {
            sb.append(entry.getKey()).append(": ").append(entry.getValue()).append("\n");
        }
        return sb.toString();
    }
}
