package org.jgroups.util;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;


/**
 * A bounded subclass of ConcurrentLinkedQueue, oldest elements are removed once max capacity is exceeded.
 * Insertions are synchronized to enforce the capacity limit. Don't use this for high performance, as size() has a linear cost. But
 * in most scenarios, this class is used for maintaining a history, e.g. of digests or views, so perf is not critical.
 * @author Bela Ban Nov 20, 2003
 */
public class BoundedList<T> extends ConcurrentLinkedQueue<T> {
    int max_capacity=10;


    public BoundedList() {
        super();
    }

    public BoundedList(int size) {
        super();
        max_capacity=size;
    }


    /**
     * Adds an element at the tail. Removes an object from the head if capacity is exceeded
     * @param obj The object to be added
     */
    @Override
    public boolean add(T obj) {
        return obj != null && offer(obj);
    }

    @Override
    public synchronized boolean offer(T obj) {
        Objects.requireNonNull(obj);
        if(max_capacity <= 0)
            return false;
        while(size() >= max_capacity) {
            if(poll() == null)
                break;
        }
        return super.offer(obj);
    }

    @Override
    public synchronized boolean addAll(Collection<? extends T> c) {
        if(c == this)
            throw new IllegalArgumentException("cannot add a list to itself");
        boolean changed=false;
        for(T obj: List.copyOf(c))
            changed|=offer(obj);
        return changed;
    }

    public synchronized boolean addIfAbsent(T obj) {
        return obj != null && !contains(obj) && add(obj);
    }

    public T removeFromHead() {
        return poll();
    }

    public List<T> contents() {
        return super.stream().toList();
    }

}
