use arc_swap::ArcSwapOption;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use thiserror::Error;

/// Core shared state of the Pulse synchronisation primitive.
struct PulseCore<T> {
    buffer: Box<[ArcSwapOption<T>]>,
    tail: AtomicUsize,
    mask: usize,
}

/// The single producer that broadcasts to many consumers.
pub struct PulseProducer<T> {
    core: Arc<PulseCore<T>>,
}

/// A dynamically attachable/detachable consumer.
pub struct PulseConsumer<T> {
    core: Arc<PulseCore<T>>,
    head: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum TryRecvError {
    #[error("No new messages in the stream")]
    Empty,
    #[error("Consumer fell behind and dropped messages")]
    Lagged,
}

impl<T> PulseProducer<T> {
    /// Initialises a new Pulse stream. 
    /// Capacity is automatically rounded up to the next power of two for fast bitmasking.
    pub fn new(capacity: usize) -> (Self, PulseConsumer<T>) {
        let cap = capacity.next_power_of_two();
        let mut vec = Vec::with_capacity(cap);
        for _ in 0..cap {
            vec.push(ArcSwapOption::const_empty());
        }

        let core = Arc::new(PulseCore {
            buffer: vec.into_boxed_slice(),
            tail: AtomicUsize::new(0),
            mask: cap - 1,
        });

        let producer = Self { core: core.clone() };
        let consumer = PulseConsumer { core, head: 0 };

        (producer, consumer)
    }

    /// Broadcasts a zero-copy payload.
    /// The payload is wrapped in an Arc so consumers can reference it
    /// indefinitely without halting the producer.
    pub fn broadcast(&self, value: T) {
        let tail = self.core.tail.load(Ordering::Relaxed);
        let idx = tail & self.core.mask;

        // Atomically replace the old slot with the new payload.
        // If a consumer is currently reading the old Arc, it will naturally 
        // deallocate once that consumer drops it.
        self.core.buffer[idx].store(Some(Arc::new(value)));

        // Publish the sequence increment.
        self.core.tail.store(tail.wrapping_add(1), Ordering::Release);
    }
}

impl<T> PulseConsumer<T> {
    /// Attempts to read the next value in the stream without blocking.
    pub fn try_recv(&mut self) -> Result<Arc<T>, TryRecvError> {
        // Acquire ensures we see the data writes published by the producer.
        let tail = self.core.tail.load(Ordering::Acquire);

        if self.head == tail {
            return Err(TryRecvError::Empty);
        }

        // Using wrapping arithmetic handles usize overflows seamlessly.
        // If the producer wrapped around the buffer past our read head, we lag.
        if tail.wrapping_sub(self.head) > self.core.buffer.len() {
            // Fast-forward to the oldest still-valid sequence
            self.head = tail.wrapping_sub(self.core.buffer.len());
            return Err(TryRecvError::Lagged);
        }

        let idx = self.head & self.core.mask;
        
        // Lock-free read of the pointer
        let value_opt = self.core.buffer[idx].load_full();
        
        self.head = self.head.wrapping_add(1);

        match value_opt {
            Some(val) => Ok(val),
            None => Err(TryRecvError::Empty), // Fallback safety 
        }
    }

    /// Dynamically spawns a new consumer at the live edge of the stream, 
    /// ignoring past history.
    pub fn join_latest(&self) -> Self {
        let tail = self.core.tail.load(Ordering::Relaxed);
        Self {
            core: self.core.clone(),
            head: tail,
        }
    }
}

impl<T> Clone for PulseConsumer<T> {
    /// Clones the consumer, retaining the exact current sequence position.
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            head: self.head,
        }
    }
}

fn main() {
    // 1. Create a Pulse stream with a ring buffer capacity of 4.
    let (producer, mut consumer_1) = PulseProducer::new(4);

    // 2. Broadcast some data
    producer.broadcast("Frame 1".to_string());
    producer.broadcast("Frame 2".to_string());

    // 3. Dynamic Topology: Spawn a new consumer at the live edge.
    // It skips Frame 1 and 2, ready for Frame 3.
    let mut consumer_2 = consumer_1.join_latest();

    producer.broadcast("Frame 3".to_string());

    // Consumer 1 gets everything from the beginning.
    assert_eq!(*consumer_1.try_recv().unwrap(), "Frame 1");
    assert_eq!(*consumer_1.try_recv().unwrap(), "Frame 2");
    assert_eq!(*consumer_1.try_recv().unwrap(), "Frame 3");

    // Consumer 2 only sees the frame broadcasted after it joined.
    assert_eq!(*consumer_2.try_recv().unwrap(), "Frame 3");

    // 4. Force a lag state by over-broadcasting past the capacity (4).
    for i in 4..=10 {
        producer.broadcast(format!("Frame {}", i));
    }

    // Consumer 1 fell too far behind (capacity is 4, we pushed 7 new items).
    // It will return an error, but autonomously fast-forward itself to catch up.
    assert_eq!(consumer_1.try_recv(), Err(TryRecvError::Lagged));
    
    // On the next read, it resumes at the oldest available data in the buffer (Frame 7).
    assert_eq!(*consumer_1.try_recv().unwrap(), "Frame 7");
}